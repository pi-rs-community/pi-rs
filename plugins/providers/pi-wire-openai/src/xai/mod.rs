mod oauth;

use std::sync::Arc;

use crate::{OpenAiCompatibleConfig, OpenAiResponsesCompatibleProvider};
use async_trait::async_trait;
use pi_contract::ProviderError;
use pi_core::{AbortSignal, ModelSpec, PluginId, ProviderId};
use pi_provider_core::{HttpTransport, ReqwestTransport};
use pi_provider_core::{
    Provider, ProviderAvailability, ProviderCallContext, ProviderPlugin, ProviderRegisterContext,
    ProviderRequest, ProviderStream,
};

pub use oauth::{
    DeviceAuthorization, OAuthCredential, poll_device_authorization,
    poll_device_authorization_with_transport, refresh, refresh_with_transport,
    start_device_authorization, start_device_authorization_with_transport,
};

pub struct XAiAuthFlow;

#[async_trait]
impl pi_provider_core::ProviderAuthFlow for XAiAuthFlow {
    fn provider_id(&self) -> ProviderId {
        ProviderId::new(PROVIDER_ID)
    }

    fn display_name(&self) -> &str {
        "xAI"
    }

    async fn login(
        &self,
        _store: &pi_provider_core::CredentialStore,
        transport: &dyn HttpTransport,
        prompter: &dyn pi_provider_core::AuthFlowPrompter,
        signal: AbortSignal,
    ) -> std::result::Result<pi_provider_core::StoredCredential, String> {
        let authorization =
            start_device_authorization_with_transport(transport, signal.clone()).await?;
        let url = authorization
            .verification_uri_complete
            .clone()
            .unwrap_or_else(|| authorization.verification_uri.clone());
        prompter
            .present_prompt(pi_provider_core::AuthFlowPromptKind::DeviceCode {
                verification_uri: url,
                user_code: authorization.user_code.clone(),
                message: None,
            })
            .await?;
        let credential =
            poll_device_authorization_with_transport(&authorization, transport, signal).await?;
        Ok(pi_provider_core::StoredCredential::Oauth {
            access: credential.access,
            refresh: credential.refresh,
            expires: credential.expires as f64,
            extra: std::collections::BTreeMap::new(),
        })
    }
}

const PROVIDER_ID: &str = "xai";
const BASE_URL: &str = "https://api.x.ai/v1";

/// Built-in xAI Responses provider and current Pi-compatible Grok catalog.
pub struct XAiPlugin {
    provider: Arc<dyn Provider>,
}

impl XAiPlugin {
    pub fn with_credential_source(
        mut self,
        source: Arc<dyn pi_provider_core::CredentialSource>,
        transport: Arc<dyn HttpTransport>,
    ) -> Self {
        self.provider = Arc::new(pi_provider_core::CredentialProvider::new(
            self.provider,
            source,
            move |value| {
                Ok(Arc::new(XAiProvider::with_transport(
                    value.map(|value| value.secret.clone()),
                    Arc::clone(&transport),
                )))
            },
        ));
        self
    }

    pub fn discover() -> Self {
        Self::from_stored(None)
    }

    pub fn from_stored(api_key: Option<String>) -> Self {
        Self::from_stored_with_transport(api_key, Arc::new(ReqwestTransport::new()))
    }

    pub fn from_stored_with_transport(
        api_key: Option<String>,
        transport: Arc<dyn HttpTransport>,
    ) -> Self {
        Self {
            provider: Arc::new(XAiProvider::with_transport(
                env("XAI_API_KEY").or(api_key),
                transport,
            )),
        }
    }

    pub fn new(api_key: Option<String>) -> Self {
        Self::new_with_transport(api_key, Arc::new(ReqwestTransport::new()))
    }

    pub fn new_with_transport(api_key: Option<String>, transport: Arc<dyn HttpTransport>) -> Self {
        Self {
            provider: Arc::new(XAiProvider::with_transport(api_key, transport)),
        }
    }
}

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for XAiPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("xai-provider")
    }

    fn auth_flow(&self) -> Option<Arc<dyn pi_provider_core::ProviderAuthFlow>> {
        Some(Arc::new(XAiAuthFlow))
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_contract::Result<()> {
        context.register_provider(self.provider.clone())?;
        context.register_shared_models(xai_shared_models())?;
        Ok(())
    }
}

pub struct XAiProvider {
    api_key: Option<String>,
    transport: Arc<dyn HttpTransport>,
}

impl XAiProvider {
    pub fn new(api_key: Option<String>) -> Self {
        Self::with_transport(api_key, Arc::new(ReqwestTransport::new()))
    }

    pub fn with_transport(api_key: Option<String>, transport: Arc<dyn HttpTransport>) -> Self {
        Self { api_key, transport }
    }
}

#[async_trait]
impl Provider for XAiProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new(PROVIDER_ID)
    }

    fn availability(&self) -> ProviderAvailability {
        if self.api_key.is_some() {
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
        let key = self
            .api_key
            .as_deref()
            .ok_or_else(|| ProviderError::Failure("xAI requires XAI_API_KEY".to_string()))?;
        if key.contains(['\r', '\n']) {
            return Err(ProviderError::Failure("invalid xAI API key".to_string()));
        }
        let base_url = request
            .model_spec
            .as_ref()
            .and_then(|model| model.base_url.as_deref())
            .unwrap_or(BASE_URL);
        let config = OpenAiCompatibleConfig::new(base_url, key)
            .provider_id(PROVIDER_ID)
            .header("User-Agent", "pi-rs");
        let delegate =
            OpenAiResponsesCompatibleProvider::with_transport(config, Arc::clone(&self.transport))?;
        delegate.stream(request, context, signal).await
    }
}

fn xai_shared_models() -> &'static [Arc<ModelSpec>] {
    static CATALOG: std::sync::OnceLock<Vec<Arc<ModelSpec>>> = std::sync::OnceLock::new();
    CATALOG.get_or_init(|| {
        let models: Vec<ModelSpec> =
            serde_json::from_str(include_str!("../data/xai.json")).expect("checked-in xai catalog");
        models.into_iter().map(Arc::new).collect()
    })
}

pub fn xai_models() -> Vec<ModelSpec> {
    xai_shared_models()
        .iter()
        .map(|model| (**model).clone())
        .collect()
}

fn env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use pi_core::{AbortHandle, Message, ModelId, ThinkingLevel, UserMessage};
    use pi_provider_core::{HttpResponse, TransportError};
    use serde_json::Value;

    use super::*;

    #[derive(Default)]
    struct Capture {
        url: String,
        headers: BTreeMap<String, String>,
        body: Option<Value>,
    }

    #[derive(Default)]
    struct CapturingTransport(Mutex<Capture>);

    #[async_trait]
    impl HttpTransport for CapturingTransport {
        async fn post_json(
            &self,
            url: &str,
            headers: &BTreeMap<String, String>,
            body: &Arc<serde_json::value::RawValue>,
            _: AbortSignal,
        ) -> Result<HttpResponse, TransportError> {
            *self.0.lock().unwrap() = Capture {
                url: url.to_string(),
                headers: headers.clone(),
                body: Some(serde_json::from_slice(body.get().as_bytes()).unwrap()),
            };
            Ok(HttpResponse {
                status: 200,
                content_type: Some("text/event-stream".to_string()),
                headers: Vec::new(),
                body: Box::pin(futures::stream::empty()),
            })
        }
    }

    #[test]
    fn current_catalog_has_pi_reasoning_levels_and_limits() {
        let models = xai_models();
        let grok = models
            .iter()
            .find(|model| model.id == ModelId::new("grok-4.6"))
            .unwrap();
        assert_eq!(grok.context_window, 500_000);
        assert_eq!(grok.max_tokens, 500_000);
        assert_eq!(grok.thinking_level_map["xhigh"].as_deref(), Some("xhigh"));
        assert_eq!(grok.thinking_level_map["off"], None);
    }

    #[tokio::test]
    async fn payload_uses_xai_responses_shape() {
        let transport = Arc::new(CapturingTransport::default());
        let provider = XAiProvider::with_transport(Some("xai-key".into()), transport.clone());
        let request = ProviderRequest {
            model: ModelId::new("grok-4.6"),
            model_spec: xai_models()
                .into_iter()
                .find(|model| model.id == ModelId::new("grok-4.6")),
            system_prompt: "system".to_string(),
            messages: vec![Message::user(UserMessage::text("hello", 0))],
            tools: Vec::new(),
            thinking_level: ThinkingLevel::XHigh,
            thinking_budgets: None,
            max_output_tokens: Some(8),
            cache_retention: None,
            headers: BTreeMap::new(),
            sampling_params: BTreeMap::new(),
            session_id: Some("xai-sess".into()),
            service_tier: None,
            thinking_display: None,
            metadata_user_id: None,
            deferred: false,
        };
        let _ = provider
            .stream(
                request,
                ProviderCallContext::without_plugins("xai".into(), "grok-4.6".into()),
                AbortHandle::new().1,
            )
            .await
            .unwrap();
        let captured = transport.0.lock().unwrap();
        let payload = captured.body.as_ref().unwrap();
        assert_eq!(captured.url, "https://api.x.ai/v1/responses");
        assert_eq!(captured.headers["Authorization"], "Bearer xai-key");
        assert_eq!(payload["input"][0]["role"], "developer");
        assert_eq!(payload["reasoning"]["effort"], "xhigh");
        assert_eq!(payload["include"][0], "reasoning.encrypted_content");
        assert_eq!(payload["max_output_tokens"], 16);
        assert!(payload.get("parallel_tool_calls").is_none());
    }
}
