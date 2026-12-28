//! First-class [`ProviderAuthFlow`] implementations for all built-in OAuth providers.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use pi_core::{AbortSignal, ProviderId};
use pi_provider_core::{
    AuthFlowPromptKind, AuthFlowPrompter, CredentialStore, HttpTransport, ProviderAuthFlow,
    StoredCredential,
};

pub struct OpenRouterAuthFlow;

#[async_trait]
impl ProviderAuthFlow for OpenRouterAuthFlow {
    fn provider_id(&self) -> ProviderId {
        ProviderId::new(crate::openrouter::OPENROUTER_PROVIDER_ID)
    }

    fn display_name(&self) -> &str {
        "OpenRouter"
    }

    async fn login(
        &self,
        _store: &CredentialStore,
        transport: &dyn HttpTransport,
        prompter: &dyn AuthFlowPrompter,
        signal: AbortSignal,
    ) -> Result<StoredCredential, String> {
        let login = crate::openrouter::start_openrouter_oauth().await?;
        prompter
            .present_prompt(AuthFlowPromptKind::AuthorizationUrl {
                url: login.url.clone(),
                instructions: Some(format!(
                    "Open this URL to authorize OpenRouter (listening on {}):",
                    login.callback_url
                )),
            })
            .await?;
        let credential = login
            .wait_for_credential_with_transport(transport, signal)
            .await?;
        Ok(StoredCredential::Oauth {
            access: credential.access,
            refresh: credential.refresh,
            expires: credential.expires as f64,
            extra: BTreeMap::new(),
        })
    }
}

pub struct GitHubCopilotAuthFlow;

#[async_trait]
impl ProviderAuthFlow for GitHubCopilotAuthFlow {
    fn provider_id(&self) -> ProviderId {
        ProviderId::new(crate::copilot::GITHUB_COPILOT_PROVIDER_ID)
    }

    fn display_name(&self) -> &str {
        "GitHub Copilot"
    }

    async fn login(
        &self,
        _store: &CredentialStore,
        transport: &dyn HttpTransport,
        prompter: &dyn AuthFlowPrompter,
        signal: AbortSignal,
    ) -> Result<StoredCredential, String> {
        let enterprise = prompter
            .prompt_input("GitHub Enterprise URL/domain (blank for github.com)", false)
            .await?;
        let enterprise_domain = crate::copilot::normalize_enterprise_domain(&enterprise)?;
        let authorization = crate::copilot::oauth::start_device_authorization_with_transport(
            enterprise_domain.as_deref(),
            transport,
            signal.clone(),
        )
        .await?;
        prompter
            .present_prompt(AuthFlowPromptKind::DeviceCode {
                verification_uri: authorization.verification_uri.clone(),
                user_code: authorization.user_code.clone(),
                message: None,
            })
            .await?;
        let credential = crate::copilot::oauth::poll_device_authorization_with_transport(
            &authorization,
            transport,
            signal,
        )
        .await?;
        let mut extra = BTreeMap::new();
        if let Some(domain) = &credential.enterprise_domain {
            extra.insert(
                "enterpriseUrl".to_string(),
                serde_json::Value::String(domain.clone()),
            );
        }
        extra.insert(
            "availableModelIds".to_string(),
            serde_json::json!(credential.available_model_ids),
        );
        Ok(StoredCredential::Oauth {
            access: credential.access,
            refresh: credential.refresh,
            expires: credential.expires as f64,
            extra,
        })
    }
}

pub struct OpenAiChatGptAuthFlow {
    pub device_id: String,
}

#[async_trait]
impl ProviderAuthFlow for OpenAiChatGptAuthFlow {
    fn provider_id(&self) -> ProviderId {
        ProviderId::new("openai")
    }

    fn display_name(&self) -> &str {
        "OpenAI ChatGPT"
    }

    async fn login(
        &self,
        _store: &CredentialStore,
        transport: &dyn HttpTransport,
        prompter: &dyn AuthFlowPrompter,
        signal: AbortSignal,
    ) -> Result<StoredCredential, String> {
        let login = pi_wire_openai::chatgpt_oauth::start(&self.device_id).await?;
        prompter
            .present_prompt(AuthFlowPromptKind::AuthorizationUrl {
                url: login.url.clone(),
                instructions: Some("Open this URL to sign in with ChatGPT:".to_string()),
            })
            .await?;
        let value = login.wait_with_transport(transport, signal).await?;
        Ok(StoredCredential::Oauth {
            access: value.access,
            refresh: value.refresh,
            expires: value.expires as f64,
            extra: value.metadata,
        })
    }
}

pub struct KimiAuthFlow;

#[async_trait]
impl ProviderAuthFlow for KimiAuthFlow {
    fn provider_id(&self) -> ProviderId {
        ProviderId::new("kimi-coding")
    }

    fn display_name(&self) -> &str {
        "Kimi Code"
    }

    async fn login(
        &self,
        _store: &CredentialStore,
        transport: &dyn HttpTransport,
        prompter: &dyn AuthFlowPrompter,
        signal: AbortSignal,
    ) -> Result<StoredCredential, String> {
        let device =
            crate::gateways::kimi_oauth::start_with_transport(transport, signal.clone()).await?;
        prompter
            .present_prompt(AuthFlowPromptKind::DeviceCode {
                verification_uri: device.verification_uri_complete.clone(),
                user_code: device.user_code.clone(),
                message: None,
            })
            .await?;
        let value =
            crate::gateways::kimi_oauth::poll_with_transport(&device, transport, signal).await?;
        Ok(StoredCredential::Oauth {
            access: value.access,
            refresh: value.refresh,
            expires: value.expires as f64,
            extra: BTreeMap::new(),
        })
    }
}

pub struct MetaAuthFlow;

#[async_trait]
impl ProviderAuthFlow for MetaAuthFlow {
    fn provider_id(&self) -> ProviderId {
        ProviderId::new("meta")
    }

    fn display_name(&self) -> &str {
        "Meta"
    }

    async fn login(
        &self,
        _store: &CredentialStore,
        transport: &dyn HttpTransport,
        prompter: &dyn AuthFlowPrompter,
        signal: AbortSignal,
    ) -> Result<StoredCredential, String> {
        let device =
            crate::gateways::meta_oauth::start_with_transport(transport, signal.clone()).await?;
        prompter
            .present_prompt(AuthFlowPromptKind::DeviceCode {
                verification_uri: device.verification_uri.clone(),
                user_code: device.user_code.clone(),
                message: Some(
                    "Waiting for authorization and enabling Meta Model API access...".to_string(),
                ),
            })
            .await?;
        let value =
            crate::gateways::meta_oauth::poll_with_transport(&device, transport, signal).await?;
        Ok(StoredCredential::Oauth {
            access: value.access,
            refresh: value.refresh,
            expires: value.expires as f64,
            extra: BTreeMap::new(),
        })
    }
}

/// Resolves the built-in [`ProviderAuthFlow`] for `provider` (excluding host-configured
/// Radius browser/device selection or OpenAI installation `device-id`, which can pass
/// [`OpenAiChatGptAuthFlow`]).
pub fn builtin_oauth_flow(
    provider: &str,
    chatgpt_device_id: Option<String>,
) -> Option<Arc<dyn ProviderAuthFlow>> {
    match provider {
        "anthropic" => Some(Arc::new(pi_wire_anthropic::AnthropicAuthFlow)),
        "openai-codex" => Some(Arc::new(pi_wire_openai::plugin::OpenAiCodexAuthFlow)),
        "openai" => chatgpt_device_id.map(|device_id| {
            Arc::new(OpenAiChatGptAuthFlow { device_id }) as Arc<dyn ProviderAuthFlow>
        }),
        "xai" => Some(Arc::new(pi_wire_openai::xai::XAiAuthFlow)),
        "github-copilot" => Some(Arc::new(GitHubCopilotAuthFlow)),
        "openrouter" => Some(Arc::new(OpenRouterAuthFlow)),
        "kimi-coding" => Some(Arc::new(KimiAuthFlow)),
        "meta" => Some(Arc::new(MetaAuthFlow)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct ScriptedOAuthTransport {
        calls: Mutex<Vec<String>>,
        responses: Mutex<Vec<(u16, String)>>,
    }

    impl ScriptedOAuthTransport {
        fn new(responses: Vec<(u16, serde_json::Value)>) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                responses: Mutex::new(
                    responses
                        .into_iter()
                        .map(|(status, body)| (status, body.to_string()))
                        .collect(),
                ),
            }
        }

        fn next_response(
            &self,
            url: &str,
        ) -> Result<pi_provider_core::HttpResponse, pi_provider_core::TransportError> {
            self.calls.lock().unwrap().push(url.to_owned());
            let mut guard = self.responses.lock().unwrap();
            if guard.is_empty() {
                return Err(pi_provider_core::TransportError::Request(format!(
                    "unexpected transport request to {url}"
                )));
            }
            let (status, body) = guard.remove(0);
            Ok(pi_provider_core::HttpResponse {
                status,
                headers: Vec::new(),
                content_type: Some("application/json".into()),
                body: Box::pin(futures::stream::once(async move {
                    Ok(pi_provider_core::Bytes::from(body.into_bytes()))
                })),
            })
        }
    }

    #[async_trait]
    impl HttpTransport for ScriptedOAuthTransport {
        async fn post_json(
            &self,
            url: &str,
            _headers: &BTreeMap<String, String>,
            _body: &Arc<serde_json::value::RawValue>,
            _signal: AbortSignal,
        ) -> Result<pi_provider_core::HttpResponse, pi_provider_core::TransportError> {
            self.next_response(url)
        }

        async fn post_bytes(
            &self,
            url: &str,
            _headers: &BTreeMap<String, String>,
            _body: pi_provider_core::Bytes,
            _signal: AbortSignal,
        ) -> Result<pi_provider_core::HttpResponse, pi_provider_core::TransportError> {
            self.next_response(url)
        }

        async fn get(
            &self,
            url: &str,
            _headers: &BTreeMap<String, String>,
            _signal: AbortSignal,
        ) -> Result<pi_provider_core::HttpResponse, pi_provider_core::TransportError> {
            self.next_response(url)
        }
    }

    struct RecordingPrompter(Mutex<Vec<AuthFlowPromptKind>>);

    #[async_trait]
    impl AuthFlowPrompter for RecordingPrompter {
        async fn present_prompt(&self, prompt: AuthFlowPromptKind) -> Result<(), String> {
            self.0.lock().unwrap().push(prompt);
            Ok(())
        }

        async fn prompt_input(&self, _prompt: &str, _secret: bool) -> Result<String, String> {
            Ok(String::new())
        }
    }

    #[tokio::test]
    async fn kimi_and_meta_auth_flows_route_through_injected_http_transport_and_honor_abort() {
        let store = CredentialStore::new();
        let kimi_transport = ScriptedOAuthTransport::new(vec![
            (
                200,
                serde_json::json!({
                    "device_code": "kimi-dev",
                    "user_code": "KIMI-123",
                    "verification_uri": "https://auth.kimi.com/verify",
                    "verification_uri_complete": "https://auth.kimi.com/verify?code=KIMI-123",
                    "interval": 1,
                    "expires_in": 30
                }),
            ),
            (
                200,
                serde_json::json!({
                    "access_token": "kimi-access",
                    "refresh_token": "kimi-refresh",
                    "expires_in": 3600
                }),
            ),
        ]);
        let prompter = RecordingPrompter(Mutex::new(Vec::new()));
        let (_h1, s1) = pi_core::AbortHandle::new();
        let kimi_cred = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            KimiAuthFlow.login(&store, &kimi_transport, &prompter, s1),
        )
        .await
        .expect("KimiAuthFlow must use in-memory injected HttpTransport without network hang")
        .expect("KimiAuthFlow must succeed over injected HttpTransport");
        assert_eq!(kimi_cred.secret(), Some("kimi-access"));
        assert_eq!(kimi_transport.calls.lock().unwrap().len(), 2);

        // Pre-aborted signal must cancel Kimi polling without sleeping 15 minutes.
        let aborted_kimi_transport = ScriptedOAuthTransport::new(vec![(
            200,
            serde_json::json!({
                "device_code": "kimi-dev",
                "user_code": "KIMI-123",
                "verification_uri": "https://auth.kimi.com/verify",
                "verification_uri_complete": "https://auth.kimi.com/verify?code=KIMI-123",
                "interval": 60,
                "expires_in": 900
            }),
        )]);
        let (abort_handle, aborted_signal) = pi_core::AbortHandle::new();
        abort_handle.abort();
        let aborted = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            KimiAuthFlow.login(&store, &aborted_kimi_transport, &prompter, aborted_signal),
        )
        .await
        .expect("aborted KimiAuthFlow must return immediately");
        assert!(aborted.is_err());

        let meta_transport = ScriptedOAuthTransport::new(vec![
            (
                200,
                serde_json::json!({
                    "device_code": "meta-dev",
                    "user_code": "META-999",
                    "verification_uri": "https://auth.meta.com/device",
                    "interval": 1,
                    "expires_in": 30
                }),
            ),
            (200, serde_json::json!({ "access_token": "meta-identity" })),
            (200, serde_json::json!({ "api_key": "meta-minted-key" })),
        ]);
        let (_h2, s2) = pi_core::AbortHandle::new();
        let meta_cred = MetaAuthFlow
            .login(&store, &meta_transport, &prompter, s2)
            .await
            .expect("MetaAuthFlow must use injected HttpTransport");
        assert_eq!(meta_cred.secret(), Some("meta-minted-key"));
        assert_eq!(meta_transport.calls.lock().unwrap().len(), 3);
    }
}
