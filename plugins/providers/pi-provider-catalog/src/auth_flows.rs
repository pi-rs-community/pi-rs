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
        _transport: &dyn HttpTransport,
        prompter: &dyn AuthFlowPrompter,
        _signal: AbortSignal,
    ) -> Result<StoredCredential, String> {
        let device = crate::gateways::kimi_oauth::start().await?;
        prompter
            .present_prompt(AuthFlowPromptKind::DeviceCode {
                verification_uri: device.verification_uri_complete.clone(),
                user_code: device.user_code.clone(),
                message: None,
            })
            .await?;
        let value = crate::gateways::kimi_oauth::poll(&device).await?;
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
        _transport: &dyn HttpTransport,
        prompter: &dyn AuthFlowPrompter,
        _signal: AbortSignal,
    ) -> Result<StoredCredential, String> {
        let device = crate::gateways::meta_oauth::start().await?;
        prompter
            .present_prompt(AuthFlowPromptKind::DeviceCode {
                verification_uri: device.verification_uri.clone(),
                user_code: device.user_code.clone(),
                message: Some(
                    "Waiting for authorization and enabling Meta Model API access...".to_string(),
                ),
            })
            .await?;
        let value = crate::gateways::meta_oauth::poll(&device).await?;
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
