//! Canonical provider environment-variable mapping and built-in OAuth token refresh.

use std::collections::BTreeMap;
use std::sync::Arc;

use pi_provider_core::{
    AuthCredentialSource, CredentialKind, CredentialPrecedence, CredentialRepository, EnvLookup,
    OAuthRefresher, StoredCredential,
};

pub fn provider_environment_variables(
    provider: &str,
    include_openai_compatible: bool,
    is_radius: bool,
) -> Vec<(String, CredentialKind)> {
    if provider == "openai-compatible" && !include_openai_compatible {
        return Vec::new();
    }
    if let Some(descriptor) = crate::descriptors::provider_descriptor(provider)
        && !descriptor.environment.is_empty()
    {
        return descriptor
            .environment
            .iter()
            .map(|(key, kind)| ((*key).to_owned(), kind.clone()))
            .collect();
    }
    if let Some(definition) = crate::gateways::gateway_definitions()
        .iter()
        .find(|definition| definition.id == provider)
    {
        return definition
            .environment
            .iter()
            .map(|key| (key.clone(), CredentialKind::ApiKey))
            .collect();
    }
    if is_radius {
        return vec![("RADIUS_API_KEY".to_owned(), CredentialKind::ApiKey)];
    }
    Vec::new()
}

pub fn read_environment_credential(
    provider: &str,
    is_radius: bool,
    env_lookup: Option<&EnvLookup>,
) -> Option<(String, &'static str)> {
    let lookup = env_lookup?;
    provider_environment_variables(provider, true, is_radius)
        .into_iter()
        .find_map(|(name, kind)| {
            lookup(&name).map(|value| {
                (
                    value,
                    match kind {
                        CredentialKind::OAuth => "oauth",
                        CredentialKind::ApiKey | CredentialKind::Bearer => "api_key",
                    },
                )
            })
        })
}

#[derive(Clone, Default)]
pub struct BuiltinOAuthRefresher {
    radius_gateways: BTreeMap<String, String>,
    default_radius_gateway: Option<String>,
    transport: Option<Arc<dyn pi_provider_core::HttpTransport>>,
}

impl std::fmt::Debug for BuiltinOAuthRefresher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BuiltinOAuthRefresher")
            .field("radius_gateways", &self.radius_gateways)
            .field("default_radius_gateway", &self.default_radius_gateway)
            .finish()
    }
}

impl BuiltinOAuthRefresher {
    pub fn new(
        radius_gateways: BTreeMap<String, String>,
        default_radius_gateway: Option<String>,
    ) -> Self {
        Self {
            radius_gateways,
            default_radius_gateway,
            transport: None,
        }
    }

    pub fn with_transport(mut self, transport: Arc<dyn pi_provider_core::HttpTransport>) -> Self {
        self.transport = Some(transport);
        self
    }
}

#[async_trait::async_trait]
impl OAuthRefresher for BuiltinOAuthRefresher {
    async fn refresh(
        &self,
        _repository: &dyn CredentialRepository,
        provider: &str,
        credential: StoredCredential,
    ) -> Result<StoredCredential, String> {
        let StoredCredential::Oauth {
            refresh, mut extra, ..
        } = credential
        else {
            return Ok(credential);
        };
        if refresh.trim().is_empty() {
            return Err(format!(
                "stored {provider} OAuth token expired; run `pi auth login {provider} --oauth`"
            ));
        }
        let default_transport: Arc<dyn pi_provider_core::HttpTransport> = match &self.transport {
            Some(transport) => Arc::clone(transport),
            None => Arc::new(pi_provider_core::ReqwestTransport::new()),
        };
        let (_, signal) = pi_core::AbortHandle::new();

        let radius_gateway = if provider == "radius"
            || extra
                .get("oauthProvider")
                .and_then(serde_json::Value::as_str)
                == Some("radius")
        {
            self.radius_gateways
                .get(provider)
                .cloned()
                .or_else(|| {
                    extra
                        .get("gatewayUrl")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned)
                })
                .or_else(|| {
                    (provider == "radius").then(|| {
                        self.default_radius_gateway.clone().unwrap_or_else(|| {
                            crate::gateways::radius::DEFAULT_RADIUS_GATEWAY.to_owned()
                        })
                    })
                })
        } else {
            self.radius_gateways.get(provider).cloned()
        };
        let (access, refresh, expires) = match provider {
            "openai" => {
                let value = pi_wire_openai::chatgpt_oauth::refresh_with_transport(
                    &refresh,
                    extra
                        .get("clientId")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or(""),
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                extra.extend(value.metadata);
                (value.access, value.refresh, value.expires)
            }
            "kimi-coding" => {
                let value = crate::gateways::kimi_oauth::refresh_with_transport(
                    &refresh,
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                (value.access, value.refresh, value.expires)
            }
            "meta" => {
                let value = crate::gateways::meta_oauth::refresh_with_transport(
                    &refresh,
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                (value.access, value.refresh, value.expires)
            }
            "anthropic" => {
                let value = pi_wire_anthropic::refresh_with_transport(
                    &refresh,
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                (value.access, value.refresh, value.expires)
            }
            "xai" => {
                let value = pi_wire_openai::xai::refresh_with_transport(
                    &refresh,
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                (value.access, value.refresh, value.expires)
            }
            "openai-codex" => {
                let value = pi_wire_openai::refresh_openai_oauth_with_transport(
                    &refresh,
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                (value.access, value.refresh, value.expires)
            }
            "github-copilot" => {
                let value = crate::copilot::oauth::refresh_with_transport(
                    &refresh,
                    extra
                        .get("enterpriseUrl")
                        .and_then(serde_json::Value::as_str),
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                extra.insert(
                    "availableModelIds".into(),
                    serde_json::json!(value.available_model_ids),
                );
                (value.access, value.refresh, value.expires)
            }
            _ if radius_gateway.is_some() => {
                let gateway = radius_gateway.expect("checked Some");
                let value = crate::gateways::radius::oauth::refresh_with_transport(
                    &gateway,
                    &refresh,
                    default_transport.as_ref(),
                    signal,
                )
                .await?;
                if let Some(scope) = value.scope {
                    extra.insert("scope".into(), serde_json::Value::String(scope));
                }
                (value.access, value.refresh, value.expires)
            }
            _ => {
                return Err(format!(
                    "provider {provider} does not support OAuth refresh"
                ));
            }
        };
        Ok(StoredCredential::Oauth {
            access,
            refresh,
            expires: expires as f64,
            extra,
        })
    }
}

pub fn builtin_credential_source(
    credentials: Arc<dyn CredentialRepository>,
    radius_gateways: &BTreeMap<String, String>,
    env_lookup: Option<EnvLookup>,
    provider: &str,
    explicit: Option<String>,
) -> Arc<dyn pi_provider_core::CredentialSource> {
    builtin_credential_source_with_precedence(
        credentials,
        radius_gateways,
        env_lookup,
        provider,
        explicit,
        CredentialPrecedence::EnvironmentFirst,
    )
}

pub fn builtin_credential_source_with_precedence(
    credentials: Arc<dyn CredentialRepository>,
    radius_gateways: &BTreeMap<String, String>,
    env_lookup: Option<EnvLookup>,
    provider: &str,
    explicit: Option<String>,
    precedence: CredentialPrecedence,
) -> Arc<dyn pi_provider_core::CredentialSource> {
    let is_radius = radius_gateways.contains_key(provider);
    let environment = provider_environment_variables(provider, false, is_radius);
    let default_radius_gateway = env_lookup
        .as_ref()
        .and_then(|lookup| lookup(crate::gateways::radius::ENV_RADIUS_GATEWAY))
        .map(|url| crate::gateways::radius::normalize_radius_gateway_url(&url));
    let refresher = Arc::new(BuiltinOAuthRefresher::new(
        radius_gateways.clone(),
        default_radius_gateway,
    ));
    Arc::new(
        AuthCredentialSource::new(credentials, provider)
            .with_explicit_key(explicit)
            .with_environment(environment, env_lookup)
            .with_precedence(precedence)
            .with_refresher(refresher),
    )
}
