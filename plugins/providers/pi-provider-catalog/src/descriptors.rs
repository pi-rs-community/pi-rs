//! Unified declarative metadata table for built-in LLM providers.

use pi_provider_core::CredentialKind;

/// Declarative specification of a built-in provider's identity, environment variables,
/// OAuth capability, and dedicated wire routing status.
#[derive(Clone, Copy)]
pub struct ProviderDescriptor {
    pub id: &'static str,
    pub display_name: &'static str,
    pub environment: &'static [(&'static str, CredentialKind)],
    pub supports_oauth: bool,
    pub dedicated_builtin: bool,
    pub listed_in_auth_catalog: bool,
}

use CredentialKind::{ApiKey, Bearer, OAuth};

pub const PROVIDER_DESCRIPTORS: &[ProviderDescriptor] = &[
    ProviderDescriptor {
        id: "amazon-bedrock",
        display_name: "Amazon Bedrock",
        environment: &[("AWS_BEARER_TOKEN_BEDROCK", Bearer)],
        supports_oauth: false,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "anthropic",
        display_name: "Anthropic",
        environment: &[
            ("ANTHROPIC_AUTH_TOKEN", Bearer),
            ("ANTHROPIC_OAUTH_TOKEN", OAuth),
            ("ANTHROPIC_API_KEY", ApiKey),
        ],
        supports_oauth: true,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "azure",
        display_name: "Azure OpenAI",
        environment: &[("AZURE_OPENAI_API_KEY", ApiKey)],
        supports_oauth: false,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "azure-openai-responses",
        display_name: "Azure OpenAI Responses",
        environment: &[("AZURE_OPENAI_API_KEY", ApiKey)],
        supports_oauth: false,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "github-copilot",
        display_name: "GitHub Copilot",
        environment: &[("COPILOT_GITHUB_TOKEN", ApiKey)],
        supports_oauth: true,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "google",
        display_name: "Google Gemini",
        environment: &[("GEMINI_API_KEY", ApiKey)],
        supports_oauth: false,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "google-vertex",
        display_name: "Google Vertex AI",
        environment: &[("GOOGLE_CLOUD_API_KEY", ApiKey)],
        supports_oauth: false,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "kimi-coding",
        display_name: "Kimi Code",
        environment: &[("KIMI_API_KEY", ApiKey)],
        supports_oauth: true,
        dedicated_builtin: false,
        listed_in_auth_catalog: false,
    },
    ProviderDescriptor {
        id: "meta",
        display_name: "Meta",
        environment: &[],
        supports_oauth: true,
        dedicated_builtin: false,
        listed_in_auth_catalog: false,
    },
    ProviderDescriptor {
        id: "mistral",
        display_name: "Mistral",
        environment: &[("MISTRAL_API_KEY", ApiKey)],
        supports_oauth: false,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "openai",
        display_name: "OpenAI",
        environment: &[("OPENAI_API_KEY", ApiKey)],
        supports_oauth: true,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "openai-codex",
        display_name: "OpenAI Codex",
        environment: &[],
        supports_oauth: true,
        dedicated_builtin: false,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "openai-compatible",
        display_name: "OpenAI Compatible",
        environment: &[("OPENAI_API_KEY", ApiKey)],
        supports_oauth: false,
        dedicated_builtin: false,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "openrouter",
        display_name: "OpenRouter",
        environment: &[("OPENROUTER_API_KEY", ApiKey)],
        supports_oauth: true,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "radius",
        display_name: "Radius",
        environment: &[("RADIUS_API_KEY", ApiKey)],
        supports_oauth: true,
        dedicated_builtin: true,
        listed_in_auth_catalog: true,
    },
    ProviderDescriptor {
        id: "typesafe",
        display_name: "TypeSafe",
        environment: &[("TYPESAFE_API_KEY", ApiKey)],
        supports_oauth: false,
        dedicated_builtin: false,
        listed_in_auth_catalog: false,
    },
    ProviderDescriptor {
        id: "xai",
        display_name: "xAI",
        environment: &[("XAI_API_KEY", ApiKey)],
        supports_oauth: true,
        dedicated_builtin: false,
        listed_in_auth_catalog: true,
    },
];

pub fn provider_descriptor(id: &str) -> Option<&'static ProviderDescriptor> {
    PROVIDER_DESCRIPTORS.iter().find(|desc| desc.id == id)
}

pub fn builtin_provider_supports_oauth(id: &str) -> bool {
    provider_descriptor(id).is_some_and(|desc| desc.supports_oauth)
}

pub fn auth_catalog_builtin_provider_ids() -> Vec<String> {
    let mut ids: Vec<String> = PROVIDER_DESCRIPTORS
        .iter()
        .filter(|desc| desc.listed_in_auth_catalog)
        .map(|desc| desc.id.to_owned())
        .collect();
    ids.extend(
        crate::gateways::gateway_definitions()
            .iter()
            .map(|def| def.id.clone()),
    );
    ids.sort();
    ids.dedup();
    ids
}

/// Returns the sorted, deduplicated set of all built-in provider, cloud, and gateway
/// credential environment-variable names recognized by `pi-provider-catalog`.
pub fn catalog_credential_environment_variables() -> &'static [String] {
    static ENV_VARS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    ENV_VARS.get_or_init(|| {
        let mut names: Vec<String> = PROVIDER_DESCRIPTORS
            .iter()
            .flat_map(|desc| desc.environment.iter().map(|(name, _)| (*name).to_owned()))
            .collect();
        names.extend(
            crate::gateways::gateway_definitions()
                .iter()
                .flat_map(|def| def.environment.iter().cloned()),
        );
        for extra in [
            "CLOUDFLARE_API_KEY",
            "CLOUDFLARE_API_TOKEN",
            "GOOGLE_API_KEY",
            "GOOGLE_CLOUD_API_KEY",
            "GOOGLE_CLOUD_ACCESS_TOKEN",
            "GOOGLE_OAUTH_ACCESS_TOKEN",
            "AWS_BEARER_TOKEN_BEDROCK",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
        ] {
            names.push(extra.to_owned());
        }
        names.sort();
        names.dedup();
        names
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_credential_environment_variables_covers_all_descriptors_and_gateways() {
        let vars = catalog_credential_environment_variables();
        for desc in PROVIDER_DESCRIPTORS {
            for (env_name, _) in desc.environment {
                assert!(
                    vars.binary_search_by(|probe| probe.as_str().cmp(*env_name))
                        .is_ok(),
                    "missing descriptor env var `{env_name}` for provider `{}`",
                    desc.id
                );
            }
        }
        for gateway in crate::gateways::gateway_definitions() {
            for env_name in &gateway.environment {
                assert!(
                    vars.binary_search(env_name).is_ok(),
                    "missing gateway env var `{env_name}` for gateway `{}`",
                    gateway.id
                );
            }
        }
        for expected in ["TYPESAFE_API_KEY", "CEREBRAS_API_KEY", "NVIDIA_API_KEY"] {
            assert!(
                vars.binary_search_by(|probe| probe.as_str().cmp(expected))
                    .is_ok(),
                "expected `{expected}` in catalog credential env vars"
            );
        }
    }
}
