#![forbid(unsafe_code)]

//! Unified built-in LLM provider catalog, declarative `ProviderDescriptor` registry,
//! `ProviderAuthFlow` login handlers, `models.json` routing, OpenRouter/Copilot/Gateway
//! multi-wire routers, live catalog refresh, and non-session authentication readiness checks.

pub mod auth_flows;
mod builtin;
mod check;
mod config;
pub mod copilot;
pub mod descriptors;
mod dynamic;
pub mod gateways;
pub mod models;
mod oauth;
pub mod openrouter;
mod refresh;

#[cfg(test)]
mod tests;

pub use auth_flows::{
    GitHubCopilotAuthFlow, KimiAuthFlow, MetaAuthFlow, OpenAiChatGptAuthFlow, OpenRouterAuthFlow,
    builtin_oauth_flow,
};
pub use builtin::{BuiltinProviderSet, ProviderPluginSink};
pub use check::{
    AuthCheckDefaults, AuthCheckOptions, AuthCheckResult, AuthCheckStatus, check_provider_auth,
};
pub use config::{
    DEFAULT_PRIMARY_BASE_URL, DEFAULT_PRIMARY_PROVIDER, ProviderCatalogConfig, RadiusCacheWriter,
};
pub use descriptors::{
    PROVIDER_DESCRIPTORS, ProviderDescriptor, auth_catalog_builtin_provider_ids,
    builtin_provider_supports_oauth, catalog_credential_environment_variables, provider_descriptor,
};
pub use dynamic::{
    DynamicProviderCandidate, DynamicProviderOverlay, DynamicProviderPreparation,
    DynamicProviderSeed,
};
pub use models::{ModelsPlugin, ModelsPluginOptions, models_json_schema};
pub use oauth::{
    BuiltinOAuthRefresher, builtin_credential_source, builtin_credential_source_with_precedence,
    builtin_credential_source_with_precedence_and_transport,
    builtin_credential_source_with_transport, provider_environment_variables,
    read_environment_credential,
};
pub use pi_provider_core::{
    AuthCredentialSource, CredentialPrecedence, CredentialRepository, CredentialStore, EnvLookup,
    OAuthRefreshFuture, OAuthRefresher, StoredCredential, map_env_lookup, pkce_s256_challenge,
    process_env_lookup,
};
pub use pi_wire_anthropic::AnthropicRuntimeScope;

/// Releases session-scoped provider caches (Codex WebSockets and Anthropic message threads)
/// when a live session runtime scope closes.
pub fn release_runtime_scope(runtime_scope: u64) {
    pi_wire_openai::release_codex_runtime_scope(runtime_scope);
    pi_wire_anthropic::clear_scoped_message_thread_state(runtime_scope);
}
