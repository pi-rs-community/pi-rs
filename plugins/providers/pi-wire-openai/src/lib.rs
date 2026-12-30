#![forbid(unsafe_code)]

//! Consolidated OpenAI wire-protocol family: OpenAI Responses & Chat Completions,
//! Codex WebSocket + SSE, Azure OpenAI Responses, xAI Grok, and Mistral Conversations.

pub mod azure;
pub mod chatgpt_oauth;
mod codex;
mod codex_auth;
mod completions_reasoning;
mod config;
mod error_class;
pub mod mistral;
mod oauth;
pub mod plugin;
mod provider;
mod request;
pub mod responses;
mod stream;
pub mod xai;

pub use azure::{
    AZURE_OPENAI_RESPONSES_API, AZURE_PROVIDER_ID, AzureOpenAiPlugin, AzureOpenAiResponsesConfig,
    AzureOpenAiResponsesProvider, azure_openai_models,
};
pub use codex::{
    CodexCredentials, CodexTransport, CodexTransportOptions, OPENAI_CODEX_RESPONSES_API,
    OpenAiCodexProvider, release_codex_runtime_scope,
};
pub use config::{OpenAiCompatibleConfig, OpenAiConfig};
pub use error_class::classify_openai_compatible_error;
pub use mistral::{
    MISTRAL_BASE_URL, MISTRAL_CONVERSATIONS_API, MISTRAL_PROVIDER_ID, MistralCompatibleConfig,
    MistralCompatibleProvider, MistralPlugin, mistral_models,
};
pub use oauth::{
    DeviceAuthorization as OpenAiDeviceAuthorization, OAuthCredential as OpenAiOAuthCredential,
    poll_device_authorization_with_transport as poll_openai_device_authorization_with_transport,
    refresh_with_transport as refresh_openai_oauth_with_transport,
    start_device_authorization_with_transport as start_openai_device_authorization_with_transport,
};
pub use pi_provider_core::pi_messages;
pub use plugin::{
    OpenAiCodexCatalogPlugin, OpenAiCodexPlugin, OpenAiCompatiblePlugin, OpenAiPlugin,
    openai_codex_models, openai_models,
};
pub use provider::{OpenAiCompatibleProvider, OpenAiProvider};
pub use request::OpenAiCompletionsCompat;
pub use responses::{
    OPENAI_RESPONSES_API, OpenAiResponsesCompat, OpenAiResponsesCompatibleProvider,
};
pub use xai::{XAiPlugin, XAiProvider};
