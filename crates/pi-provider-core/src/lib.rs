#![forbid(unsafe_code)]

//! Core provider contracts, `ModelRuntime` catalog, `aho-corasick` error classifier,
//! shared HTTP/2 transport, Server-Sent Events, and OAuth credential primitives.

extern crate self as pi_provider_core;

pub use pi_macros::provider_plugin;
#[doc(hidden)]
pub use pi_plugin::__plugin_async_trait;
pub use pi_plugin::{
    AbortHandle, AbortSignal, AnyModelSpec, ClassifierContext, ClassifierModelSpec,
    ClassifierOptions, ClassifierResult, CoreError, DeferredHandle, Environment, FrozenRegistries,
    ImageModelSpec, ImagesContext, ImagesOptions, ImagesResult, Message, ModelId, ModelSpec,
    ModelType, PluginContextEpoch, PluginContextHandle, PluginDiagnostic, PluginDiagnosticObserver,
    PluginDiagnosticSubscription, PluginError, PluginId, PrepareContext, PrepareError,
    PrepareResult, ProviderError, ProviderHook, ProviderId, RegistriesBuilder, Result, StreamEvent,
    ThinkingBudgets, ThinkingLevel, ToolSpec,
};

mod auth_source;
mod auth_store;
mod constrained_sampling;
mod credentials;
mod headers;
mod model_runtime;
pub mod openrouter;
pub mod pi_messages;
mod prompt_cache;
mod provider;
mod provider_error;
mod provider_plugin;
mod sampling;
mod sse;
mod strict_tool_limits;
mod thinking_budget;
pub mod transform_messages;
mod transport;
mod typed_models;

pub use auth_source::{
    AuthCredentialSource, CredentialPrecedence, EnvLookup, OAuthRefreshFuture, OAuthRefresher,
    map_env_lookup, needs_oauth_refresh, pkce_s256_challenge, process_env_lookup,
    resolve_configured_api_key, resolve_configured_api_key_with,
};
pub use auth_store::{CredentialRepository, CredentialStore, StoredCredential, raw_metadata};
pub use bytes::Bytes;
pub use constrained_sampling::{
    GrammarInputBuffer, GrammarSampling, grammar_tool_input_properties, resolve_grammar_sampling,
    resolve_json_schema_sampling, resolve_json_schema_sampling_with,
};
pub use credentials::{CredentialKind, CredentialProvider, CredentialSource, ProviderCredential};
pub use headers::{insert_header, remove_header};
pub use model_runtime::{
    MODEL_RUNTIME_SLOT, ModelCatalogBuilder, ModelRuntime, ProviderFrozenRegistriesExt,
    ProviderRegistriesBuilderExt, ProviderStatus,
};
pub use openrouter::{
    OPENROUTER_CATEGORIES, OPENROUTER_REFERER, OPENROUTER_TITLE, apply_openrouter_reported_cost,
    combine_openrouter_raw_stop_reason, insert_openrouter_attribution_headers,
    is_openrouter_endpoint, openrouter_empty_stop_error, read_openrouter_native_finish_reason,
};
pub use prompt_cache::{
    OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH, clamp_prompt_cache_key, lookup_provider_env,
    resolve_cache_retention,
};
pub use provider::{
    CacheRetention, Provider, ProviderAvailability, ProviderCallContext, ProviderRequest,
    ProviderStream, next_provider_stream_event, provider_stream_from_iter,
};
pub use provider_error::{
    ProviderErrorClass, classify_provider_error_message, classify_provider_error_message_with,
};
pub use provider_plugin::{
    AfterProviderResponseEvent, AuthFlowPromptKind, AuthFlowPrompter, BeforeProviderHeadersEvent,
    BeforeProviderRequestEvent, ProviderAuthFlow, ProviderPlugin, ProviderPluginContext,
    ProviderPluginDriver, ProviderRegisterContext,
};
pub use sampling::resolve_sampling_params;
pub use sse::{SseDecoder, SseEvent};
pub use strict_tool_limits::{
    clear_strict_tool_limits, disable_preferred_strict_tools, has_exceeded_strict_tool_limits,
    is_strict_tool_limit_error, mark_strict_tool_limits_exceeded, prefers_json_schema_sampling,
    with_provider_diagnostic,
};
pub use thinking_budget::{
    MIN_ANSWER_TOKENS, adjust_max_tokens_for_thinking, clamp_max_tokens_to_context,
    clamp_thinking_budget_to_answer_room, default_thinking_budget, estimate_request_input_tokens,
    thinking_budget_for_level,
};
pub use transform_messages::{
    ERROR_TOOL_IMAGE_PLACEHOLDER, NON_VISION_TOOL_IMAGE_PLACEHOLDER,
    NON_VISION_USER_IMAGE_PLACEHOLDER, SplitErrorToolResult, TransformTarget,
    split_error_tool_result_images, target_for, transform_messages,
};
pub use transport::{
    CONNECT_TIMEOUT_ENV, HttpBodyStream, HttpResponse, HttpTransport, REQUEST_TIMEOUT_ENV,
    ReqwestTransport, ReqwestTransportConfig, STREAM_IDLE_TIMEOUT_ENV, TransportError,
    TransportRetryOverride, collect_body_limited, collect_bytes_limited, encode_form_urlencoded,
    ensure_default_tls_provider, get_with_provider_hooks,
    get_with_provider_hooks_and_retry_override, oauth_get, oauth_post_form, oauth_post_json,
    post_bytes_with_provider_hooks, post_bytes_with_provider_hooks_and_retry_override,
    post_json_with_provider_hooks, post_json_with_provider_hooks_and_retry_override,
    read_error_response, shared_reqwest_client, shared_reqwest_client_with_connect_timeout,
};

/// Parses an encoded JSON request payload into an [`Arc<serde_json::value::RawValue>`]
/// using stack-safe deserialization (`pi_core::json::parse_raw_value`).
pub fn encode_raw_request_payload(
    encoded: Vec<u8>,
) -> std::result::Result<std::sync::Arc<serde_json::value::RawValue>, ProviderError> {
    pi_core::json::parse_raw_value(&encoded)
        .map_err(|error| ProviderError::Protocol(error.to_string()))
}
