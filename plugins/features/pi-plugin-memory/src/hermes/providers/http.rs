//! HTTP/JSON adapter implementing [`ExternalMemoryProvider`] over shared
//! `pi_provider_core::ReqwestTransport` with request-time `apiKeyEnv` expansion.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use pi_core::AbortHandle;
use pi_provider_core::{HttpTransport, ReqwestTransport, collect_body_limited};
use serde::Deserialize;
use serde_json::{Value, json};

use super::port::{
    ExternalMemoryProvider, ExternalToolSpec, PreCompressPayload, PrefetchInput, ProviderError,
    ProviderInitContext, SessionEndPayload, TurnSyncPayload,
};
use crate::hermes::config::ExternalProviderConfig;

const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct ContentResponse {
    #[serde(default)]
    content: Option<String>,
}

/// Production HTTP adapter for remote/local external memory services backed by
/// the shared workspace `pi_provider_core::HttpTransport`.
pub(crate) struct HttpMemoryProvider {
    id: String,
    base_url: String,
    api_key_env: Option<String>,
    headers: BTreeMap<String, String>,
    tools: Vec<ExternalToolSpec>,
    transport: Arc<dyn HttpTransport>,
}

impl HttpMemoryProvider {
    pub(crate) fn from_config(config: &ExternalProviderConfig) -> Result<Self, ProviderError> {
        Self::from_config_with_transport(config, Arc::new(ReqwestTransport::default()))
    }

    pub(crate) fn from_config_with_transport(
        config: &ExternalProviderConfig,
        transport: Arc<dyn HttpTransport>,
    ) -> Result<Self, ProviderError> {
        let tools = config
            .tools
            .iter()
            .map(|tool| ExternalToolSpec {
                name: tool.name.clone(),
                label: tool.label.clone(),
                description: tool.description.clone(),
                parameters: tool.parameters.clone(),
            })
            .collect();
        Ok(Self {
            id: config.id.clone(),
            base_url: config.base_url.trim_end_matches('/').to_string(),
            api_key_env: config.api_key_env.clone(),
            headers: config.headers.clone(),
            tools,
            transport,
        })
    }

    fn endpoint(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.base_url)
    }

    /// Expands `apiKeyEnv` strictly at request time so secrets never live in
    /// config snapshots, struct fields, or logs.
    fn request_headers(&self) -> BTreeMap<String, String> {
        let mut map = self.headers.clone();
        if let Some(env_name) = self.api_key_env.as_deref()
            && let Ok(secret) = std::env::var(env_name)
            && !secret.trim().is_empty()
        {
            map.insert(
                "authorization".to_string(),
                format!("Bearer {}", secret.trim()),
            );
        }
        map
    }

    async fn post_json_body<T: serde::Serialize>(
        &self,
        suffix: &str,
        body: &T,
    ) -> Result<(u16, String), ProviderError> {
        let headers = self.request_headers();
        let raw = Arc::from(
            serde_json::value::to_raw_value(body)
                .map_err(|error| ProviderError::Unavailable(error.to_string()))?,
        );
        let (_abort, signal) = AbortHandle::new();
        let response = self
            .transport
            .post_json(&self.endpoint(suffix), &headers, &raw, signal)
            .await
            .map_err(|error| ProviderError::Transport(error.to_string()))?;
        let status = response.status;
        let text = collect_body_limited(response.body, MAX_RESPONSE_BYTES)
            .await
            .map_err(|error| ProviderError::Transport(error.to_string()))?;
        Ok((status, text))
    }

    async fn post_empty<T: serde::Serialize>(
        &self,
        suffix: &str,
        body: &T,
    ) -> Result<(), ProviderError> {
        let (status, _) = self.post_json_body(suffix, body).await?;
        if !(200..300).contains(&status) {
            return Err(ProviderError::Transport(format!(
                "POST {suffix} failed with HTTP {status}"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl ExternalMemoryProvider for HttpMemoryProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn tool_specs(&self) -> Vec<ExternalToolSpec> {
        self.tools.clone()
    }

    async fn initialize(&self, ctx: &ProviderInitContext) -> Result<(), ProviderError> {
        self.post_empty("/v1/initialize", ctx).await
    }

    async fn system_prompt_block(&self) -> Result<Option<String>, ProviderError> {
        let headers = self.request_headers();
        let (_abort, signal) = AbortHandle::new();
        let response = self
            .transport
            .get(&self.endpoint("/v1/system-prompt"), &headers, signal)
            .await
            .map_err(|error| ProviderError::Transport(error.to_string()))?;
        let status = response.status;
        if status == 404 || status == 204 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(ProviderError::Transport(format!(
                "GET /v1/system-prompt failed with HTTP {status}"
            )));
        }
        let body = collect_body_limited(response.body, MAX_RESPONSE_BYTES)
            .await
            .map_err(|error| ProviderError::Transport(error.to_string()))?;
        let parsed: ContentResponse = serde_json::from_str(&body)
            .map_err(|error| ProviderError::InvalidResponse(error.to_string()))?;
        Ok(parsed
            .content
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty()))
    }

    async fn prefetch(&self, input: &PrefetchInput) -> Result<Option<String>, ProviderError> {
        let (status, body) = self.post_json_body("/v1/prefetch", input).await?;
        if status == 204 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(ProviderError::Transport(format!(
                "POST /v1/prefetch failed with HTTP {status}"
            )));
        }
        let parsed: ContentResponse = serde_json::from_str(&body)
            .map_err(|error| ProviderError::InvalidResponse(error.to_string()))?;
        Ok(parsed
            .content
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty()))
    }

    async fn sync_turn(&self, payload: &TurnSyncPayload) -> Result<(), ProviderError> {
        self.post_empty("/v1/sync-turn", payload).await
    }

    async fn on_pre_compress(&self, payload: &PreCompressPayload) -> Result<(), ProviderError> {
        self.post_empty("/v1/pre-compress", payload).await
    }

    async fn on_session_end(&self, payload: &SessionEndPayload) -> Result<(), ProviderError> {
        self.post_empty("/v1/session-end", payload).await
    }

    async fn call_tool(&self, name: &str, args: Value) -> Result<Value, ProviderError> {
        if !self.tools.iter().any(|tool| tool.name == name) {
            return Err(ProviderError::ToolNotFound(name.to_string()));
        }
        let encoded_name = crate::hermes::tools::percent_encode(name);
        let suffix = format!("/v1/tools/{encoded_name}");
        let (status, body) = self
            .post_json_body(&suffix, &json!({ "arguments": args }))
            .await?;
        if !(200..300).contains(&status) {
            return Err(ProviderError::Transport(format!(
                "POST {suffix} failed with HTTP {status}"
            )));
        }
        serde_json::from_str::<Value>(&body)
            .map_err(|error| ProviderError::InvalidResponse(error.to_string()))
    }

    async fn shutdown(&self) -> Result<(), ProviderError> {
        self.post_empty("/v1/shutdown", &json!({})).await
    }
}
