use std::collections::BTreeMap;

use pi_core::ProviderId;
use pi_plugin::ProviderError;

pub(crate) struct RedactedHeaders<'a>(pub(crate) &'a BTreeMap<String, String>);

impl std::fmt::Debug for RedactedHeaders<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_map()
            .entries(self.0.keys().map(|key| (key, &"[REDACTED]")))
            .finish()
    }
}

#[derive(Clone)]
pub struct OpenAiCompatibleConfig {
    pub provider_id: ProviderId,
    pub base_url: String,
    pub api_key: Option<String>,
    pub headers: BTreeMap<String, String>,
}

impl std::fmt::Debug for OpenAiCompatibleConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OpenAiCompatibleConfig")
            .field("provider_id", &self.provider_id)
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("headers", &RedactedHeaders(&self.headers))
            .finish()
    }
}

impl OpenAiCompatibleConfig {
    pub fn new(base_url: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self {
            provider_id: ProviderId::new("openai-compatible"),
            base_url: base_url.into(),
            api_key: Some(api_key.into()),
            headers: BTreeMap::new(),
        }
    }

    pub fn without_api_key(base_url: impl Into<String>) -> Self {
        Self {
            provider_id: ProviderId::new("openai-compatible"),
            base_url: base_url.into(),
            api_key: None,
            headers: BTreeMap::new(),
        }
    }

    pub fn provider_id(mut self, id: impl Into<ProviderId>) -> Self {
        self.provider_id = id.into();
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }
}

#[derive(Clone)]
pub struct OpenAiConfig {
    pub api_key: String,
    pub base_url: String,
    pub organization: Option<String>,
    pub project: Option<String>,
}

impl std::fmt::Debug for OpenAiConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OpenAiConfig")
            .field("api_key", &"[REDACTED]")
            .field("base_url", &self.base_url)
            .field("organization", &self.organization)
            .field("project", &self.project)
            .finish()
    }
}

impl OpenAiConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: "https://api.openai.com/v1".to_string(),
            organization: None,
            project: None,
        }
    }

    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    pub fn organization(mut self, value: impl Into<String>) -> Self {
        self.organization = Some(value.into());
        self
    }

    pub fn project(mut self, value: impl Into<String>) -> Self {
        self.project = Some(value.into());
        self
    }

    pub(crate) fn compatible_config(self) -> OpenAiCompatibleConfig {
        let mut config = OpenAiCompatibleConfig::new(self.base_url, self.api_key)
            .provider_id(ProviderId::new("openai"));
        if let Some(value) = self.organization {
            config = config.header("OpenAI-Organization", value);
        }
        if let Some(value) = self.project {
            config = config.header("OpenAI-Project", value);
        }
        config
    }
}

pub(crate) fn validate_config(config: &OpenAiCompatibleConfig) -> Result<(), ProviderError> {
    if config.base_url.trim().is_empty() {
        return Err(ProviderError::Failure(
            "base URL cannot be empty".to_string(),
        ));
    }
    if config
        .api_key
        .as_ref()
        .is_some_and(|key| key.contains(['\r', '\n']))
    {
        return Err(ProviderError::Failure("invalid API key".to_string()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_format_redacts_secrets() {
        let compat = OpenAiCompatibleConfig::new("https://api.example.com/v1", "sk-test-secret")
            .header("Authorization", "Bearer header-secret-token");
        let compat_dbg = format!("{compat:?}");
        assert!(compat_dbg.contains("[REDACTED]"), "got: {compat_dbg}");
        assert!(!compat_dbg.contains("sk-test-secret"), "got: {compat_dbg}");
        assert!(
            !compat_dbg.contains("header-secret-token"),
            "got: {compat_dbg}"
        );
        assert!(
            compat_dbg.contains("Authorization"),
            "header key must remain visible: {compat_dbg}"
        );

        let openai = OpenAiConfig::new("sk-test-secret");
        let openai_dbg = format!("{openai:?}");
        assert!(openai_dbg.contains("[REDACTED]"), "got: {openai_dbg}");
        assert!(!openai_dbg.contains("sk-test-secret"), "got: {openai_dbg}");
    }
}
