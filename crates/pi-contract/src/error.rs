use crate::{PluginError, ToolError};

pub type Result<T> = std::result::Result<T, CoreError>;

#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    #[error("provider request aborted")]
    Aborted,
    #[error("provider protocol error: {0}")]
    Protocol(String),
    #[error("provider failed: {0}")]
    Failure(String),
}

impl ProviderError {
    /// Removes the Rust diagnostic prefix added by this type's `Display` so
    /// provider error classifiers see the provider's original text.
    pub fn strip_display_prefix(text: &str) -> &str {
        text.strip_prefix("provider failed: ")
            .or_else(|| text.strip_prefix("provider protocol error: "))
            .unwrap_or(text)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error(transparent)]
    Plugin(#[from] PluginError),
    #[error(transparent)]
    Provider(#[from] ProviderError),
    #[error(transparent)]
    Tool(#[from] ToolError),
    #[error("duplicate plugin id: {0}")]
    DuplicatePlugin(String),
    #[error("duplicate provider plugin id: {0}")]
    DuplicateProviderPlugin(String),
    #[error("duplicate tool name: {0}")]
    DuplicateTool(String),
    #[error("duplicate provider id: {0}")]
    DuplicateProvider(String),
    #[error("duplicate provider override: {0}")]
    DuplicateProviderOverride(String),
    #[error("duplicate model: {0}")]
    DuplicateModel(String),
    #[error("duplicate model override: {0}")]
    DuplicateModelOverride(String),
    #[error("duplicate model catalog replacement: {0}")]
    DuplicateModelCatalogReplacement(String),
    #[error("cannot override unknown model: {0}")]
    ModelOverrideTargetNotFound(String),
    #[error("model {model} references unknown provider {provider}")]
    ModelProviderNotFound { provider: String, model: String },
    #[error("duplicate command name: {0}")]
    DuplicateCommand(String),
    #[error("tool not found: {0}")]
    ToolNotFound(String),
    #[error("provider not found: {0}")]
    ProviderNotFound(String),
}
