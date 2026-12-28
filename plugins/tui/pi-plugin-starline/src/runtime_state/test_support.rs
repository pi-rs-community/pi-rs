//! Lightweight in-memory [`PluginContext`] test double backed by [`PluginContextEpoch`].
//!
//! Lets unit tests exercise the real `SessionContext` / `ModelsContext` paths inside
//! [`super::StarlineRuntimeState`] without carrying `#[cfg(test)]` stub fields on production
//! state structs.

use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use pi_contract::{
    ContextUsage, ModelsContextAccess, PluginContextEpoch, PluginContextError, PluginContextResult,
    ScopedModel, SessionContextAccess, UiContextAccess,
};
use pi_core::{ContextBudget, ModelSpec, ThinkingLevel, ToolSpec, Usage};
use serde_json::value::RawValue;

use super::StarlineRuntimeState;

#[derive(Default)]
pub(crate) struct FakeSessionData {
    pub(crate) cwd: PathBuf,
    pub(crate) session_name: Option<String>,
    pub(crate) header: Option<Arc<RawValue>>,
    pub(crate) entries: Vec<Arc<RawValue>>,
    pub(crate) context_entries: Vec<Arc<RawValue>>,
    pub(crate) context_usage: Option<ContextUsage>,
    pub(crate) session_usage: Option<Usage>,
    pub(crate) context_budget: Option<ContextBudget>,
    pub(crate) system_prompt: String,
    pub(crate) all_tools: Vec<ToolSpec>,
    pub(crate) active_tools: Vec<String>,
    pub(crate) pending_messages: (Vec<String>, Vec<String>),
    pub(crate) current_model: Option<ModelSpec>,
    pub(crate) scoped_models: Vec<ScopedModel>,
    pub(crate) available_models: Vec<ModelSpec>,
    pub(crate) thinking_level: Option<ThinkingLevel>,
}

#[derive(Clone, Default)]
pub(crate) struct FakeSessionHost {
    data: Arc<RwLock<FakeSessionData>>,
}

impl FakeSessionHost {
    pub(crate) fn new(data: FakeSessionData) -> Self {
        Self {
            data: Arc::new(RwLock::new(data)),
        }
    }

    #[cfg(feature = "ratatui")]
    pub(crate) fn mutate(&self, f: impl FnOnce(&mut FakeSessionData)) {
        let mut guard = self
            .data
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard);
    }

    /// Binds a real `SessionContext` and `ModelsContext` to `runtime` via `on_session_start`.
    pub(crate) fn bind_to(&self, runtime: &StarlineRuntimeState) {
        let epoch = PluginContextEpoch::new(Arc::new(self.clone()));
        let parts = epoch.context();
        runtime.on_session_start(parts.session, parts.models, None, false, false);
    }
}

#[async_trait]
impl SessionContextAccess for FakeSessionHost {
    fn session_dir(&self) -> PluginContextResult<PathBuf> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cwd
            .clone())
    }

    fn session_name(&self) -> PluginContextResult<Option<String>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .session_name
            .clone())
    }

    fn session_header(&self) -> PluginContextResult<Arc<RawValue>> {
        let guard = self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.header.clone().unwrap_or_else(|| {
            Arc::from(RawValue::from_string(r#"{"type":"session"}"#.to_string()).unwrap())
        }))
    }

    fn session_entries(&self) -> PluginContextResult<Vec<Arc<RawValue>>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .clone())
    }

    fn session_context_entries(&self) -> PluginContextResult<Vec<Arc<RawValue>>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .context_entries
            .clone())
    }

    fn context_usage(&self) -> PluginContextResult<Option<ContextUsage>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .context_usage
            .clone())
    }

    fn session_usage(&self) -> PluginContextResult<Usage> {
        self.data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .session_usage
            .clone()
            .ok_or_else(|| PluginContextError::Unavailable("session usage unset".into()))
    }

    fn context_budget(&self) -> PluginContextResult<Option<ContextBudget>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .context_budget
            .clone())
    }

    fn system_prompt(&self) -> PluginContextResult<String> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .system_prompt
            .clone())
    }

    fn all_tools(&self) -> PluginContextResult<Vec<ToolSpec>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .all_tools
            .clone())
    }

    fn active_tools(&self) -> PluginContextResult<Vec<String>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active_tools
            .clone())
    }

    fn pending_messages(&self) -> PluginContextResult<(Vec<String>, Vec<String>)> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending_messages
            .clone())
    }
}

#[async_trait]
impl ModelsContextAccess for FakeSessionHost {
    fn model(&self) -> PluginContextResult<Option<ModelSpec>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .current_model
            .clone())
    }

    fn scoped_models(&self) -> PluginContextResult<Vec<ScopedModel>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .scoped_models
            .clone())
    }

    fn available_models(&self) -> PluginContextResult<Vec<ModelSpec>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .available_models
            .clone())
    }

    fn thinking_level(&self) -> PluginContextResult<Option<ThinkingLevel>> {
        Ok(self
            .data
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .thinking_level)
    }
}

#[async_trait]
impl UiContextAccess for FakeSessionHost {}

/// Builds a test [`ModelSpec`] with configurable reasoning and context window.
pub(crate) fn test_model(
    provider: &str,
    id: &str,
    reasoning: bool,
    context_window: u64,
) -> ModelSpec {
    let mut spec = ModelSpec::new(provider, id, id, "openai-completions");
    spec.reasoning = reasoning;
    spec.context_window = context_window;
    spec
}

/// Encodes one assistant message JSONL entry carrying `usage` for session replay tests.
#[cfg(feature = "ratatui")]
pub(crate) fn assistant_usage_entry(usage: &Usage) -> Arc<RawValue> {
    let value = serde_json::json!({
        "type": "message",
        "message": {
            "role": "assistant",
            "usage": usage,
        }
    });
    Arc::from(serde_json::value::to_raw_value(&value).expect("valid usage json"))
}
