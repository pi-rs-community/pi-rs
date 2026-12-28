//! Read-only queries over a live session, without exposing its mutable owners.

use std::path::Path;
use std::sync::Arc;

use pi_agent::{PiRuntime, ResourceDiagnostic};
use pi_contract::{CommandSpec, ContextUsage, PluginDiagnostic};
use pi_core::{Environment, ModelId, ModelSpec, PluginId, ProviderId, ToolSpec};
use pi_provider_core::ProviderStatus;

use crate::{
    BranchQuery, EntryQuery, HistoryError, SessionContext, SessionDocument, SessionError,
    SessionHeader, SessionLocation, SessionStats, SessionStore, SessionSummary, SharedLaneRecord,
    SharedSessionRecord, build_context_entries, current_session_context_tokens,
};

impl super::Generation {
    /// Historical usage for the default projection, with stale checkpoints left unknown.
    /// This differs from both configured live context and the latest request's budget.
    pub(crate) fn context_usage(&self) -> Result<Option<ContextUsage>, HistoryError> {
        let Some(context_window) = self.active_context_window() else {
            return Ok(None);
        };
        let seq = self.log.sequence();
        let cached = self
            .cached_context_tokens
            .load()
            .as_deref()
            .copied()
            .filter(|(cached_seq, _)| *cached_seq == seq)
            .map(|(_, tokens)| tokens);
        let tokens = match cached {
            Some(tokens) => tokens,
            None => {
                let branch = self.log.branch_entries()?;
                let context = self.log.context()?;
                let computed = current_session_context_tokens(&branch, &context.messages)?
                    .map(|usage| usage.tokens);
                if self.log.sequence() == seq {
                    self.cached_context_tokens
                        .store(Some(Arc::new((seq, computed))));
                }
                computed
            }
        };
        let percent = tokens.map(|tokens| {
            if context_window == 0 {
                0.0
            } else {
                tokens as f64 / context_window as f64 * 100.0
            }
        });
        Ok(Some(ContextUsage {
            tokens,
            context_window,
            percent,
        }))
    }

    /// Canonical session context before provider conversion, including opaque message extensions.
    pub(crate) fn context_messages(&self) -> Result<Vec<crate::AgentMessage>, SessionError> {
        Ok(self
            .log
            .context_with_options(self.context_updates.options())?
            .messages)
    }
}

/// Generation and catalog queries. This view cannot configure or reload the session.
/// Read the current tool selection from the session snapshot.
///
/// ```compile_fail
/// fn configure(generation: &pi_session::GenerationHandle) {
///     generation.catalog().set_active_tools(["read"]);
/// }
/// ```
/// ```compile_fail
/// async fn reload(generation: &pi_session::GenerationHandle) {
///     generation.catalog().reload().await;
/// }
/// ```
#[derive(Clone)]
pub struct SessionCatalog {
    pub(crate) runtime: PiRuntime,
}

impl SessionCatalog {
    pub fn env(&self) -> &Environment {
        self.runtime.env()
    }

    pub fn generation(&self) -> u64 {
        self.runtime.generation()
    }

    pub fn execution_origin(&self) -> pi_contract::SessionExecutionOrigin {
        self.runtime.execution_origin()
    }

    pub fn models(&self) -> Vec<ModelSpec> {
        self.runtime.models()
    }

    pub fn presenters(&self) -> Arc<pi_contract::PresentationRegistry> {
        self.runtime.presenters()
    }

    pub fn registries(&self) -> Arc<pi_contract::FrozenRegistries> {
        self.runtime.registries()
    }

    pub fn available_models(&self) -> Vec<ModelSpec> {
        self.runtime.available_models()
    }

    pub fn model(&self, provider: &ProviderId, model: &ModelId) -> Option<ModelSpec> {
        self.runtime.model(provider, model)
    }

    pub fn resolve_model_reference(
        &self,
        provider: &ProviderId,
        reference: &str,
    ) -> Option<ModelSpec> {
        self.runtime.resolve_model_reference(provider, reference)
    }

    pub fn resolve_available_model_reference(
        &self,
        provider: &ProviderId,
        reference: &str,
    ) -> Option<ModelSpec> {
        self.runtime
            .resolve_available_model_reference(provider, reference)
    }

    pub fn provider_statuses(&self) -> Vec<ProviderStatus> {
        self.runtime.provider_statuses()
    }

    pub fn provider_name(&self, provider: &ProviderId) -> Option<String> {
        self.runtime.provider_name(provider)
    }

    pub fn provider_is_available(&self, provider: &ProviderId) -> bool {
        self.runtime.provider_is_available(provider)
    }

    pub fn has_provider(&self, provider: &ProviderId) -> bool {
        self.runtime.has_provider(provider)
    }

    pub fn tool_specs(&self) -> Vec<ToolSpec> {
        self.runtime.tool_specs()
    }

    pub fn tool_infos(&self) -> Vec<pi_contract::ToolInfo> {
        self.runtime.tool_infos()
    }

    pub fn command_specs(&self) -> Vec<CommandSpec> {
        self.runtime.command_specs()
    }

    pub fn command_completions(&self) -> Vec<pi_contract::CommandCompletions> {
        self.runtime.command_completions()
    }

    pub fn command_catalog(&self) -> Vec<pi_contract::CommandCatalogEntry> {
        self.runtime.command_catalog()
    }

    pub fn plugin_order(&self) -> Vec<PluginId> {
        self.runtime.plugin_order()
    }

    pub fn provider_plugin_order(&self) -> Vec<PluginId> {
        self.runtime.provider_plugin_order()
    }

    pub fn plugin_diagnostics(&self) -> Vec<PluginDiagnostic> {
        self.runtime.plugin_diagnostics()
    }

    pub fn resource_diagnostics(&self) -> Vec<ResourceDiagnostic> {
        self.runtime.resource_diagnostics()
    }

    pub fn prompt_options(&self) -> Option<Arc<serde_json::value::RawValue>> {
        self.runtime.prompt_options()
    }

    pub fn resource_options(&self) -> Option<Arc<serde_json::value::RawValue>> {
        self.runtime.resource_options()
    }
}

/// Read-only journal queries. Returned documents and records are snapshots, not write handles.
///
/// ```compile_fail
/// fn append(generation: &pi_session::GenerationHandle, message: pi_core::Message) {
///     generation.history().append_message(message);
/// }
/// ```
/// ```compile_fail
/// fn raw_log(generation: &pi_session::GenerationHandle) -> &pi_session::SessionStore {
///     generation.store()
/// }
/// ```
/// ```compile_fail
/// fn raw_runtime(generation: &pi_session::GenerationHandle) -> &pi_agent::PiRuntime {
///     generation.runtime()
/// }
/// ```
#[derive(Clone)]
pub struct SessionHistory {
    pub(crate) log: SessionStore,
}

impl SessionHistory {
    pub fn main_branch_snapshot(&self) -> Result<Vec<crate::SessionMutation>, SessionError> {
        self.log.main_branch_snapshot().map_err(Into::into)
    }

    pub fn id(&self) -> &str {
        self.log.id()
    }

    pub fn location(&self) -> SessionLocation {
        self.log.location()
    }

    pub fn storage_key(&self) -> Option<&str> {
        self.log.storage_key()
    }

    pub fn session_file(&self) -> Option<&Path> {
        self.log.session_file()
    }

    pub fn materialized_file_path(&self) -> Option<std::path::PathBuf> {
        self.log.materialized_file_path()
    }

    pub fn header(&self) -> SessionHeader {
        self.log.header()
    }

    pub async fn summary(&self) -> Result<SessionSummary, SessionError> {
        self.log.summary().await.map_err(Into::into)
    }

    pub fn encode_jsonl(&self) -> Result<String, SessionError> {
        self.log.encode_jsonl().map_err(Into::into)
    }

    pub fn is_materialized(&self) -> bool {
        self.log.is_materialized()
    }

    pub fn is_persistent(&self) -> bool {
        self.log.is_persistent()
    }

    pub fn load(&self) -> Result<SessionDocument, SessionError> {
        self.log.load().map_err(Into::into)
    }

    pub fn shared_document(&self) -> Result<Arc<SessionDocument>, SessionError> {
        self.log.shared_document().map_err(Into::into)
    }

    pub fn prepare_fork(
        &self,
        target_header: crate::SessionHeader,
        options: &crate::ForkOptions,
    ) -> Result<crate::PreparedFork, SessionError> {
        self.log
            .prepare_fork(target_header, options)
            .map_err(Into::into)
    }

    pub fn leaf_id(&self) -> Option<String> {
        self.log.leaf_id()
    }

    pub fn get_entry(&self, id: &str) -> Option<SharedSessionRecord> {
        self.log.get_entry(id)
    }

    pub fn branch_entries(&self) -> Result<Vec<SharedSessionRecord>, SessionError> {
        self.log.branch_entries().map_err(Into::into)
    }

    pub fn find_entries(
        &self,
        query: &EntryQuery,
    ) -> Result<Vec<SharedSessionRecord>, SessionError> {
        self.log.find_entries(query).map_err(Into::into)
    }

    pub fn find_entries_on_branch(
        &self,
        query: &BranchQuery,
    ) -> Result<Vec<SharedSessionRecord>, SessionError> {
        self.log.find_entries_on_branch(query).map_err(Into::into)
    }

    pub fn find_open_operations(
        &self,
        lane: &str,
        limit: Option<usize>,
    ) -> Result<Vec<SharedLaneRecord>, SessionError> {
        self.log
            .find_open_operations(lane, limit)
            .map_err(Into::into)
    }

    /// Default context-bearing records, preserving journal identities and wire extensions.
    /// Runtime-specific transforms and message projectors do not participate in this view.
    pub(crate) fn context_entries(&self) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        let document = self.log.shared_document()?;
        let branch = document.branch()?.into_iter().cloned().collect::<Vec<_>>();
        Ok(build_context_entries(&branch, &Default::default()))
    }

    pub fn context(&self) -> Result<SessionContext, SessionError> {
        self.log.context().map_err(Into::into)
    }

    pub fn name(&self) -> Option<String> {
        self.log.name()
    }

    pub fn stats(&self) -> SessionStats {
        self.log.stats()
    }
}
