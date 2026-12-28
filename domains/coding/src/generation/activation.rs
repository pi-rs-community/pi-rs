//! Staged product activation transaction and native package reconciliation.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use pi::providers::catalog::{
    DynamicProviderCandidate, DynamicProviderOverlay, DynamicProviderPreparation,
};
use pi::session::{LiveRuntimeScopeId, SessionError, SessionGenerationActivation};
use pi_plugin_manager::install::{
    InstallScope, PluginManager, PluginManagerOptions, PreparedPluginReconcile,
};
use pi_plugin_mcp::{DynamicMcpCandidate, DynamicMcpPreparation};

/// Tracks each live session scope's last committed `defaultTools` base
/// selection so `/reload` can activate newly added base tools without mutating
/// state during failed generation preparations or leaking across closed sessions.
#[derive(Clone, Default)]
pub(super) struct BaseToolSelectionScopes {
    scopes: Arc<Mutex<HashMap<LiveRuntimeScopeId, BaseToolScopeState>>>,
}

#[derive(Default)]
struct BaseToolScopeState {
    committed: Option<Option<Vec<String>>>,
    committed_features: Option<Vec<String>>,
    leases: usize,
}

pub(super) struct ScopedBaseToolLease {
    scopes: BaseToolSelectionScopes,
    scope: LiveRuntimeScopeId,
}

impl Drop for ScopedBaseToolLease {
    fn drop(&mut self) {
        self.scopes.release(self.scope);
    }
}

pub(super) struct BaseToolSelectionCandidate {
    scopes: BaseToolSelectionScopes,
    scope: LiveRuntimeScopeId,
    previous: Option<Option<Vec<String>>>,
    next: Option<Vec<String>>,
    previous_features: Option<Vec<String>>,
    next_features: Vec<String>,
    _lease: ScopedBaseToolLease,
}

impl BaseToolSelectionCandidate {
    pub(super) fn added_on_reload(&self, reloading: bool) -> Vec<String> {
        if !reloading {
            return Vec::new();
        }
        let mut added = Vec::new();
        if let (Some(Some(previous)), Some(next)) = (&self.previous, &self.next) {
            let previous_set: HashSet<&str> = previous.iter().map(String::as_str).collect();
            for name in next {
                if !previous_set.contains(name.as_str()) {
                    added.push(name.clone());
                }
            }
        }
        if let Some(previous_features) = &self.previous_features {
            let previous_set: HashSet<&str> =
                previous_features.iter().map(String::as_str).collect();
            for name in &self.next_features {
                if !previous_set.contains(name.as_str()) && !added.contains(name) {
                    added.push(name.clone());
                }
            }
        }
        added
    }

    pub(super) fn removed_on_reload(&self, reloading: bool) -> Vec<String> {
        if !reloading {
            return Vec::new();
        }
        let Some(previous_features) = &self.previous_features else {
            return Vec::new();
        };
        let next_set: HashSet<&str> = self.next_features.iter().map(String::as_str).collect();
        previous_features
            .iter()
            .filter(|name| !next_set.contains(name.as_str()))
            .cloned()
            .collect()
    }

    pub(super) fn commit(self) {
        self.scopes
            .commit(self.scope, self.next.clone(), self.next_features.clone());
    }
}

impl BaseToolSelectionScopes {
    pub(super) fn lease(&self, scope: LiveRuntimeScopeId) -> ScopedBaseToolLease {
        let mut scopes = self
            .scopes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        scopes.entry(scope).or_default().leases += 1;
        ScopedBaseToolLease {
            scopes: self.clone(),
            scope,
        }
    }

    pub(super) fn candidate(
        &self,
        scope: LiveRuntimeScopeId,
        resolved_base_tools: Option<Vec<String>>,
        next_features: Vec<String>,
    ) -> BaseToolSelectionCandidate {
        let lease = self.lease(scope);
        let (previous, previous_features) = {
            let scopes = self
                .scopes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match scopes.get(&scope) {
                Some(state) => (state.committed.clone(), state.committed_features.clone()),
                None => (None, None),
            }
        };
        BaseToolSelectionCandidate {
            scopes: self.clone(),
            scope,
            previous,
            next: resolved_base_tools,
            previous_features,
            next_features,
            _lease: lease,
        }
    }

    fn commit(
        &self,
        scope: LiveRuntimeScopeId,
        next: Option<Vec<String>>,
        next_features: Vec<String>,
    ) {
        let mut scopes = self
            .scopes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = scopes.get_mut(&scope) {
            state.committed = Some(next);
            state.committed_features = Some(next_features);
        }
    }

    fn release(&self, scope: LiveRuntimeScopeId) {
        let release_provider_scope = {
            let mut scopes = self
                .scopes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(state) = scopes.get_mut(&scope) else {
                return;
            };
            state.leases = state.leases.saturating_sub(1);
            if state.leases == 0 {
                scopes.remove(&scope);
                true
            } else {
                false
            }
        };
        if release_provider_scope {
            pi_provider_catalog::release_runtime_scope(scope.as_u64());
        }
    }
}

/// Generation-external product state staged while a complete session
/// generation is prepared. The contained package reconciliations roll back on
/// drop; provider mutations remain pending only when this candidate commits.
pub(super) struct PreparedProductActivation {
    pub dynamic_providers: DynamicProviderOverlay,
    pub dynamic_provider_candidate: Option<DynamicProviderCandidate>,
    pub dynamic_provider_preparation: DynamicProviderPreparation,
    pub dynamic_mcp_candidate: Option<DynamicMcpCandidate>,
    pub dynamic_mcp_preparation: DynamicMcpPreparation,
    pub base_tool_candidate: BaseToolSelectionCandidate,
    pub package_reconciliations: Vec<PreparedPluginReconcile>,
}

impl SessionGenerationActivation for PreparedProductActivation {
    fn commit(self: Box<Self>) {
        let Self {
            dynamic_providers,
            dynamic_provider_candidate,
            mut dynamic_provider_preparation,
            dynamic_mcp_candidate,
            dynamic_mcp_preparation,
            base_tool_candidate,
            package_reconciliations,
        } = *self;
        for reconciliation in package_reconciliations {
            reconciliation.commit();
        }
        if let Some(candidate) = dynamic_provider_candidate {
            dynamic_providers.commit(candidate);
        }
        dynamic_provider_preparation.finish();
        if let Some(candidate) = dynamic_mcp_candidate {
            candidate.commit();
        }
        dynamic_mcp_preparation.finish();
        base_tool_candidate.commit();
    }

    fn rollback(self: Box<Self>, error: SessionError) -> SessionError {
        let Self {
            dynamic_providers,
            dynamic_provider_candidate,
            dynamic_provider_preparation: _dynamic_provider_preparation,
            dynamic_mcp_candidate,
            dynamic_mcp_preparation: _dynamic_mcp_preparation,
            base_tool_candidate: _base_tool_candidate,
            package_reconciliations,
        } = *self;
        if let Some(candidate) = &dynamic_provider_candidate {
            dynamic_providers.reject(candidate);
        }
        if let Some(candidate) = dynamic_mcp_candidate {
            candidate.reject();
        }
        let mut rollback_errors = Vec::new();
        for reconciliation in package_reconciliations.into_iter().rev() {
            if let Err(rollback_error) = reconciliation.rollback() {
                rollback_errors.push(rollback_error.to_string());
            }
        }
        if rollback_errors.is_empty() {
            error
        } else {
            SessionError::Runtime(format!(
                "{error}; native package rollback failed: {}",
                rollback_errors.join("; ")
            ))
        }
    }
}

pub(super) async fn prepare_native_packages(
    cwd: &Path,
    agent_dir: &Path,
    project_trusted: bool,
) -> Result<Vec<PreparedPluginReconcile>, SessionError> {
    let mut options = PluginManagerOptions::new(cwd, agent_dir);
    options.registry = std::env::var("PI_PLUGIN_REGISTRY")
        .ok()
        .filter(|registry| !registry.trim().is_empty());
    let manager =
        PluginManager::new(options).map_err(|error| SessionError::Runtime(error.to_string()))?;
    let mut prepared = vec![
        manager
            .prepare_reconcile(InstallScope::Global)
            .await
            .map_err(|error| SessionError::Runtime(error.to_string()))?,
    ];
    if project_trusted {
        prepared.push(
            manager
                .prepare_reconcile(InstallScope::Project)
                .await
                .map_err(|error| SessionError::Runtime(error.to_string()))?,
        );
    }
    Ok(prepared)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use pi_provider_core::{Provider, ProviderCallContext, ProviderRequest};
    use pi_wire_openai::{
        CodexCredentials, CodexTransport, CodexTransportOptions, OpenAiCodexProvider,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn dropping_final_scope_lease_releases_scoped_codex_websocket_state_while_reload_preserves_it()
     {
        let ws_attempts = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/backend-api", listener.local_addr().unwrap());
        let server_attempts = Arc::clone(&ws_attempts);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let attempts = Arc::clone(&server_attempts);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                    if req.contains("upgrade: websocket") {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        let _ = socket
                            .write_all(b"HTTP/1.1 426 Upgrade Rejected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    } else {
                        let sse = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\"}}\n\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sse}",
                            sse.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let scopes = BaseToolSelectionScopes::default();
        let scope = LiveRuntimeScopeId::new();
        let creds = CodexCredentials::from_access_token(
            "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9hY2NvdW50X2lkIjoiYWNjdF8xIn19.sig",
        );
        let make_provider = || {
            OpenAiCodexProvider::with_transport_options(
                creds.clone(),
                Arc::new(pi_provider_core::ReqwestTransport::new()),
                CodexTransportOptions {
                    transport: CodexTransport::Auto,
                    base_url: Some(base_url.clone()),
                    runtime_scope: Some(scope.as_u64()),
                    ..CodexTransportOptions::default()
                },
            )
        };
        let run_turn = |provider: OpenAiCodexProvider| async move {
            let req = ProviderRequest {
                model: pi_core::ModelId::new("gpt-5.6-sol"),
                model_spec: None,
                system_prompt: String::new(),
                messages: Vec::new(),
                tools: Vec::new(),
                thinking_level: pi_core::ThinkingLevel::Off,
                thinking_budgets: None,
                max_output_tokens: None,
                cache_retention: None,
                headers: std::collections::BTreeMap::new(),
                sampling_params: std::collections::BTreeMap::new(),
                session_id: Some("sess-scope-cleanup".into()),
                service_tier: None,
                thinking_display: None,
                metadata_user_id: None,
                deferred: false,
            };
            let (_h, sig) = pi_core::AbortHandle::new();
            let ctx = ProviderCallContext::without_plugins(
                pi_core::ProviderId::new("openai-codex"),
                pi_core::ModelId::new("gpt-5.6-sol"),
            );
            let mut stream = provider.stream(req, ctx, sig).await.unwrap();
            while let Some(item) = stream.next().await {
                item.unwrap();
            }
        };

        // Generation 1 acquires lease 1; WS upgrade fails once and records SSE fallback in scope pool.
        let lease1 = scopes.lease(scope);
        run_turn(make_provider()).await;
        assert_eq!(ws_attempts.load(Ordering::SeqCst), 1);

        // Reload overlaps lease 2 before dropping lease 1 -> pool survives (0 new WS attempts).
        let lease2 = scopes.lease(scope);
        drop(lease1);
        run_turn(make_provider()).await;
        assert_eq!(
            ws_attempts.load(Ordering::SeqCst),
            1,
            "overlapping reload lease must preserve scoped Codex WebSocket state"
        );

        // Closing the session drops final lease 2 -> scoped pool must be released!
        drop(lease2);
        run_turn(make_provider()).await;
        assert_eq!(
            ws_attempts.load(Ordering::SeqCst),
            2,
            "dropping final scope lease must release scoped Codex WebSocket pool"
        );

        server.abort();
    }
}
