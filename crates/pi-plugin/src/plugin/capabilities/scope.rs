//! Reload-surviving capability handle for session-scoped background tasks.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use pi_core::AbortSignal;

use super::{ContextParts, PluginContextResult};

/// Default reload barrier wait timeout when resolving the live generation of a scope.
pub const DEFAULT_SCOPE_RELOAD_TIMEOUT: Duration = Duration::from_secs(10);

/// Host-backed access for a reload-surviving live conversation scope.
///
/// Ordinary generation-bound [`crate::SessionContext`] / [`crate::ModelsContext`] handles retire
/// permanently on `/reload`. Background task runners explicitly upgrade to a [`ScopeContext`] so
/// their calls wait transparently across the millisecond-long `/reload` swap window and immediately
/// abort on `Quit` / `New` / `Resume` / `Fork`.
#[async_trait]
pub trait ScopeContextAccess: Send + Sync {
    /// Stable identifier of the owning live runtime scope (`LiveRuntimeScopeId` raw u64).
    fn scope_id(&self) -> u64;

    /// Signal that survives `/reload` and aborts immediately on `Quit` / `New` / `Resume` / `Fork`.
    fn scope_signal(&self) -> AbortSignal;

    /// Resolves the live generation's [`ContextParts`], waiting across a `/reload` swap window up
    /// to `timeout` and failing with [`crate::PluginContextError::Retired`] once the scope closes.
    async fn resolve_live(&self, timeout: Duration) -> PluginContextResult<ContextParts>;

    /// Returns the scope-owned temporary spill-file registry when available.
    fn temp_artifact_scope(&self) -> Option<pi_core::TempArtifactScope> {
        None
    }
}

/// Reload-surviving capability handle for session-scoped background task runners.
#[derive(Clone)]
pub struct ScopeContext {
    access: Arc<dyn ScopeContextAccess>,
}

impl ScopeContext {
    pub fn new(access: Arc<dyn ScopeContextAccess>) -> Self {
        Self { access }
    }

    pub fn scope_id(&self) -> u64 {
        self.access.scope_id()
    }

    pub fn scope_signal(&self) -> AbortSignal {
        self.access.scope_signal()
    }

    pub async fn resolve_live(&self) -> PluginContextResult<ContextParts> {
        self.resolve_live_with_timeout(DEFAULT_SCOPE_RELOAD_TIMEOUT)
            .await
    }

    pub async fn resolve_live_with_timeout(
        &self,
        timeout: Duration,
    ) -> PluginContextResult<ContextParts> {
        self.access.resolve_live(timeout).await
    }

    pub fn temp_artifact_scope(&self) -> Option<pi_core::TempArtifactScope> {
        self.access.temp_artifact_scope()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AbortHandle, PluginContextEpoch, PluginContextError, UnavailablePluginContext};

    struct StubScopeAccess {
        id: u64,
        signal: AbortSignal,
        parts: Option<ContextParts>,
    }

    #[async_trait]
    impl ScopeContextAccess for StubScopeAccess {
        fn scope_id(&self) -> u64 {
            self.id
        }

        fn scope_signal(&self) -> AbortSignal {
            self.signal.clone()
        }

        async fn resolve_live(&self, _timeout: Duration) -> PluginContextResult<ContextParts> {
            self.parts.clone().ok_or(PluginContextError::Retired)
        }
    }

    #[tokio::test]
    async fn scope_context_exposes_id_signal_and_live_resolution() {
        let (abort, signal) = AbortHandle::new();
        let epoch = PluginContextEpoch::new(Arc::new(UnavailablePluginContext));
        let scope = ScopeContext::new(Arc::new(StubScopeAccess {
            id: 42,
            signal,
            parts: Some(epoch.context()),
        }));
        assert_eq!(scope.scope_id(), 42);
        assert!(!scope.scope_signal().is_aborted());
        assert!(scope.resolve_live().await.is_ok());

        abort.abort();
        assert!(scope.scope_signal().is_aborted());

        let closed = ScopeContext::new(Arc::new(StubScopeAccess {
            id: 43,
            signal: AbortHandle::new().1,
            parts: None,
        }));
        assert!(matches!(
            closed.resolve_live().await,
            Err(PluginContextError::Retired)
        ));
    }
}
