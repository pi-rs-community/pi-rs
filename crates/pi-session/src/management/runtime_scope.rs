use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use pi_agent::{LiveSchedulerTarget, LiveTargetError, LiveTargetResolver};
use pi_core::{AbortHandle, AbortSignal};
use pi_plugin::{
    ActivityId, ActivitySnapshot, ContextParts, DEFAULT_SCOPE_RELOAD_TIMEOUT, PluginContextError,
    PluginContextResult, ScopeContext, ScopeContextAccess,
};
use tokio::sync::watch;

use crate::runtime::{Generation, ScopeActivityMirror};

/// Opaque identity of one live conversation's runtime scope, not its saved journal.
///
/// Reload and automatic generation refresh preserve the scope. Initial creation,
/// new, resume (even of the same journal), and fork allocate a fresh scope; failed
/// replacement does not change the current scope. IDs are unique within this
/// process and are never serialized into session records or resource metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LiveRuntimeScopeId(u64);

impl LiveRuntimeScopeId {
    /// Allocate an independent live runtime scope. Managed sessions allocate this
    /// before preparing their first generation; custom factory callers may do so too.
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(
            NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .expect("live runtime scope identities exhausted"),
        )
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl Default for LiveRuntimeScopeId {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub(crate) enum ScopePhase {
    Pending,
    Live(Arc<Generation>),
    Reloading,
    Closed,
}

#[derive(Default)]
struct ScopeActivityStore {
    entries: RwLock<BTreeMap<ActivityId, ActivitySnapshot>>,
}

impl ScopeActivityMirror for ScopeActivityStore {
    fn publish(&self, activity: ActivitySnapshot) {
        self.entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(activity.id.clone(), activity);
    }

    fn clear(&self, id: &ActivityId) {
        self.entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
    }

    fn snapshot(&self) -> Vec<ActivitySnapshot> {
        self.entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

enum ScopeResolveError {
    Closed,
    Timeout,
}

/// First-class live runtime scope shared across `/reload` generations of one
/// conversation while terminating immediately on `Quit`, `New`, `Resume`, or `Fork`.
pub(crate) struct LiveRuntimeScope {
    id: LiveRuntimeScopeId,
    phase: watch::Sender<ScopePhase>,
    scope_abort: AbortHandle,
    scope_signal: AbortSignal,
    activities: Arc<ScopeActivityStore>,
    temp_artifacts: pi_core::TempArtifactScope,
}

impl Drop for LiveRuntimeScope {
    fn drop(&mut self) {
        let _ = self.temp_artifacts.cleanup();
    }
}

impl LiveRuntimeScope {
    pub(crate) fn new() -> Arc<Self> {
        let (phase, _) = watch::channel(ScopePhase::Pending);
        let (scope_abort, scope_signal) = AbortHandle::new();
        Arc::new(Self {
            id: LiveRuntimeScopeId::new(),
            phase,
            scope_abort,
            scope_signal,
            activities: Arc::default(),
            temp_artifacts: pi_core::TempArtifactScope::new(),
        })
    }

    pub(crate) fn id(&self) -> LiveRuntimeScopeId {
        self.id
    }

    pub(crate) fn scope_context(self: &Arc<Self>) -> ScopeContext {
        ScopeContext::new(Arc::clone(self) as Arc<dyn ScopeContextAccess>)
    }

    /// Binds this scope's capability, activity mirror, and live-target resolver
    /// onto a prepared generation before `session_start` activation runs.
    pub(crate) fn attach_to_generation(self: &Arc<Self>, generation: &Generation) {
        generation.attach_runtime_scope(
            self.scope_context(),
            Arc::clone(&self.activities) as Arc<dyn ScopeActivityMirror>,
            Arc::clone(self) as Arc<dyn LiveTargetResolver>,
        );
    }

    pub(crate) fn enter_reloading(&self) {
        self.phase.send_if_modified(|phase| {
            if matches!(phase, ScopePhase::Closed) {
                false
            } else {
                *phase = ScopePhase::Reloading;
                true
            }
        });
    }

    pub(crate) fn enter_live(&self, generation: Arc<Generation>) {
        self.phase.send_if_modified(|phase| {
            if matches!(phase, ScopePhase::Closed) {
                false
            } else {
                *phase = ScopePhase::Live(generation);
                true
            }
        });
    }

    pub(crate) fn close(&self) {
        self.phase.send_replace(ScopePhase::Closed);
        self.scope_abort.abort();
        self.activities
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        let _ = self.temp_artifacts.cleanup();
    }

    async fn wait_live_generation(
        &self,
        timeout: Duration,
    ) -> Result<Arc<Generation>, ScopeResolveError> {
        let mut rx = self.phase.subscribe();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let phase = rx.borrow_and_update().clone();
            match phase {
                ScopePhase::Live(generation) if !generation.is_closed() => return Ok(generation),
                ScopePhase::Closed => return Err(ScopeResolveError::Closed),
                ScopePhase::Pending | ScopePhase::Reloading | ScopePhase::Live(_) => {
                    match tokio::time::timeout_at(deadline, rx.changed()).await {
                        Ok(Ok(())) => continue,
                        Ok(Err(_)) => return Err(ScopeResolveError::Closed),
                        Err(_) => return Err(ScopeResolveError::Timeout),
                    }
                }
            }
        }
    }
}

#[async_trait]
impl ScopeContextAccess for LiveRuntimeScope {
    fn scope_id(&self) -> u64 {
        self.id.as_u64()
    }

    fn scope_signal(&self) -> AbortSignal {
        self.scope_signal.child()
    }

    async fn resolve_live(&self, timeout: Duration) -> PluginContextResult<ContextParts> {
        match self.wait_live_generation(timeout).await {
            Ok(generation) => Ok(generation.runtime().context_parts()),
            Err(ScopeResolveError::Closed) => Err(PluginContextError::Retired),
            Err(ScopeResolveError::Timeout) => Err(PluginContextError::Failed(format!(
                "timed out waiting for runtime scope reload after {}ms",
                timeout.as_millis()
            ))),
        }
    }

    fn temp_artifact_scope(&self) -> Option<pi_core::TempArtifactScope> {
        Some(self.temp_artifacts.clone())
    }
}

#[async_trait]
impl LiveTargetResolver for LiveRuntimeScope {
    async fn resolve_live(&self) -> Result<LiveSchedulerTarget, LiveTargetError> {
        match self
            .wait_live_generation(DEFAULT_SCOPE_RELOAD_TIMEOUT)
            .await
        {
            Ok(generation) => Ok(LiveSchedulerTarget {
                registries: generation.runtime().registries(),
                plugins: generation.runtime().plugin_driver(),
                context_parts: generation.runtime().context_parts(),
            }),
            Err(ScopeResolveError::Closed) => Err(LiveTargetError::Closed),
            Err(ScopeResolveError::Timeout) => Err(LiveTargetError::Unavailable(
                "timed out waiting for runtime scope reload".to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests;
