//! Publication latch connecting a preparing generation's plugin contexts to its
//! owning [`Session`] without storing management back-references on `Generation`.

use std::sync::{Arc, Mutex, OnceLock};

use pi_core::{AbortHandle, AbortSignal};

use tokio::sync::watch;

use super::{Session, WeakSession};

/// A slot-level Stop signal can be captured during startup, before the owner is published.
/// Rotating it invalidates only work bound to the previous Stop boundary.
pub(crate) struct SessionStop(Mutex<AbortHandle>);

impl Default for SessionStop {
    fn default() -> Self {
        Self(Mutex::new(AbortHandle::new().0))
    }
}

impl SessionStop {
    pub(crate) fn signal(&self) -> AbortSignal {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .signal()
    }

    pub(super) fn rotate(&self, abort_local: impl FnOnce()) {
        let mut handle = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        handle.abort();
        abort_local();
        *handle = AbortHandle::new().0;
    }
}

pub(super) async fn wait_for_stop(stops: &[AbortSignal]) {
    let mut waiters: Vec<_> = stops.iter().map(|stop| Box::pin(stop.wait())).collect();
    std::future::poll_fn(|cx| {
        if waiters
            .iter_mut()
            .any(|wait| wait.as_mut().poll(cx).is_ready())
        {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
}

/// Bridges a preparing generation's [`crate::PiPluginContext`] to its owning
/// [`Session`] handle before initial publication completes.
pub(crate) struct ManagedOwnerLatch {
    owner: OnceLock<WeakSession>,
    ready: watch::Sender<bool>,
    pub(crate) stop: Arc<SessionStop>,
}

impl ManagedOwnerLatch {
    /// Creates a pending latch that wakes waiters once [`Self::publish`] or
    /// [`Self::close`] is called (or on drop).
    pub(crate) fn new() -> Self {
        let (ready, _) = watch::channel(false);
        Self {
            owner: OnceLock::new(),
            ready,
            stop: Arc::default(),
        }
    }

    /// Creates an already-published latch for replacement generations whose
    /// owning [`Session`] is already registered.
    pub(crate) fn published(owner: WeakSession, stop: Arc<SessionStop>) -> Self {
        let mut latch = Self::new();
        latch.stop = stop;
        latch.publish(owner);
        latch
    }

    pub(crate) fn publish(&self, owner: WeakSession) {
        let _ = self.owner.set(owner);
        self.ready.send_replace(true);
    }

    pub(crate) fn close(&self) {
        self.ready.send_replace(true);
    }

    pub(crate) fn owner(&self) -> Option<Session> {
        self.owner.get().and_then(WeakSession::upgrade)
    }

    pub(crate) fn weak_owner(&self) -> Option<WeakSession> {
        self.owner.get().cloned()
    }

    pub(crate) fn subscribe_ready(&self) -> watch::Receiver<bool> {
        self.ready.subscribe()
    }
}

impl Drop for ManagedOwnerLatch {
    fn drop(&mut self) {
        self.ready.send_replace(true);
    }
}

/// Single-owner publication token for a pending [`ManagedOwnerLatch`].
///
/// Bound [`crate::PiPluginContext`] instances retain `Arc<ManagedOwnerLatch>`.
/// Dropping this guard without calling [`Self::publish`] explicitly closes the
/// latch so waiting tasks wake immediately if preparation fails or is cancelled.
pub(crate) struct OwnerLatchGuard {
    latch: Arc<ManagedOwnerLatch>,
    published: bool,
}

impl OwnerLatchGuard {
    pub(crate) fn new() -> (Arc<ManagedOwnerLatch>, Self) {
        let latch = Arc::new(ManagedOwnerLatch::new());
        let guard = Self {
            latch: Arc::clone(&latch),
            published: false,
        };
        (latch, guard)
    }

    pub(crate) fn publish(mut self, owner: WeakSession) {
        self.latch.publish(owner);
        self.published = true;
    }
}

impl Drop for OwnerLatchGuard {
    fn drop(&mut self) {
        if !self.published {
            self.latch.close();
        }
    }
}
