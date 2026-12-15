//! Publication latch connecting a preparing generation's plugin contexts to its
//! owning [`Session`] without storing management back-references on `Generation`.

use std::sync::{Arc, OnceLock};

use tokio::sync::watch;

use super::{Session, WeakSession};

/// Bridges a preparing generation's [`crate::PiPluginContext`] to its owning
/// [`Session`] handle before initial publication completes.
pub(crate) struct ManagedOwnerLatch {
    owner: OnceLock<WeakSession>,
    ready: watch::Sender<bool>,
}

impl ManagedOwnerLatch {
    /// Creates a pending latch that wakes waiters once [`Self::publish`] or
    /// [`Self::close`] is called (or on drop).
    pub(crate) fn new() -> Self {
        let (ready, _) = watch::channel(false);
        Self {
            owner: OnceLock::new(),
            ready,
        }
    }

    /// Creates an already-published latch for replacement generations whose
    /// owning [`Session`] is already registered.
    pub(crate) fn published(owner: WeakSession) -> Self {
        let latch = Self::new();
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
