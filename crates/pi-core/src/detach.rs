use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};

use tokio_util::sync::CancellationToken;

/// Control handle requesting cooperative background detachment of active tools in the current
/// batch without aborting their underlying work or freezing the session queue.
#[derive(Debug, Clone)]
pub struct DetachHandle {
    token: CancellationToken,
    triggered: Arc<AtomicBool>,
    acknowledged: Arc<AtomicBool>,
}

/// Read-only signal observed by detach-capable tools to hand off long-running work to a
/// background runner and settle their `ToolResult` immediately.
#[derive(Debug, Clone)]
pub struct DetachSignal {
    token: CancellationToken,
    acknowledged: Arc<AtomicBool>,
}

impl Default for DetachSignal {
    fn default() -> Self {
        Self::none()
    }
}

impl DetachHandle {
    pub fn new() -> (Self, DetachSignal) {
        let token = CancellationToken::new();
        let acknowledged = Arc::new(AtomicBool::new(false));
        (
            Self {
                token: token.clone(),
                triggered: Arc::new(AtomicBool::new(false)),
                acknowledged: Arc::clone(&acknowledged),
            },
            DetachSignal {
                token,
                acknowledged,
            },
        )
    }

    /// Requests cooperative tool detachment.
    ///
    /// Returns `true` only on the first call; subsequent calls are idempotent and return `false`.
    pub fn detach(&self) -> bool {
        let first = !self.triggered.swap(true, Ordering::AcqRel);
        self.token.cancel();
        first
    }

    pub fn is_detached(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Reports whether at least one tool in this batch actually handed off work to background.
    pub fn was_acknowledged(&self) -> bool {
        self.acknowledged.load(Ordering::Acquire)
    }

    pub fn signal(&self) -> DetachSignal {
        DetachSignal {
            token: self.token.clone(),
            acknowledged: Arc::clone(&self.acknowledged),
        }
    }
}

impl DetachSignal {
    fn none_singleton() -> &'static Self {
        static NONE: OnceLock<DetachSignal> = OnceLock::new();
        NONE.get_or_init(|| Self {
            token: CancellationToken::new(),
            acknowledged: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Returns a zero-allocation singleton signal that can never be detached.
    pub fn none() -> Self {
        Self::none_singleton().clone()
    }

    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.acknowledged, &other.acknowledged)
    }

    pub fn is_detached(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Marks that a detach-capable tool actually handed off execution to a background runner,
    /// allowing the scheduler to skip unstarted later sibling calls in the same batch.
    pub fn acknowledge_detached(&self) {
        if !Arc::ptr_eq(&self.acknowledged, &Self::none_singleton().acknowledged) {
            self.acknowledged.store(true, Ordering::Release);
        }
    }

    /// Reports whether at least one tool in this batch acknowledged moving work to background.
    pub fn was_acknowledged(&self) -> bool {
        self.acknowledged.load(Ordering::Acquire)
    }

    pub async fn wait(&self) {
        self.token.cancelled().await;
    }

    pub fn child(&self) -> Self {
        Self {
            token: self.token.child_token(),
            acknowledged: Arc::clone(&self.acknowledged),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn detach_is_idempotent_and_wakes_children() {
        let (handle, signal) = DetachHandle::new();
        let child = signal.child();
        assert!(!signal.is_detached());
        assert!(!child.is_detached());
        let waiter = tokio::spawn({
            let child = child.clone();
            async move { child.wait().await }
        });
        assert!(handle.detach());
        assert!(!handle.detach());
        assert!(signal.is_detached());
        assert!(child.is_detached());
        assert!(!signal.was_acknowledged());
        assert!(!handle.was_acknowledged());
        child.acknowledge_detached();
        assert!(signal.was_acknowledged());
        assert!(handle.was_acknowledged());
        waiter.await.expect("child waiter wakes on detach");
        assert!(!DetachSignal::none().is_detached());
        assert!(!DetachSignal::none().was_acknowledged());
    }
}
