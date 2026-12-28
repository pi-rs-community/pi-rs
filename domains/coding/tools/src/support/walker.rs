//! Shared bounded parallel-walker thread budget across concurrent `find` and `grep` invocations.

use std::sync::atomic::{AtomicUsize, Ordering};

/// Process-wide parallel directory walker thread ceiling shared across `find` and `grep`.
pub const SHARED_WALKER_THREADS: usize = 8;

static GLOBAL_WALKER_POOL: WalkerThreadPool = WalkerThreadPool::new(SHARED_WALKER_THREADS);

/// Atomic bounded thread budget shared across concurrent directory walkers.
pub struct WalkerThreadPool {
    available: AtomicUsize,
    capacity: usize,
}

impl WalkerThreadPool {
    pub const fn new(capacity: usize) -> Self {
        Self {
            available: AtomicUsize::new(capacity),
            capacity,
        }
    }

    pub fn available(&self) -> usize {
        self.available.load(Ordering::Acquire)
    }

    pub fn acquire(&self) -> WalkerThreadLease<'_> {
        let host_cap = std::thread::available_parallelism()
            .map_or(1, usize::from)
            .clamp(1, self.capacity.max(1));
        loop {
            let current = self.available.load(Ordering::Acquire);
            if current == 0 {
                return WalkerThreadLease {
                    pool: self,
                    borrowed: 0,
                    granted: 1,
                };
            }
            let target = if current == self.capacity {
                host_cap
            } else {
                current.div_ceil(2).min(host_cap).max(1)
            };
            let borrow = target.min(current);
            if self
                .available
                .compare_exchange_weak(
                    current,
                    current - borrow,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return WalkerThreadLease {
                    pool: self,
                    borrowed: borrow,
                    granted: borrow.max(1),
                };
            }
        }
    }
}

/// RAII lease returning borrowed parallel walker threads to its [`WalkerThreadPool`] on drop.
pub struct WalkerThreadLease<'a> {
    pool: &'a WalkerThreadPool,
    borrowed: usize,
    granted: usize,
}

impl WalkerThreadLease<'_> {
    pub fn threads(&self) -> usize {
        self.granted
    }
}

impl Drop for WalkerThreadLease<'_> {
    fn drop(&mut self) {
        if self.borrowed > 0 {
            self.pool
                .available
                .fetch_add(self.borrowed, Ordering::Release);
        }
    }
}

/// Acquires threads from the process-wide 8-thread walker pool, guaranteeing at least 1 thread
/// so concurrent walks never deadlock.
pub fn acquire_walker_threads() -> WalkerThreadLease<'static> {
    GLOBAL_WALKER_POOL.acquire()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_walker_leases_never_exceed_shared_eight_thread_pool_budget() {
        let pool = WalkerThreadPool::new(SHARED_WALKER_THREADS);
        let mut leases = Vec::new();
        let mut total_borrowed = 0usize;
        for _ in 0..6 {
            let lease = pool.acquire();
            assert!(lease.threads() >= 1 && lease.threads() <= SHARED_WALKER_THREADS);
            total_borrowed += lease.borrowed;
            leases.push(lease);
        }
        assert!(
            total_borrowed <= SHARED_WALKER_THREADS,
            "borrowed threads {total_borrowed} exceeded budget {SHARED_WALKER_THREADS}"
        );
        drop(leases);
        assert_eq!(pool.available(), SHARED_WALKER_THREADS);
    }
}
