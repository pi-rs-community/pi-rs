//! Zero-lock `GlobalAlloc` wrapper tracking allocation count, total allocated bytes,
//! and peak live bytes per measured benchmark or test closure.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

static ACTIVE: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE_BYTES: AtomicU64 = AtomicU64::new(0);
static PEAK_LIVE_BYTES: AtomicU64 = AtomicU64::new(0);

/// Aggregated heap allocation metrics captured during one [`measure_allocations`] window.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllocationStats {
    pub alloc_count: u64,
    pub allocated_bytes: u64,
    pub peak_live_bytes: u64,
}

/// Counting [`GlobalAlloc`] delegating directly to [`std::alloc::System`].
///
/// Install with `#[global_allocator] static ALLOC: CountingAlloc = CountingAlloc::new();`
/// in benchmark or allocation-budget test binaries.
pub struct CountingAlloc;

impl CountingAlloc {
    pub const fn new() -> Self {
        Self
    }
}

impl Default for CountingAlloc {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
fn record_alloc(size: u64) {
    if !ACTIVE.load(Ordering::Relaxed) {
        return;
    }
    ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
    ALLOCATED_BYTES.fetch_add(size, Ordering::Relaxed);
    let current = LIVE_BYTES.fetch_add(size, Ordering::Relaxed) + size;
    let mut peak = PEAK_LIVE_BYTES.load(Ordering::Relaxed);
    while current > peak {
        match PEAK_LIVE_BYTES.compare_exchange_weak(
            peak,
            current,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(observed) => peak = observed,
        }
    }
}

#[inline]
fn record_dealloc(size: u64) {
    if !ACTIVE.load(Ordering::Relaxed) {
        return;
    }
    let _ = LIVE_BYTES.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(cur.saturating_sub(size))
    });
}

// SAFETY: Every method delegates directly to `std::alloc::System` with identical layouts
// and pointers, updating only lock-free atomic counters.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size() as u64);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size() as u64);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record_dealloc(layout.size() as u64);
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let out = unsafe { System.realloc(ptr, layout, new_size) };
        if !out.is_null() && ACTIVE.load(Ordering::Relaxed) {
            let old = layout.size() as u64;
            let new = new_size as u64;
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOCATED_BYTES.fetch_add(new, Ordering::Relaxed);
            if new >= old {
                let delta = new - old;
                let current = LIVE_BYTES.fetch_add(delta, Ordering::Relaxed) + delta;
                let mut peak = PEAK_LIVE_BYTES.load(Ordering::Relaxed);
                while current > peak {
                    match PEAK_LIVE_BYTES.compare_exchange_weak(
                        peak,
                        current,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => break,
                        Err(observed) => peak = observed,
                    }
                }
            } else {
                let delta = old - new;
                let _ = LIVE_BYTES.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(delta))
                });
            }
        }
        out
    }
}

/// Resets counters, runs `f`, and returns `(result, AllocationStats)`.
///
/// Requires [`CountingAlloc`] to be installed as the binary's `#[global_allocator]`;
/// otherwise all returned counters will be zero.
pub fn measure_allocations<F, R>(f: F) -> (R, AllocationStats)
where
    F: FnOnce() -> R,
{
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    ALLOCATED_BYTES.store(0, Ordering::SeqCst);
    LIVE_BYTES.store(0, Ordering::SeqCst);
    PEAK_LIVE_BYTES.store(0, Ordering::SeqCst);
    ACTIVE.store(true, Ordering::SeqCst);

    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            ACTIVE.store(false, Ordering::SeqCst);
        }
    }
    let _guard = Guard;
    let result = f();
    ACTIVE.store(false, Ordering::SeqCst);

    let stats = AllocationStats {
        alloc_count: ALLOC_COUNT.load(Ordering::SeqCst),
        allocated_bytes: ALLOCATED_BYTES.load(Ordering::SeqCst),
        peak_live_bytes: PEAK_LIVE_BYTES.load(Ordering::SeqCst),
    };
    (result, stats)
}
