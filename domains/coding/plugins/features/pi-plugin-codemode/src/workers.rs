//! Process-wide worker admission. A reservation stays live until the native VM
//! actually exits; cancellation of the async caller cannot free a still-running VM.
//!
//! Foreground and background scripts use separate worker pools so detached
//! background scripts cannot starve interactive foreground `codemode` calls.
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};

use tokio::sync::oneshot;

pub(crate) static WORKERS: LazyLock<Arc<Workers>> =
    LazyLock::new(|| Arc::new(Workers::new(max_workers)));

pub(crate) static BACKGROUND_WORKERS: LazyLock<Arc<Workers>> =
    LazyLock::new(|| Arc::new(Workers::new(max_background_workers)));

fn parse_env_positive_usize(var: &str, default: usize) -> usize {
    std::env::var(var)
        .ok()
        .and_then(|value| {
            let value = value.trim();
            let number = if let Some(hex) = value
                .strip_prefix("0x")
                .or_else(|| value.strip_prefix("0X"))
            {
                u64::from_str_radix(hex, 16).ok().map(|v| v as f64)
            } else if let Some(binary) = value
                .strip_prefix("0b")
                .or_else(|| value.strip_prefix("0B"))
            {
                u64::from_str_radix(binary, 2).ok().map(|v| v as f64)
            } else if let Some(octal) = value
                .strip_prefix("0o")
                .or_else(|| value.strip_prefix("0O"))
            {
                u64::from_str_radix(octal, 8).ok().map(|v| v as f64)
            } else {
                value.parse::<f64>().ok()
            }?;
            (number.is_finite() && number > 0.0 && number.fract() == 0.0).then_some(number as usize)
        })
        .unwrap_or(default)
}

pub(crate) fn max_workers() -> usize {
    parse_env_positive_usize("PI_CODEMODE_MAX_WORKERS", 2)
}

pub(crate) fn max_background_workers() -> usize {
    parse_env_positive_usize("PI_CODEMODE_MAX_BACKGROUND_WORKERS", 4)
}

#[derive(Default)]
struct State {
    next: u64,
    active: HashSet<u64>,
    waiting: VecDeque<(u64, oneshot::Sender<()>)>,
}

pub(crate) struct Workers {
    state: Mutex<State>,
    limit: Box<dyn Fn() -> usize + Send + Sync>,
}

pub(crate) struct Reservation {
    workers: Arc<Workers>,
    id: u64,
}

/// Shared holder for the worker reservation owned by a running QuickJS OS thread.
///
/// Swapping a foreground [`Reservation`] for a background [`Reservation`] on detach
/// immediately frees the foreground slot while keeping the background slot pinned
/// until the OS thread exits.
#[derive(Clone)]
pub(crate) struct PermitSlot(Arc<Mutex<Option<Reservation>>>);

impl PermitSlot {
    pub(crate) fn new(reservation: Reservation) -> Self {
        Self(Arc::new(Mutex::new(Some(reservation))))
    }

    pub(crate) fn replace(&self, next: Reservation) {
        let previous = {
            let mut guard = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.replace(next)
        };
        drop(previous);
    }

    pub(crate) fn release(&self) {
        let previous = {
            let mut guard = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take()
        };
        drop(previous);
    }
}

impl Workers {
    pub(crate) fn new(limit: impl Fn() -> usize + Send + Sync + 'static) -> Self {
        Self {
            state: Mutex::new(State::default()),
            limit: Box::new(limit),
        }
    }

    pub(crate) fn limit(&self) -> usize {
        (self.limit)()
    }

    pub(crate) fn try_reserve(self: &Arc<Self>) -> Option<Reservation> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.active.len() >= (self.limit)() {
            return None;
        }
        state.next += 1;
        let id = state.next;
        state.active.insert(id);
        Some(Reservation {
            workers: self.clone(),
            id,
        })
    }

    pub async fn reserve(self: &Arc<Self>) -> Reservation {
        let (send, receive) = oneshot::channel();
        let reservation = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.next += 1;
            let id = state.next;
            let reservation = Reservation {
                workers: self.clone(),
                id,
            };
            state.waiting.push_back((id, send));
            self.admit(&mut state);
            reservation
        };
        // Holding the reservation while waiting also makes queue cancellation
        // safe if it races the grant notification.
        let _ = receive.await;
        reservation
    }

    fn admit(&self, state: &mut State) {
        while state.active.len() < (self.limit)() {
            let Some((id, sender)) = state.waiting.pop_front() else {
                break;
            };
            state.active.insert(id);
            let _ = sender.send(());
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = self
            .workers
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.waiting.retain(|(id, _)| *id != self.id);
        state.active.remove(&self.id);
        self.workers.admit(&mut state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn dynamic_limit_fifo_and_cancelled_waiters_do_not_leak() {
        let limit = Arc::new(AtomicUsize::new(1));
        let read = limit.clone();
        let workers = Arc::new(Workers::new(move || read.load(Ordering::SeqCst)));
        let first = workers.reserve().await;
        let mut second = Box::pin(workers.reserve());
        assert!(second.as_mut().now_or_never().is_none());
        let mut cancelled = Box::pin(workers.reserve());
        assert!(cancelled.as_mut().now_or_never().is_none());
        drop(cancelled);
        limit.store(2, Ordering::SeqCst);
        let mut third = Box::pin(workers.reserve());
        assert!(third.as_mut().now_or_never().is_none());
        let second = second.await;
        drop(first);
        let third = third.await;
        drop((second, third));
        let state = workers.state.lock().unwrap();
        assert!(state.active.is_empty());
        assert!(state.waiting.is_empty());
    }

    #[tokio::test]
    async fn permit_slot_swap_to_background_immediately_frees_foreground_pool() {
        let fg = Arc::new(Workers::new(|| 2));
        let bg = Arc::new(Workers::new(|| 2));

        let slot1 = PermitSlot::new(fg.reserve().await);
        let slot2 = PermitSlot::new(fg.reserve().await);
        // Foreground pool is saturated.
        assert!(fg.try_reserve().is_none());

        // Detach both scripts into the background pool.
        slot1.replace(bg.try_reserve().expect("bg slot 1"));
        slot2.replace(bg.try_reserve().expect("bg slot 2"));
        assert!(bg.try_reserve().is_none());

        // Foreground pool is immediately free for a 3rd script.
        let fg3 = fg
            .try_reserve()
            .expect("foreground pool must be freed on swap");
        drop(fg3);
        slot1.release();
        slot2.release();
        assert!(fg.state.lock().unwrap().active.is_empty());
        assert!(bg.state.lock().unwrap().active.is_empty());
    }
}
