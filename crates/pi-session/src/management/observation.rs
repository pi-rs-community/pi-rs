//! One subscription follows a managed handle across generations and broadcast lag.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::{broadcast, watch};

use super::replacement::SessionSlotState;
use crate::runtime::Generation;
use crate::{AgentSessionEvent, AgentSessionSnapshot, AgentSessionSubscription, GenerationHandle};

/// A cursor belongs to a managed handle. Revisions are comparable only within an epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionVersion {
    pub epoch: u64,
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionResetReason {
    /// New, resume, fork or reload published a different runtime generation.
    Replacement,
    /// The broadcast buffer overflowed. State is restored; missed transient events are not replayed.
    Lagged { missed_events: u64 },
}

#[derive(Debug, Clone)]
pub enum SessionUpdate {
    Event {
        version: SessionVersion,
        run_id: Option<Arc<str>>,
        event: AgentSessionEvent,
    },
    Reset {
        version: SessionVersion,
        reason: SessionResetReason,
        snapshot: Box<AgentSessionSnapshot>,
    },
}

/// An initial snapshot followed by events and explicit state resets.
///
/// The observer owns generation switching, revision filtering and lag recovery.
/// It does not reduce transcript or presentation state. `recv` is cancellation-safe
/// and drains final events before returning `None` after the managed handle closes.
pub struct SessionObservation {
    replacements: watch::Receiver<Arc<Generation>>,
    state: Arc<SessionSlotState>,
    current: Arc<Generation>,
    subscription: AgentSessionSubscription,
    version: SessionVersion,
    closed: bool,
}

impl SessionObservation {
    pub(super) fn new(
        mut replacements: watch::Receiver<Arc<Generation>>,
        state: Arc<SessionSlotState>,
    ) -> Self {
        let (current, epoch, closed) = {
            // The epoch and close flag are published under the watch write lock.
            let current = replacements.borrow_and_update();
            (
                Arc::clone(&current),
                state.epoch.load(Ordering::Acquire),
                state.closed.load(Ordering::Acquire),
            )
        };
        let subscription = current.subscribe();
        let version = SessionVersion {
            epoch,
            revision: subscription.snapshot.revision,
        };
        Self {
            replacements,
            state,
            current,
            subscription,
            version,
            closed,
        }
    }

    /// Read-only handle to the generation associated with the last returned update.
    pub fn current_generation(&self) -> GenerationHandle {
        GenerationHandle::new(Arc::clone(&self.current))
    }

    /// State captured when subscribing or at the most recent reset.
    ///
    /// Apply subsequent `Event` updates to this baseline.
    pub fn snapshot(&self) -> &AgentSessionSnapshot {
        &self.subscription.snapshot
    }

    pub fn version(&self) -> SessionVersion {
        self.version
    }

    /// Non-blocking drain of the next immediately buffered update (event or reset).
    /// Returns `None` when no update is immediately ready (call [`Self::recv`] to
    /// await further updates or observe channel termination).
    pub fn try_recv(&mut self) -> Option<SessionUpdate> {
        loop {
            if let Some(reset) = self.synchronize() {
                return Some(reset);
            }
            match self.subscription.events.try_recv() {
                Ok(event) => {
                    if let Some(reset) = self.synchronize() {
                        return Some(reset);
                    }
                    if event.revision > self.version.revision {
                        self.version.revision = event.revision;
                        return Some(SessionUpdate::Event {
                            version: self.version,
                            run_id: event.run_id,
                            event: event.event,
                        });
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(missed_events)) => {
                    if let Some(reset) = self.synchronize() {
                        return Some(reset);
                    }
                    return Some(self.reset(SessionResetReason::Lagged { missed_events }));
                }
                Err(
                    broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed,
                ) => return None,
            }
        }
    }

    pub async fn recv(&mut self) -> Option<SessionUpdate> {
        loop {
            if let Some(reset) = self.synchronize() {
                return Some(reset);
            }
            let event = if self.closed {
                match self.subscription.events.try_recv() {
                    Ok(event) => Ok(event),
                    Err(broadcast::error::TryRecvError::Lagged(count)) => {
                        Err(broadcast::error::RecvError::Lagged(count))
                    }
                    Err(
                        broadcast::error::TryRecvError::Empty
                        | broadcast::error::TryRecvError::Closed,
                    ) => return None,
                }
            } else {
                tokio::select! {
                    biased;
                    changed = self.replacements.changed() => {
                        if changed.is_err() {
                            self.closed = true;
                        }
                        continue;
                    }
                    event = self.subscription.events.recv() => event,
                }
            };
            // A replacement may have raced with receipt of an old-generation event.
            if let Some(reset) = self.synchronize() {
                return Some(reset);
            }
            match event {
                Ok(event) if event.revision > self.version.revision => {
                    self.version.revision = event.revision;
                    return Some(SessionUpdate::Event {
                        version: self.version,
                        run_id: event.run_id,
                        event: event.event,
                    });
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(missed_events)) => {
                    return Some(self.reset(SessionResetReason::Lagged { missed_events }));
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }

    fn synchronize(&mut self) -> Option<SessionUpdate> {
        let (current, epoch, closed) = {
            let current = self.replacements.borrow_and_update();
            (
                Arc::clone(&current),
                self.state.epoch.load(Ordering::Acquire),
                self.state.closed.load(Ordering::Acquire),
            )
        };
        self.closed |= closed || self.replacements.has_changed().is_err();
        if epoch == self.version.epoch {
            return None;
        }
        self.current = current;
        self.version.epoch = epoch;
        Some(self.reset(SessionResetReason::Replacement))
    }

    fn reset(&mut self, reason: SessionResetReason) -> SessionUpdate {
        self.subscription = self.current.subscribe();
        self.version.revision = self.subscription.snapshot.revision;
        SessionUpdate::Reset {
            version: self.version,
            reason,
            snapshot: Box::new(self.subscription.snapshot.clone()),
        }
    }
}
