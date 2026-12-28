//! Cross-generation session observation over [`crate::EventRingBuffer`].

use std::sync::Arc;

use crate::ring_buffer::{SessionEventCursor, SessionStreamPayload, SessionStreamUpdate};
use crate::runtime::Generation;
use crate::{AgentSessionEvent, AgentSessionSnapshot, GenerationHandle};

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
    /// The UI ring cursor fell more than [`crate::EVENT_RING_CAPACITY`] events behind.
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

/// An initial snapshot followed by events and explicit state resets, backed by
/// [`crate::EventRingBuffer`].
pub struct SessionObservation {
    cursor: SessionEventCursor,
    fallback_generation: GenerationHandle,
    version: SessionVersion,
}

impl SessionObservation {
    pub(super) fn from_cursor(
        cursor: SessionEventCursor,
        initial_generation: Arc<Generation>,
    ) -> Self {
        let version = SessionVersion {
            epoch: cursor.epoch(),
            revision: cursor.snapshot().revision,
        };
        Self {
            cursor,
            fallback_generation: GenerationHandle::new(initial_generation),
            version,
        }
    }

    /// Read-only handle to the generation associated with the last returned update.
    pub fn current_generation(&self) -> GenerationHandle {
        self.cursor
            .current_generation()
            .unwrap_or_else(|| self.fallback_generation.clone())
    }

    /// State captured when subscribing or at the most recent reset.
    pub fn snapshot(&self) -> &AgentSessionSnapshot {
        self.cursor.snapshot()
    }

    pub fn version(&self) -> SessionVersion {
        self.version
    }

    pub fn try_recv(&mut self) -> Option<SessionUpdate> {
        let update = self.cursor.try_recv()?;
        Some(self.project_update(update))
    }

    pub async fn recv(&mut self) -> Option<SessionUpdate> {
        let update = self.cursor.recv().await?;
        Some(self.project_update(update))
    }

    fn project_update(&mut self, update: SessionStreamUpdate) -> SessionUpdate {
        match update {
            SessionStreamUpdate::Event(ev) => {
                if let Some(g) = ev.generation.as_ref().and_then(|w| w.upgrade()) {
                    self.fallback_generation = g;
                }
                match &ev.payload {
                    SessionStreamPayload::Event(event) => {
                        self.version = SessionVersion {
                            epoch: ev.epoch,
                            revision: ev.revision,
                        };
                        SessionUpdate::Event {
                            version: self.version,
                            run_id: ev.run_id.clone(),
                            event: event.clone(),
                        }
                    }
                    SessionStreamPayload::GenerationChanged { snapshot } => {
                        self.version = SessionVersion {
                            epoch: ev.epoch,
                            revision: snapshot.revision,
                        };
                        SessionUpdate::Reset {
                            version: self.version,
                            reason: SessionResetReason::Replacement,
                            snapshot: Box::new((**snapshot).clone()),
                        }
                    }
                }
            }
            SessionStreamUpdate::Reset {
                epoch,
                revision,
                reason,
                snapshot,
                generation,
                ..
            } => {
                if let Some(g) = generation.and_then(|w| w.upgrade()) {
                    self.fallback_generation = g;
                }
                self.version = SessionVersion { epoch, revision };
                SessionUpdate::Reset {
                    version: self.version,
                    reason,
                    snapshot: Box::new((*snapshot).clone()),
                }
            }
        }
    }
}
