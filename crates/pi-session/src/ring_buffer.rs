//! Cross-generation bounded `EventRingBuffer` unifying lossless backpressured protocol
//! streams (`pi-rpc`, `pi-acp`, `--mode json`, `--mode print`, SDK) and lossy UI snapshot
//! cursors (TUI) without dual `broadcast` + `EventObservers` buses.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pi_core::AbortSignal;
use tokio::sync::Notify;

use crate::{
    AgentSessionEvent, AgentSessionSnapshot, GenerationHandle, SessionResetReason,
    WeakGenerationHandle,
};

/// Fixed slot capacity of [`EventRingBuffer`].
pub const EVENT_RING_CAPACITY: usize = 4_096;

/// Delivery semantics chosen per subscriber cursor on [`EventRingBuffer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorDeliveryMode {
    /// Never blocks producers. If lapped by more than [`EVENT_RING_CAPACITY`] events,
    /// fast-forwards to head and yields [`SessionStreamUpdate::Reset`] with the latest
    /// `Arc<AgentSessionSnapshot>`.
    LossyUiReset,
    /// Never drops or lags events across bursts or generation reloads. Async producers
    /// apply batch backpressure once unconsumed events reach `high_watermark`.
    LosslessBackpressured { high_watermark: usize },
}

/// Payload carried by one [`SessionStreamEvent`] slot inside [`EventRingBuffer`].
#[derive(Debug, Clone)]
pub enum SessionStreamPayload {
    Event(AgentSessionEvent),
    GenerationChanged { snapshot: Arc<AgentSessionSnapshot> },
}

/// Immutable reference-counted event entry stored in [`EventRingBuffer`].
#[derive(Debug, Clone)]
pub struct SessionStreamEvent {
    pub epoch: u64,
    pub seq: u64,
    pub revision: u64,
    pub run_id: Option<Arc<str>>,
    pub generation: Option<WeakGenerationHandle>,
    pub payload: SessionStreamPayload,
}

/// Item yielded by [`SessionEventCursor::recv`] and [`SessionEventCursor::try_recv`].
#[derive(Debug, Clone)]
pub enum SessionStreamUpdate {
    Event(Arc<SessionStreamEvent>),
    Reset {
        epoch: u64,
        seq: u64,
        revision: u64,
        reason: SessionResetReason,
        snapshot: Arc<AgentSessionSnapshot>,
        generation: Option<WeakGenerationHandle>,
    },
}

struct LosslessRegistration {
    seq: Arc<AtomicU64>,
    high_watermark: usize,
}

struct RingInner {
    slots: Box<[Option<Arc<SessionStreamEvent>>]>,
    head_seq: u64,
    epoch: u64,
    epoch_start_seq: u64,
    epoch_initial_snapshot: Arc<AgentSessionSnapshot>,
    closed: bool,
    latest_snapshot: Arc<AgentSessionSnapshot>,
    latest_generation: Option<WeakGenerationHandle>,
    next_cursor_id: u64,
    lossless_cursors: HashMap<u64, LosslessRegistration>,
    cursor_failure: Option<String>,
    retain_startup_overflow: bool,
    /// Retains events evicted from the 4,096-slot circular array ONLY when a synchronous
    /// non-async caller publishes while an active `LosslessBackpressured` cursor is lagging
    /// (or during pre-publication `session_start`), guaranteeing zero event loss.
    lossless_overflow: VecDeque<Arc<SessionStreamEvent>>,
}

impl RingInner {
    fn min_lossless_seq(&self) -> Option<u64> {
        self.lossless_cursors
            .values()
            .map(|reg| reg.seq.load(Ordering::Acquire))
            .min()
    }

    fn is_backpressured(&self) -> bool {
        if self.closed {
            return false;
        }
        self.lossless_cursors.values().any(|reg| {
            let consumed = reg.seq.load(Ordering::Acquire);
            let limit = reg.high_watermark.clamp(1, EVENT_RING_CAPACITY) as u64;
            self.head_seq.saturating_sub(consumed) >= limit
        })
    }

    fn prune_overflow(&mut self) {
        if self.retain_startup_overflow || self.lossless_overflow.is_empty() {
            return;
        }
        let Some(min_seq) = self.min_lossless_seq() else {
            self.lossless_overflow.clear();
            return;
        };
        let min_needed = min_seq.saturating_add(1);
        while self
            .lossless_overflow
            .front()
            .is_some_and(|ev| ev.seq < min_needed)
        {
            self.lossless_overflow.pop_front();
        }
    }

    fn push_event(&mut self, mut event: SessionStreamEvent) -> Arc<SessionStreamEvent> {
        self.head_seq = self.head_seq.saturating_add(1);
        event.seq = self.head_seq;
        event.epoch = self.epoch;
        let idx = ((event.seq - 1) as usize) & (EVENT_RING_CAPACITY - 1);
        if let Some(evicted) = self.slots[idx].take()
            && (self.retain_startup_overflow
                || self
                    .min_lossless_seq()
                    .is_some_and(|min_seq| evicted.seq > min_seq))
        {
            self.lossless_overflow.push_back(evicted);
        }
        let arc = Arc::new(event);
        self.slots[idx] = Some(Arc::clone(&arc));
        arc
    }
}

/// Cross-generation `4,096`-slot ring buffer of `Arc<SessionStreamEvent>`.
pub struct EventRingBuffer {
    inner: parking_lot::Mutex<RingInner>,
    data_notify: Notify,
    space_notify: Notify,
}

impl fmt::Debug for EventRingBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.inner.lock();
        f.debug_struct("EventRingBuffer")
            .field("epoch", &guard.epoch)
            .field("head_seq", &guard.head_seq)
            .field("closed", &guard.closed)
            .field("lossless_cursors", &guard.lossless_cursors.len())
            .finish()
    }
}

impl EventRingBuffer {
    pub fn new(initial_snapshot: Arc<AgentSessionSnapshot>) -> Arc<Self> {
        Arc::new(Self {
            inner: parking_lot::Mutex::new(RingInner {
                slots: vec![None; EVENT_RING_CAPACITY].into_boxed_slice(),
                head_seq: 0,
                epoch: 0,
                epoch_start_seq: 0,
                epoch_initial_snapshot: Arc::clone(&initial_snapshot),
                closed: false,
                latest_snapshot: initial_snapshot,
                latest_generation: None,
                next_cursor_id: 1,
                lossless_cursors: HashMap::new(),
                cursor_failure: None,
                retain_startup_overflow: true,
                lossless_overflow: VecDeque::new(),
            }),
            data_notify: Notify::new(),
            space_notify: Notify::new(),
        })
    }

    pub(crate) fn clear_startup_overflow_retention(&self) {
        let mut guard = self.inner.lock();
        guard.retain_startup_overflow = false;
        guard.prune_overflow();
    }

    pub(crate) fn set_generation(&self, generation: WeakGenerationHandle) {
        self.inner.lock().latest_generation = Some(generation);
    }

    pub(crate) fn update_latest_snapshot(&self, snapshot: Arc<AgentSessionSnapshot>) {
        self.inner.lock().latest_snapshot = snapshot;
    }

    pub fn head_seq(&self) -> u64 {
        self.inner.lock().head_seq
    }

    pub fn epoch(&self) -> u64 {
        self.inner.lock().epoch
    }

    pub fn is_closed(&self) -> bool {
        self.inner.lock().closed
    }

    pub fn latest_generation(&self) -> Option<crate::GenerationHandle> {
        self.inner
            .lock()
            .latest_generation
            .as_ref()
            .and_then(WeakGenerationHandle::upgrade)
    }

    pub(crate) fn close(&self) {
        {
            let mut guard = self.inner.lock();
            guard.closed = true;
        }
        self.data_notify.notify_waiters();
        self.space_notify.notify_waiters();
    }

    /// Waits until `head_seq() > last_seen_seq` or the ring closes, registering the
    /// `Notify` waiter *before* checking the sequence predicate so no wakeup is ever lost.
    pub async fn wait_for_data_after(&self, last_seen_seq: u64) {
        loop {
            let notified = self.data_notify.notified();
            {
                let guard = self.inner.lock();
                if guard.closed || guard.head_seq > last_seen_seq {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Waits when any `LosslessBackpressured` cursor has hit its `high_watermark`.
    /// Returns `Err` if a lossless protocol sink permanently failed (e.g. broken pipe).
    pub async fn wait_for_capacity(&self, signal: &AbortSignal) -> Result<(), String> {
        loop {
            if signal.is_aborted() {
                return Ok(());
            }
            let notified = self.space_notify.notified();
            {
                let guard = self.inner.lock();
                if let Some(ref failure) = guard.cursor_failure {
                    return Err(failure.clone());
                }
                if !guard.is_backpressured() {
                    return Ok(());
                }
            }
            tokio::select! {
                biased;
                () = signal.wait() => return Ok(()),
                () = notified => {}
            }
        }
    }

    pub(crate) fn publish_event(
        &self,
        snapshot: Arc<AgentSessionSnapshot>,
        revision: u64,
        run_id: Option<Arc<str>>,
        generation: Option<WeakGenerationHandle>,
        event: AgentSessionEvent,
    ) -> Arc<SessionStreamEvent> {
        let published = {
            let mut guard = self.inner.lock();
            guard.latest_snapshot = snapshot;
            if let Some(ref g) = generation {
                guard.latest_generation = Some(g.clone());
            }
            let epoch = guard.epoch;
            guard.push_event(SessionStreamEvent {
                epoch,
                seq: 0,
                revision,
                run_id,
                generation,
                payload: SessionStreamPayload::Event(event),
            })
        };
        self.data_notify.notify_waiters();
        published
    }

    /// Atomically advances the ring to `new_epoch`, emits `GenerationChanged` in-band,
    /// and replays any pre-publication startup events recorded by the new generation.
    pub(crate) fn adopt_generation_transition(
        &self,
        new_epoch: u64,
        initial_snapshot: Arc<AgentSessionSnapshot>,
        latest_snapshot: Arc<AgentSessionSnapshot>,
        generation: WeakGenerationHandle,
        startup_events: Vec<(u64, Option<Arc<str>>, AgentSessionEvent)>,
    ) {
        {
            let mut guard = self.inner.lock();
            guard.epoch = new_epoch;
            guard.latest_generation = Some(generation.clone());
            guard.latest_snapshot = Arc::clone(&initial_snapshot);
            guard.epoch_initial_snapshot = Arc::clone(&initial_snapshot);
            let initial_revision = initial_snapshot.revision;
            let gen_changed = guard.push_event(SessionStreamEvent {
                epoch: new_epoch,
                seq: 0,
                revision: initial_revision,
                run_id: None,
                generation: Some(generation.clone()),
                payload: SessionStreamPayload::GenerationChanged {
                    snapshot: initial_snapshot,
                },
            });
            guard.epoch_start_seq = gen_changed.seq;
            for (revision, run_id, event) in startup_events {
                guard.push_event(SessionStreamEvent {
                    epoch: new_epoch,
                    seq: 0,
                    revision,
                    run_id,
                    generation: Some(generation.clone()),
                    payload: SessionStreamPayload::Event(event),
                });
            }
            guard.latest_snapshot = latest_snapshot;
        }
        self.data_notify.notify_waiters();
    }

    /// Drains all buffered events from a standalone pre-publication startup ring.
    pub(crate) fn drain_startup_events(&self) -> Vec<(u64, Option<Arc<str>>, AgentSessionEvent)> {
        let guard = self.inner.lock();
        let mut out = Vec::with_capacity(guard.head_seq as usize);
        for ev in &guard.lossless_overflow {
            if let SessionStreamPayload::Event(ref payload) = ev.payload {
                out.push((ev.revision, ev.run_id.clone(), payload.clone()));
            }
        }
        let start = guard
            .head_seq
            .saturating_sub(EVENT_RING_CAPACITY as u64)
            .saturating_add(1);
        for seq in start..=guard.head_seq {
            let idx = ((seq - 1) as usize) & (EVENT_RING_CAPACITY - 1);
            if let Some(ref ev) = guard.slots[idx]
                && ev.seq == seq
                && let SessionStreamPayload::Event(ref payload) = ev.payload
            {
                out.push((ev.revision, ev.run_id.clone(), payload.clone()));
            }
        }
        out
    }

    pub fn subscribe(self: &Arc<Self>, mode: CursorDeliveryMode) -> SessionEventCursor {
        let mut guard = self.inner.lock();
        let seq = guard.head_seq;
        let epoch = guard.epoch;
        let snapshot = Arc::clone(&guard.latest_snapshot);
        let generation = guard.latest_generation.clone();
        let lossless_registration = match mode {
            CursorDeliveryMode::LossyUiReset => None,
            CursorDeliveryMode::LosslessBackpressured { high_watermark } => {
                let id = guard.next_cursor_id;
                guard.next_cursor_id = guard.next_cursor_id.saturating_add(1);
                let shared_seq = Arc::new(AtomicU64::new(seq));
                guard.lossless_cursors.insert(
                    id,
                    LosslessRegistration {
                        seq: Arc::clone(&shared_seq),
                        high_watermark: high_watermark.clamp(1, EVENT_RING_CAPACITY),
                    },
                );
                Some((id, shared_seq))
            }
        };
        SessionEventCursor {
            ring: Arc::clone(self),
            mode,
            epoch,
            seq,
            snapshot,
            generation,
            lossless_registration,
        }
    }

    fn unregister_lossless(&self, id: u64, failure: Option<String>) {
        let wake_producers = {
            let mut guard = self.inner.lock();
            guard.lossless_cursors.remove(&id);
            if let Some(error) = failure {
                guard.cursor_failure = Some(error);
            }
            guard.prune_overflow();
            guard.cursor_failure.is_some() || !guard.is_backpressured()
        };
        if wake_producers {
            self.space_notify.notify_waiters();
        }
    }
}

/// Independent subscriber cursor reading from an [`EventRingBuffer`].
pub struct SessionEventCursor {
    ring: Arc<EventRingBuffer>,
    mode: CursorDeliveryMode,
    epoch: u64,
    seq: u64,
    snapshot: Arc<AgentSessionSnapshot>,
    generation: Option<WeakGenerationHandle>,
    lossless_registration: Option<(u64, Arc<AtomicU64>)>,
}

impl SessionEventCursor {
    pub fn mode(&self) -> CursorDeliveryMode {
        self.mode
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Snapshot captured when subscribing or at the most recent [`SessionStreamUpdate::Reset`]
    /// / `GenerationChanged`.
    pub fn snapshot(&self) -> &Arc<AgentSessionSnapshot> {
        &self.snapshot
    }

    pub fn current_generation(&self) -> Option<GenerationHandle> {
        self.generation
            .as_ref()
            .and_then(WeakGenerationHandle::upgrade)
    }

    pub fn ring(&self) -> &Arc<EventRingBuffer> {
        &self.ring
    }

    /// Marks this lossless protocol sink as permanently failed (e.g. broken stdout pipe),
    /// unregisters its backpressure lease, and wakes producers with the failure reason.
    pub fn fail(&mut self, error: impl Into<String>) {
        if let Some((id, _)) = self.lossless_registration.take() {
            self.ring.unregister_lossless(id, Some(error.into()));
        }
    }

    /// Non-blocking poll for the next buffered update.
    pub fn try_recv(&mut self) -> Option<SessionStreamUpdate> {
        let mut wake_producers = false;
        let result = {
            let mut guard = self.ring.inner.lock();
            if self.seq >= guard.head_seq {
                None
            } else if matches!(self.mode, CursorDeliveryMode::LossyUiReset)
                && self.epoch < guard.epoch
            {
                // UI cursors coalesce stale pre-replacement events and intermediate epochs
                // directly to the newest epoch's initial reset boundary, then stream new-epoch events.
                if guard.head_seq.saturating_sub(guard.epoch_start_seq) > EVENT_RING_CAPACITY as u64
                {
                    let missed_events = guard.head_seq - self.seq;
                    self.seq = guard.head_seq;
                    self.epoch = guard.epoch;
                    self.snapshot = Arc::clone(&guard.latest_snapshot);
                    self.generation = guard.latest_generation.clone();
                    Some(SessionStreamUpdate::Reset {
                        epoch: self.epoch,
                        seq: self.seq,
                        revision: self.snapshot.revision,
                        reason: SessionResetReason::Lagged { missed_events },
                        snapshot: Arc::clone(&self.snapshot),
                        generation: self.generation.clone(),
                    })
                } else {
                    self.seq = guard.epoch_start_seq;
                    self.epoch = guard.epoch;
                    self.snapshot = Arc::clone(&guard.epoch_initial_snapshot);
                    self.generation = guard.latest_generation.clone();
                    Some(SessionStreamUpdate::Reset {
                        epoch: self.epoch,
                        seq: self.seq,
                        revision: self.snapshot.revision,
                        reason: SessionResetReason::Replacement,
                        snapshot: Arc::clone(&self.snapshot),
                        generation: self.generation.clone(),
                    })
                }
            } else {
                let next_seq = self.seq + 1;
                let distance = guard.head_seq - self.seq;
                if matches!(self.mode, CursorDeliveryMode::LossyUiReset)
                    && distance > EVENT_RING_CAPACITY as u64
                {
                    let missed_events = distance;
                    self.seq = guard.head_seq;
                    self.epoch = guard.epoch;
                    self.snapshot = Arc::clone(&guard.latest_snapshot);
                    self.generation = guard.latest_generation.clone();
                    Some(SessionStreamUpdate::Reset {
                        epoch: self.epoch,
                        seq: self.seq,
                        revision: self.snapshot.revision,
                        reason: SessionResetReason::Lagged { missed_events },
                        snapshot: Arc::clone(&self.snapshot),
                        generation: self.generation.clone(),
                    })
                } else {
                    let event_opt = if guard.head_seq - next_seq < EVENT_RING_CAPACITY as u64 {
                        let idx = ((next_seq - 1) as usize) & (EVENT_RING_CAPACITY - 1);
                        guard.slots[idx]
                            .as_ref()
                            .filter(|ev| ev.seq == next_seq)
                            .cloned()
                    } else {
                        None
                    }
                    .or_else(|| {
                        let front_seq = guard.lossless_overflow.front()?.seq;
                        if next_seq >= front_seq {
                            let offset = (next_seq - front_seq) as usize;
                            guard
                                .lossless_overflow
                                .get(offset)
                                .filter(|ev| ev.seq == next_seq)
                                .cloned()
                        } else {
                            None
                        }
                    });

                    match event_opt {
                        Some(ev) => {
                            self.seq = next_seq;
                            self.epoch = ev.epoch;
                            if let Some(ref g) = ev.generation {
                                self.generation = Some(g.clone());
                            }
                            if let SessionStreamPayload::GenerationChanged { ref snapshot } =
                                ev.payload
                            {
                                self.snapshot = Arc::clone(snapshot);
                            }
                            if let Some((_, ref shared_seq)) = self.lossless_registration {
                                shared_seq.store(next_seq, Ordering::Release);
                                guard.prune_overflow();
                                if !guard.is_backpressured() {
                                    wake_producers = true;
                                }
                            }
                            Some(SessionStreamUpdate::Event(ev))
                        }
                        None => {
                            // Defensive fallback if an impossible gap occurs.
                            let missed_events = distance;
                            self.seq = guard.head_seq;
                            self.epoch = guard.epoch;
                            self.snapshot = Arc::clone(&guard.latest_snapshot);
                            self.generation = guard.latest_generation.clone();
                            Some(SessionStreamUpdate::Reset {
                                epoch: self.epoch,
                                seq: self.seq,
                                revision: self.snapshot.revision,
                                reason: SessionResetReason::Lagged { missed_events },
                                snapshot: Arc::clone(&self.snapshot),
                                generation: self.generation.clone(),
                            })
                        }
                    }
                }
            }
        };
        if wake_producers {
            self.ring.space_notify.notify_waiters();
        }
        result
    }

    /// Cancel-safe async receive. Drains all buffered items before returning `None`
    /// once the session closes.
    pub async fn recv(&mut self) -> Option<SessionStreamUpdate> {
        let ring = Arc::clone(&self.ring);
        loop {
            let notified = ring.data_notify.notified();
            if let Some(update) = self.try_recv() {
                return Some(update);
            }
            if ring.is_closed() {
                return self.try_recv();
            }
            notified.await;
        }
    }
}

impl Drop for SessionEventCursor {
    fn drop(&mut self) {
        if let Some((id, _)) = self.lossless_registration.take() {
            self.ring.unregister_lossless(id, None);
        }
    }
}
