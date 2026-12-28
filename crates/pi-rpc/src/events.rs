//! Cross-generation `EventRingBuffer` projection into the RPC connection's ordered writer.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use pi_session::{
    AgentSessionEvent, CursorDeliveryMode, GenerationHandle, SessionEventCursor,
    SessionStreamPayload, SessionStreamUpdate, WeakGenerationHandle,
};
use serde_json::json;

use crate::output::RpcOutput;
use crate::schema::{RpcEventFrame, RpcStreamEvent, session_event_to_v2};
use crate::v1_compat::RpcProtocolMode;

/// Batch backpressure watermark on [`pi_session::EventRingBuffer`] for RPC event projection.
pub(crate) const RPC_EVENT_HIGH_WATERMARK: usize = 256;

#[derive(Default)]
struct RpcCursorState {
    cursor: Option<SessionEventCursor>,
    fallback_generation: Option<WeakGenerationHandle>,
    pump_task: Option<tokio::task::JoinHandle<()>>,
    session_id: Option<Arc<str>>,
    epoch: u64,
}

enum ProjectedOutbound {
    V2Event(RpcEventFrame),
    RawV1Bytes(Vec<u8>),
}

pub(crate) struct RpcEventStream {
    output: RpcOutput,
    closed: Arc<AtomicBool>,
    high_watermark: usize,
    seq: Arc<AtomicU64>,
    state: Arc<parking_lot::Mutex<RpcCursorState>>,
}

impl RpcEventStream {
    pub(crate) fn with_high_watermark(output: RpcOutput, high_watermark: usize) -> Self {
        Self {
            output,
            closed: Arc::default(),
            high_watermark,
            seq: Arc::new(AtomicU64::new(0)),
            state: Arc::new(parking_lot::Mutex::new(RpcCursorState::default())),
        }
    }

    pub(crate) fn set_session_id(&self, session_id: impl Into<Arc<str>>) {
        let mut guard = self.state.lock();
        guard.session_id = Some(session_id.into());
    }

    pub(crate) fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::AcqRel).saturating_add(1)
    }

    pub(crate) fn current_session_identity(&self) -> (Arc<str>, u64) {
        let guard = self.state.lock();
        let sid = guard
            .session_id
            .clone()
            .unwrap_or_else(|| Arc::from("stdio"));
        (sid, guard.epoch)
    }

    /// Subscribes once to the session's shared cross-generation [`pi_session::EventRingBuffer`]
    /// before initial `session_start` runs. Subsequent generation replacements adopt the same
    /// ring buffer in-band without per-generation observer re-registration.
    pub(crate) fn bind(&self, generation: &GenerationHandle) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self.state.lock();
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if guard.cursor.is_some() {
            return;
        }
        let cursor = generation.subscribe(CursorDeliveryMode::LosslessBackpressured {
            high_watermark: self.high_watermark,
        });
        let ring = Arc::clone(cursor.ring());
        guard.epoch = ring.epoch();
        guard.fallback_generation = Some(generation.downgrade());
        guard.cursor = Some(cursor);

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let state = Arc::clone(&self.state);
            let output = self.output.clone();
            let closed = Arc::clone(&self.closed);
            let seq = Arc::clone(&self.seq);
            guard.pump_task = Some(handle.spawn(async move {
                loop {
                    if closed.load(Ordering::Acquire) {
                        break;
                    }
                    let (items, ring_closed) =
                        pop_projected_batch_locked(&state, output.protocol_mode(), &closed, &seq);
                    let mut enqueue_err = None;
                    let mut enqueued_any = false;
                    for item in items {
                        let res = match item {
                            ProjectedOutbound::V2Event(frame) => {
                                output.enqueue_v2_event(frame).await
                            }
                            ProjectedOutbound::RawV1Bytes(bytes) => {
                                output.enqueue_raw_bounded(bytes).await
                            }
                        };
                        if let Err(err) = res {
                            enqueue_err = Some(err);
                            break;
                        }
                        enqueued_any = true;
                    }
                    if let Some(err) = enqueue_err {
                        fail_cursor_locked(&state, err);
                        break;
                    }
                    if enqueued_any
                        && !closed.load(Ordering::Acquire)
                        && let Err(err) = output.flush().await
                    {
                        if !closed.load(Ordering::Acquire) {
                            fail_cursor_locked(&state, err);
                        }
                        break;
                    }
                    if ring_closed || closed.load(Ordering::Acquire) {
                        break;
                    }
                    let wait_after_seq = {
                        let guard = state.lock();
                        guard.cursor.as_ref().and_then(|c| {
                            let seq = c.seq();
                            (seq >= ring.head_seq()).then_some(seq)
                        })
                    };
                    if let Some(seen_seq) = wait_after_seq {
                        ring.wait_for_data_after(seen_seq).await;
                    }
                }
            }));
        }
    }

    /// Synchronously drains all pending ring-buffer events into [`RpcOutput`] without `.await`ing,
    /// preserving causal ordering ahead of UI notifications, dialogs, receipts, and command responses
    /// (including single-poll piped queries before stdin EOF).
    pub(crate) fn drain_pending(&self) -> Result<(), String> {
        let (items, _) = pop_projected_batch_locked(
            &self.state,
            self.output.protocol_mode(),
            &self.closed,
            &self.seq,
        );
        for item in items {
            let res = match item {
                ProjectedOutbound::V2Event(frame) => self.output.enqueue_v2_event_nowait(frame),
                ProjectedOutbound::RawV1Bytes(bytes) => {
                    let value: serde_json::Value =
                        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
                    self.output.enqueue(value)
                }
            };
            if let Err(err) = res {
                fail_cursor_locked(&self.state, err.clone());
                return Err(err);
            }
        }
        Ok(())
    }

    pub(crate) async fn publication_barrier(
        &self,
        _generation: &GenerationHandle,
    ) -> Result<(), String> {
        self.drain_pending()
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let (cursor, fallback, pump_task) = {
            let mut guard = self.state.lock();
            (
                guard.cursor.take(),
                guard.fallback_generation.take(),
                guard.pump_task.take(),
            )
        };
        if let Some(task) = pump_task {
            task.abort();
        }
        // Drop cursor outside the mutex so releasing backpressure never re-enters our lock.
        drop(fallback);
        drop(cursor);
    }
}

impl Drop for RpcEventStream {
    fn drop(&mut self) {
        self.close();
    }
}

fn fail_cursor_locked(state: &parking_lot::Mutex<RpcCursorState>, error: String) {
    let (mut cursor, fallback) = {
        let mut guard = state.lock();
        (guard.cursor.take(), guard.fallback_generation.take())
    };
    if let Some(ref mut c) = cursor {
        c.fail(error);
    }
    drop(fallback);
    drop(cursor);
}

fn is_hot_delta_v2(event: &RpcStreamEvent) -> bool {
    matches!(
        event,
        RpcStreamEvent::TextDelta { .. }
            | RpcStreamEvent::ThinkingDelta { .. }
            | RpcStreamEvent::ToolCallDelta { .. }
    )
}

fn pop_projected_batch_locked(
    state: &parking_lot::Mutex<RpcCursorState>,
    mode: RpcProtocolMode,
    closed: &AtomicBool,
    seq_counter: &AtomicU64,
) -> (Vec<ProjectedOutbound>, bool) {
    let mut guard = state.lock();
    if closed.load(Ordering::Acquire) {
        return (Vec::new(), true);
    }
    let session_id = guard
        .session_id
        .clone()
        .unwrap_or_else(|| Arc::from("stdio"));
    let epoch = guard.epoch;
    let mut fallback_weak = guard.fallback_generation.clone();
    let Some(ref mut cursor) = guard.cursor else {
        return (Vec::new(), true);
    };
    let mut out = Vec::new();
    while let Some(update) = cursor.try_recv() {
        match update {
            SessionStreamUpdate::Event(ev) => {
                if let Some(ref g) = ev.generation {
                    fallback_weak = Some(g.clone());
                }
                if let SessionStreamPayload::Event(ref payload) = ev.payload {
                    let stream_id: Arc<str> = ev
                        .run_id
                        .as_deref()
                        .map(Arc::from)
                        .unwrap_or_else(|| Arc::from("stream"));
                    match mode {
                        RpcProtocolMode::JsonRpc | RpcProtocolMode::V2 => {
                            if let Some(v2_event) = session_event_to_v2(payload, &stream_id) {
                                let seq =
                                    seq_counter.fetch_add(1, Ordering::AcqRel).saturating_add(1);
                                out.push(ProjectedOutbound::V2Event(RpcEventFrame {
                                    session_id: Arc::clone(&session_id),
                                    epoch,
                                    seq,
                                    event: v2_event,
                                }));
                            }
                        }
                        RpcProtocolMode::V1Compat => {
                            if let Some(v2_event) = session_event_to_v2(payload, &stream_id)
                                && is_hot_delta_v2(&v2_event)
                            {
                                let seq =
                                    seq_counter.fetch_add(1, Ordering::AcqRel).saturating_add(1);
                                out.push(ProjectedOutbound::V2Event(RpcEventFrame {
                                    session_id: Arc::clone(&session_id),
                                    epoch,
                                    seq,
                                    event: v2_event,
                                }));
                                continue;
                            }
                            let generation = ev
                                .generation
                                .as_ref()
                                .and_then(WeakGenerationHandle::upgrade)
                                .or_else(|| {
                                    fallback_weak
                                        .as_ref()
                                        .and_then(WeakGenerationHandle::upgrade)
                                })
                                .or_else(|| cursor.ring().latest_generation());
                            let value = match payload {
                                AgentSessionEvent::PluginNotice { message, level } => Some(json!({
                                    "type": "extension_ui_request",
                                    "id": uuid::Uuid::now_v7().to_string(),
                                    "method": "notify",
                                    "message": message,
                                    "notifyType": level,
                                })),
                                other => {
                                    match crate::json_wire::session_event_json_optional_generation(
                                        other.clone(),
                                        generation.as_ref(),
                                        ev.run_id.as_deref(),
                                    ) {
                                        Ok(value) => value,
                                        Err(error) => Some(json!({
                                            "type": "extension_error",
                                            "extensionPath": "pi-rs/json-wire",
                                            "event": "projection",
                                            "error": error,
                                        })),
                                    }
                                }
                            };
                            if let Some(value) = value
                                && let Ok(mut bytes) = serde_json::to_vec(&value)
                            {
                                bytes.push(b'\n');
                                out.push(ProjectedOutbound::RawV1Bytes(bytes));
                            }
                        }
                    }
                }
            }
            SessionStreamUpdate::Reset { generation, .. } => {
                if let Some(g) = generation {
                    fallback_weak = Some(g);
                }
            }
        }
    }
    let ring_closed = cursor.ring().is_closed();
    guard.fallback_generation = fallback_weak;
    (out, ring_closed)
}
