//! Cross-generation `EventRingBuffer` projection into the RPC connection's ordered writer.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pi_session::{
    AgentSessionEvent, CursorDeliveryMode, GenerationHandle, SessionEventCursor,
    SessionStreamPayload, SessionStreamUpdate, WeakGenerationHandle,
};
use serde_json::json;

use crate::json_wire::session_event_json;
use crate::output::RpcOutput;

/// Batch backpressure watermark on [`pi_session::EventRingBuffer`] for RPC event projection.
pub(crate) const RPC_EVENT_HIGH_WATERMARK: usize = 256;

#[derive(Default)]
struct RpcCursorState {
    cursor: Option<SessionEventCursor>,
    fallback_generation: Option<WeakGenerationHandle>,
    pump_task: Option<tokio::task::JoinHandle<()>>,
}

pub(crate) struct RpcEventStream {
    output: RpcOutput,
    closed: Arc<AtomicBool>,
    high_watermark: usize,
    state: Arc<parking_lot::Mutex<RpcCursorState>>,
}

impl RpcEventStream {
    pub(crate) fn with_high_watermark(output: RpcOutput, high_watermark: usize) -> Self {
        Self {
            output,
            closed: Arc::default(),
            high_watermark,
            state: Arc::new(parking_lot::Mutex::new(RpcCursorState::default())),
        }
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
        guard.fallback_generation = Some(generation.downgrade());
        guard.cursor = Some(cursor);

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let state = Arc::clone(&self.state);
            let output = self.output.clone();
            let closed = Arc::clone(&self.closed);
            guard.pump_task = Some(handle.spawn(async move {
                loop {
                    if closed.load(Ordering::Acquire) {
                        break;
                    }
                    let (enqueued_any, ring_closed, enqueue_err) =
                        drain_cursor_locked(&state, &output, &closed);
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
                    let has_more = {
                        let guard = state.lock();
                        guard
                            .cursor
                            .as_ref()
                            .is_some_and(|c| c.seq() < ring.head_seq())
                    };
                    if !has_more {
                        ring.wait_for_data().await;
                    }
                }
            }));
        }
    }

    /// Synchronously drains all pending ring-buffer events into [`RpcOutput`] without `.await`ing,
    /// preserving causal ordering ahead of UI notifications, dialogs, receipts, and command responses
    /// (including single-poll piped queries before stdin EOF).
    pub(crate) fn drain_pending(&self) -> Result<(), String> {
        let (_, _, err) = drain_cursor_locked(&self.state, &self.output, &self.closed);
        if let Some(err) = err {
            fail_cursor_locked(&self.state, err.clone());
            return Err(err);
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

fn drain_cursor_locked(
    state: &parking_lot::Mutex<RpcCursorState>,
    output: &RpcOutput,
    closed: &AtomicBool,
) -> (bool, bool, Option<String>) {
    let mut guard = state.lock();
    if closed.load(Ordering::Acquire) {
        return (false, true, None);
    }
    let mut fallback_weak = guard.fallback_generation.clone();
    let Some(ref mut cursor) = guard.cursor else {
        return (false, true, None);
    };
    let mut enqueued_any = false;
    let mut enqueue_err = None;
    while let Some(update) = cursor.try_recv() {
        match update {
            SessionStreamUpdate::Event(ev) => {
                if let Some(ref g) = ev.generation {
                    fallback_weak = Some(g.clone());
                }
                if let SessionStreamPayload::Event(ref payload) = ev.payload {
                    let generation = ev
                        .generation
                        .as_ref()
                        .and_then(WeakGenerationHandle::upgrade)
                        .or_else(|| {
                            fallback_weak
                                .as_ref()
                                .and_then(WeakGenerationHandle::upgrade)
                        });
                    let value = match payload {
                        AgentSessionEvent::PluginNotice { message, level } => Some(json!({
                            "type": "extension_ui_request",
                            "id": uuid::Uuid::now_v7().to_string(),
                            "method": "notify",
                            "message": message,
                            "notifyType": level,
                        })),
                        other => {
                            let Some(ref generation) = generation else {
                                continue;
                            };
                            match session_event_json(
                                other.clone(),
                                generation,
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
                    if let Some(value) = value {
                        if let Err(err) = output.enqueue(value) {
                            enqueue_err = Some(err);
                            break;
                        }
                        enqueued_any = true;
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
    (enqueued_any, ring_closed, enqueue_err)
}
