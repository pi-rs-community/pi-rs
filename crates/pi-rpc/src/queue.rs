//! Byte-budgeted outbound RPC queue with adjacent delta coalescing.
//!
//! Under slow or stalled stdio pipes / Unix sockets / WebSockets, consecutive
//! `TextDelta`, `ThinkingDelta`, and `ToolCallDelta` frames belonging to the same
//! `(session_id, stream_id, content_index)` coalesce in place once buffered bytes
//! exceed the coalescing threshold, while non-delta control/boundary frames apply
//! backpressure cleanly without dropping events or growing RSS unboundedly.

use std::collections::VecDeque;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::{Notify, oneshot};

use crate::jsonrpc::encode_jsonrpc_event_ndjson;
use crate::schema::{RpcEventFrame, RpcStreamEvent, encode_event_frame_ndjson};
use crate::v1_compat::{RpcProtocolMode, v2_event_to_v1_json};

/// Default maximum buffered outbound bytes per RPC connection (`16 MiB`).
pub const DEFAULT_RPC_QUEUE_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Default queued-byte watermark (`64 KiB`) above which adjacent stream deltas coalesce.
pub const DEFAULT_COALESCE_THRESHOLD_BYTES: usize = 64 * 1024;

pub type WriteCompletion = oneshot::Sender<Result<(), String>>;

/// One unit buffered inside [`BoundedCoalescingQueue`].
pub enum QueuedRpcItem {
    EventFrame(RpcEventFrame),
    RawFrame {
        bytes: Vec<u8>,
        completion: Option<WriteCompletion>,
    },
}

impl QueuedRpcItem {
    /// Encodes this item into wire NDJSON bytes plus any optional flush/write completion ack.
    pub fn into_wire_bytes(self) -> Result<(Vec<u8>, Option<WriteCompletion>), String> {
        self.into_wire_bytes_with_mode(RpcProtocolMode::V2)
    }

    /// Encodes this item into wire NDJSON bytes for the requested protocol mode.
    pub fn into_wire_bytes_with_mode(
        self,
        mode: RpcProtocolMode,
    ) -> Result<(Vec<u8>, Option<WriteCompletion>), String> {
        match self {
            Self::EventFrame(frame) => match mode {
                RpcProtocolMode::JsonRpc => {
                    let bytes = encode_jsonrpc_event_ndjson(&frame).map_err(|e| e.to_string())?;
                    Ok((bytes, None))
                }
                RpcProtocolMode::V2 => {
                    let bytes = encode_event_frame_ndjson(&frame).map_err(|e| e.to_string())?;
                    Ok((bytes, None))
                }
                RpcProtocolMode::V1Compat => {
                    let v1 = v2_event_to_v1_json(&frame);
                    let mut bytes = serde_json::to_vec(&v1).map_err(|e| e.to_string())?;
                    bytes.push(b'\n');
                    Ok((bytes, None))
                }
            },
            Self::RawFrame { bytes, completion } => Ok((bytes, completion)),
        }
    }
}

struct StoredItem {
    item: QueuedRpcItem,
    estimated_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeltaKind {
    Text,
    Thinking,
    ToolCall,
}

struct QueueState {
    items: VecDeque<StoredItem>,
    queued_bytes: usize,
    peak_queued_bytes: usize,
    coalesced_count: u64,
    closed: bool,
}

/// Byte-bounded, order-preserving outbound RPC queue supporting adjacent delta coalescing.
pub struct BoundedCoalescingQueue {
    max_bytes: usize,
    coalesce_threshold: usize,
    state: Mutex<QueueState>,
    data_notify: Notify,
    space_notify: Notify,
}

impl BoundedCoalescingQueue {
    /// Creates a bounded queue enforcing `max_bytes` total buffered payload bytes.
    pub fn new(max_bytes: usize) -> Self {
        let max_bytes = max_bytes.max(1);
        let coalesce_threshold = DEFAULT_COALESCE_THRESHOLD_BYTES.min(max_bytes / 4);
        Self {
            max_bytes,
            coalesce_threshold,
            state: Mutex::new(QueueState {
                items: VecDeque::with_capacity(64),
                queued_bytes: 0,
                peak_queued_bytes: 0,
                coalesced_count: 0,
                closed: false,
            }),
            data_notify: Notify::new(),
            space_notify: Notify::new(),
        }
    }

    pub fn with_default_budget() -> Arc<Self> {
        Arc::new(Self::new(DEFAULT_RPC_QUEUE_MAX_BYTES))
    }

    pub fn with_coalesce_threshold(mut self, threshold_bytes: usize) -> Self {
        self.coalesce_threshold = threshold_bytes.min(self.max_bytes);
        self
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn queued_bytes(&self) -> usize {
        self.state.lock().queued_bytes
    }

    pub fn peak_queued_bytes(&self) -> usize {
        self.state.lock().peak_queued_bytes
    }

    pub fn coalesced_count(&self) -> u64 {
        self.state.lock().coalesced_count
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    /// Closes the queue, waking all waiting producers and consumers.
    pub fn close(&self) {
        {
            let mut state = self.state.lock();
            state.closed = true;
        }
        self.data_notify.notify_waiters();
        self.space_notify.notify_waiters();
    }

    /// Enqueues a typed [`RpcEventFrame`], coalescing adjacent same-stream deltas once
    /// buffered bytes cross `coalesce_threshold` and backpressuring cleanly when the byte
    /// budget is full.
    pub async fn enqueue_event(&self, frame: RpcEventFrame) -> Result<(), String> {
        let est_bytes = estimate_event_frame_bytes(&frame);
        loop {
            let space_waiter = self.space_notify.notified();
            tokio::pin!(space_waiter);
            {
                let mut state = self.state.lock();
                if state.closed {
                    return Err("RPC output closed".to_owned());
                }

                // Attempt strict in-place adjacent coalescing when above threshold or near budget.
                let should_coalesce = state.queued_bytes >= self.coalesce_threshold
                    || state.queued_bytes.saturating_add(est_bytes) > self.max_bytes;
                if should_coalesce && let Some(delta_len) = can_coalesce_delta_len(&state, &frame) {
                    if state.queued_bytes.saturating_add(delta_len) <= self.max_bytes {
                        apply_coalesce(&mut state, frame, delta_len);
                        return Ok(());
                    }
                    // Wait for reader to free space before appending further delta bytes.
                } else if state.items.is_empty()
                    || state.queued_bytes.saturating_add(est_bytes) <= self.max_bytes
                {
                    let was_empty = state.items.is_empty();
                    state.queued_bytes = state.queued_bytes.saturating_add(est_bytes);
                    state.peak_queued_bytes = state.peak_queued_bytes.max(state.queued_bytes);
                    state.items.push_back(StoredItem {
                        item: QueuedRpcItem::EventFrame(frame),
                        estimated_bytes: est_bytes,
                    });
                    drop(state);
                    if was_empty {
                        self.data_notify.notify_one();
                    }
                    return Ok(());
                }
                // Register waiter while holding the state lock so no `notify_waiters()`
                // from `recv_batch()` or `close()` can be missed between unlock and `.await`.
                space_waiter.as_mut().enable();
            }
            space_waiter.await;
        }
    }

    /// Non-blocking enqueue of a typed [`RpcEventFrame`] for synchronous causal barriers.
    ///
    /// Still coalesces adjacent same-stream deltas in place once buffered bytes exceed
    /// `coalesce_threshold` so synchronous bursts do not defeat coalescing.
    pub fn enqueue_event_nowait(&self, frame: RpcEventFrame) -> Result<(), String> {
        let est_bytes = estimate_event_frame_bytes(&frame);
        let was_empty = {
            let mut state = self.state.lock();
            if state.closed {
                return Err("RPC output closed".to_owned());
            }
            let should_coalesce = state.queued_bytes >= self.coalesce_threshold
                || state.queued_bytes.saturating_add(est_bytes) > self.max_bytes;
            if should_coalesce && let Some(delta_len) = can_coalesce_delta_len(&state, &frame) {
                apply_coalesce(&mut state, frame, delta_len);
                return Ok(());
            }
            let empty = state.items.is_empty();
            state.queued_bytes = state.queued_bytes.saturating_add(est_bytes);
            state.peak_queued_bytes = state.peak_queued_bytes.max(state.queued_bytes);
            state.items.push_back(StoredItem {
                item: QueuedRpcItem::EventFrame(frame),
                estimated_bytes: est_bytes,
            });
            empty
        };
        if was_empty {
            self.data_notify.notify_one();
        }
        Ok(())
    }

    /// Non-blocking enqueue for synchronous control/response frames and flush barriers.
    ///
    /// Preserves causal ordering at synchronous call sites (such as pre-prompt receipts and
    /// `drain_pending`) while still accounting its bytes toward the shared budget.
    pub fn enqueue_raw_nowait(
        &self,
        bytes: Vec<u8>,
        completion: Option<WriteCompletion>,
    ) -> Result<(), String> {
        let est_bytes = bytes.len();
        let was_empty = {
            let mut state = self.state.lock();
            if state.closed {
                return Err("RPC output closed".to_owned());
            }
            let empty = state.items.is_empty();
            state.queued_bytes = state.queued_bytes.saturating_add(est_bytes);
            state.peak_queued_bytes = state.peak_queued_bytes.max(state.queued_bytes);
            state.items.push_back(StoredItem {
                item: QueuedRpcItem::RawFrame { bytes, completion },
                estimated_bytes: est_bytes,
            });
            empty
        };
        if was_empty {
            self.data_notify.notify_one();
        }
        Ok(())
    }

    /// Backpressured enqueue for raw encoded frames when the caller can `.await`.
    pub async fn enqueue_raw(
        &self,
        bytes: Vec<u8>,
        completion: Option<WriteCompletion>,
    ) -> Result<(), String> {
        let est_bytes = bytes.len();
        let mut payload = Some((bytes, completion));
        loop {
            let space_waiter = self.space_notify.notified();
            tokio::pin!(space_waiter);
            {
                let mut state = self.state.lock();
                if state.closed {
                    return Err("RPC output closed".to_owned());
                }
                if state.items.is_empty()
                    || state.queued_bytes.saturating_add(est_bytes) <= self.max_bytes
                {
                    let (bytes, completion) = payload.take().expect("payload moved once");
                    let was_empty = state.items.is_empty();
                    state.queued_bytes = state.queued_bytes.saturating_add(est_bytes);
                    state.peak_queued_bytes = state.peak_queued_bytes.max(state.queued_bytes);
                    state.items.push_back(StoredItem {
                        item: QueuedRpcItem::RawFrame { bytes, completion },
                        estimated_bytes: est_bytes,
                    });
                    drop(state);
                    if was_empty {
                        self.data_notify.notify_one();
                    }
                    return Ok(());
                }
                space_waiter.as_mut().enable();
            }
            space_waiter.await;
        }
    }

    /// Receives up to `max_frames` queued items, returning `None` only after the queue is
    /// closed and completely drained.
    pub async fn recv_batch(&self, max_frames: usize) -> Option<Vec<QueuedRpcItem>> {
        let limit = max_frames.max(1);
        loop {
            let data_waiter = self.data_notify.notified();
            tokio::pin!(data_waiter);
            {
                let mut state = self.state.lock();
                if !state.items.is_empty() {
                    let count = state.items.len().min(limit);
                    let mut batch = Vec::with_capacity(count);
                    let mut freed = 0usize;
                    for _ in 0..count {
                        if let Some(stored) = state.items.pop_front() {
                            freed = freed.saturating_add(stored.estimated_bytes);
                            batch.push(stored.item);
                        }
                    }
                    state.queued_bytes = state.queued_bytes.saturating_sub(freed);
                    drop(state);
                    if freed > 0 {
                        self.space_notify.notify_waiters();
                    }
                    return Some(batch);
                }
                if state.closed {
                    return None;
                }
                data_waiter.as_mut().enable();
            }
            data_waiter.await;
        }
    }
}

fn delta_key(frame: &RpcEventFrame) -> Option<(&str, &str, usize, DeltaKind, usize)> {
    match &frame.event {
        RpcStreamEvent::TextDelta {
            stream_id,
            content_index,
            delta,
        } => Some((
            frame.session_id.as_ref(),
            stream_id.as_ref(),
            *content_index,
            DeltaKind::Text,
            delta.len(),
        )),
        RpcStreamEvent::ThinkingDelta {
            stream_id,
            content_index,
            delta,
        } => Some((
            frame.session_id.as_ref(),
            stream_id.as_ref(),
            *content_index,
            DeltaKind::Thinking,
            delta.len(),
        )),
        RpcStreamEvent::ToolCallDelta {
            stream_id,
            content_index,
            arguments_delta,
        } => Some((
            frame.session_id.as_ref(),
            stream_id.as_ref(),
            *content_index,
            DeltaKind::ToolCall,
            arguments_delta.len(),
        )),
        _ => None,
    }
}

fn can_coalesce_delta_len(state: &QueueState, incoming: &RpcEventFrame) -> Option<usize> {
    let (in_sid, in_stream, in_idx, in_kind, in_len) = delta_key(incoming)?;
    let StoredItem {
        item: QueuedRpcItem::EventFrame(tail),
        ..
    } = state.items.back()?
    else {
        return None;
    };
    if tail.epoch != incoming.epoch {
        return None;
    }
    let (tail_sid, tail_stream, tail_idx, tail_kind, _) = delta_key(tail)?;
    if tail_sid == in_sid && tail_stream == in_stream && tail_idx == in_idx && tail_kind == in_kind
    {
        Some(in_len)
    } else {
        None
    }
}

fn apply_coalesce(state: &mut QueueState, incoming: RpcEventFrame, delta_len: usize) {
    let Some(StoredItem {
        item: QueuedRpcItem::EventFrame(tail),
        estimated_bytes,
    }) = state.items.back_mut()
    else {
        unreachable!("checked by can_coalesce_delta_len");
    };
    tail.seq = incoming.seq;
    match (&mut tail.event, incoming.event) {
        (
            RpcStreamEvent::TextDelta { delta: dst, .. },
            RpcStreamEvent::TextDelta { delta: src, .. },
        ) => dst.push_str(&src),
        (
            RpcStreamEvent::ThinkingDelta { delta: dst, .. },
            RpcStreamEvent::ThinkingDelta { delta: src, .. },
        ) => dst.push_str(&src),
        (
            RpcStreamEvent::ToolCallDelta {
                arguments_delta: dst,
                ..
            },
            RpcStreamEvent::ToolCallDelta {
                arguments_delta: src,
                ..
            },
        ) => dst.push_str(&src),
        _ => unreachable!("kind matched in can_coalesce_delta_len"),
    }
    *estimated_bytes = estimated_bytes.saturating_add(delta_len);
    state.queued_bytes = state.queued_bytes.saturating_add(delta_len);
    state.peak_queued_bytes = state.peak_queued_bytes.max(state.queued_bytes);
    state.coalesced_count = state.coalesced_count.saturating_add(1);
}

fn estimate_event_frame_bytes(frame: &RpcEventFrame) -> usize {
    let base = 96 + frame.session_id.len();
    let payload = match &frame.event {
        RpcStreamEvent::TextDelta {
            stream_id, delta, ..
        }
        | RpcStreamEvent::ThinkingDelta {
            stream_id, delta, ..
        } => 48 + stream_id.len() + delta.len(),
        RpcStreamEvent::ToolCallDelta {
            stream_id,
            arguments_delta,
            ..
        } => 56 + stream_id.len() + arguments_delta.len(),
        RpcStreamEvent::TextEnd {
            stream_id, content, ..
        }
        | RpcStreamEvent::ThinkingEnd {
            stream_id, content, ..
        } => 48 + stream_id.len() + content.len(),
        RpcStreamEvent::Notice { level, message } => 40 + level.len() + message.len(),
        RpcStreamEvent::BashExecutionUpdate { delta, .. } => 48 + delta.len(),
        RpcStreamEvent::ExtensionError {
            extension_path,
            event,
            error,
        } => 64 + extension_path.len() + event.len() + error.len(),
        other => serde_json::to_vec(other).map_or(128, |v| v.len()),
    };
    base.saturating_add(payload)
}
