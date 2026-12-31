//! Monotonic `epoch + seq` ring buffer and live broadcast hub storing pre-encoded
//! `Arc<RawValue>` `pi-rpc` v2 frames (zero per-subscriber `Value` re-serialization).

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use serde_json::Value;
use serde_json::value::RawValue;
use tokio::sync::broadcast;

/// Maximum sequenced RPC events retained in memory per active session.
pub const MAX_RING_EVENTS: usize = 2_000;

/// Maximum approximate JSON payload bytes retained in memory per active session (8 MiB).
pub const MAX_RING_BYTES: usize = 8 * 1024 * 1024;

const BROADCAST_CAPACITY: usize = 1_024;

/// One sequenced unsolicited RPC event frame cached for incremental reconnect replay.
#[derive(Debug, Clone)]
pub struct SequencedRpcEvent {
    pub seq: u64,
    pub raw: Arc<RawValue>,
}

impl SequencedRpcEvent {
    /// Parses the cached `RawValue` into a `serde_json::Value` when a caller inspects JSON fields.
    pub fn to_value(&self) -> Value {
        serde_json::from_str(self.raw.get()).unwrap_or(Value::Null)
    }
}

/// Live fan-out events published to all clients subscribed to a session.
#[derive(Debug, Clone)]
pub enum SessionHubEvent {
    RpcEvent {
        session_id: Arc<str>,
        epoch: u64,
        seq: u64,
        payload: Arc<RawValue>,
    },
    InteractionResolved {
        session_id: Arc<str>,
        interaction_id: String,
        resolved_by_device: String,
    },
    SessionClosed {
        session_id: Arc<str>,
        reason: String,
    },
    SessionParked {
        session_id: Arc<str>,
        updated_at_ms: i64,
    },
}

/// Linearizable catch-up plan returned atomically when a client subscribes to a session.
pub enum SubscribePlan {
    /// Cursor matched `epoch` and fell inside the retained ring buffer: replay `events` then stream `rx`.
    Replay {
        epoch: u64,
        events: Vec<SequencedRpcEvent>,
        current_seq: u64,
        rx: broadcast::Receiver<SessionHubEvent>,
    },
    /// First subscribe, daemon/session `epoch` changed, or cursor fell behind ring buffer:
    /// send full snapshot at `(epoch, current_seq)` then stream `rx` filtering `seq > current_seq`.
    NeedSnapshot {
        epoch: u64,
        current_seq: u64,
        rx: broadcast::Receiver<SessionHubEvent>,
    },
}

struct StoredEvent {
    seq: u64,
    raw: Arc<RawValue>,
    approx_bytes: usize,
}

struct RingState {
    next_seq: u64,
    ring: VecDeque<StoredEvent>,
    ring_bytes: usize,
    last_active_at: std::time::Instant,
}

/// Thread-safe per-session event sequencer, bounded ring buffer, and broadcast fan-out.
pub struct SessionBroadcastHub {
    session_id: Arc<str>,
    epoch: u64,
    max_events: usize,
    max_bytes: usize,
    state: Mutex<RingState>,
    tx: broadcast::Sender<SessionHubEvent>,
}

impl SessionBroadcastHub {
    pub fn new(session_id: impl Into<Arc<str>>, epoch: u64) -> Self {
        Self::with_limits(session_id, epoch, MAX_RING_EVENTS, MAX_RING_BYTES)
    }

    pub fn with_limits(
        session_id: impl Into<Arc<str>>,
        epoch: u64,
        max_events: usize,
        max_bytes: usize,
    ) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            session_id: session_id.into(),
            epoch,
            max_events: max_events.max(1),
            max_bytes: max_bytes.max(1024),
            state: Mutex::new(RingState {
                next_seq: 1,
                ring: VecDeque::new(),
                ring_bytes: 0,
                last_active_at: std::time::Instant::now(),
            }),
            tx,
        }
    }

    pub fn receiver_count(&self) -> usize {
        self.tx.receiver_count()
    }

    pub fn last_active_at(&self) -> std::time::Instant {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last_active_at
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn session_id_arc(&self) -> Arc<str> {
        Arc::clone(&self.session_id)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn current_seq(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .next_seq
            .saturating_sub(1)
    }

    /// Assigns the next monotonic `seq`, encodes an [`RpcEventFrame`] once into `Arc<RawValue>`,
    /// caches it in the bounded ring buffer, and fans it out to all subscribers.
    pub fn publish_rpc_v2_event(&self, event: RpcStreamEvent) -> u64 {
        let (seq, raw) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let seq = state.next_seq;
            state.next_seq = state.next_seq.saturating_add(1);
            let frame = RpcEventFrame {
                session_id: Arc::clone(&self.session_id),
                epoch: self.epoch,
                seq,
                event,
            };
            let json = serde_json::to_string(&frame).unwrap_or_else(|_| "{}".to_owned());
            let raw: Arc<RawValue> = Arc::from(
                RawValue::from_string(json)
                    .unwrap_or_else(|_| RawValue::from_string("{}".to_owned()).unwrap()),
            );
            let approx_bytes = raw.get().len();
            self.push_locked(&mut state, seq, Arc::clone(&raw), approx_bytes);
            (seq, raw)
        };

        let _ = self.tx.send(SessionHubEvent::RpcEvent {
            session_id: Arc::clone(&self.session_id),
            epoch: self.epoch,
            seq,
            payload: raw,
        });
        seq
    }

    /// Publishes an already-encoded `Arc<RawValue>` event payload with O(1) byte accounting.
    pub fn publish_raw_json(&self, raw: Arc<RawValue>) -> u64 {
        let approx_bytes = raw.get().len();
        let seq = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let seq = state.next_seq;
            state.next_seq = state.next_seq.saturating_add(1);
            self.push_locked(&mut state, seq, Arc::clone(&raw), approx_bytes);
            seq
        };

        let _ = self.tx.send(SessionHubEvent::RpcEvent {
            session_id: Arc::clone(&self.session_id),
            epoch: self.epoch,
            seq,
            payload: raw,
        });
        seq
    }

    /// Encodes a `serde_json::Value` once into `Arc<RawValue>` and publishes it.
    pub fn publish_rpc_event(&self, payload: Value) -> u64 {
        let json = serde_json::to_string(&payload).unwrap_or_else(|_| "null".to_owned());
        let raw: Arc<RawValue> = Arc::from(
            RawValue::from_string(json)
                .unwrap_or_else(|_| RawValue::from_string("null".to_owned()).unwrap()),
        );
        self.publish_raw_json(raw)
    }

    fn push_locked(
        &self,
        state: &mut RingState,
        seq: u64,
        raw: Arc<RawValue>,
        approx_bytes: usize,
    ) {
        state.last_active_at = std::time::Instant::now();
        state.ring.push_back(StoredEvent {
            seq,
            raw,
            approx_bytes,
        });
        state.ring_bytes = state.ring_bytes.saturating_add(approx_bytes);
        while state.ring.len() > self.max_events
            || (state.ring.len() > 1 && state.ring_bytes > self.max_bytes)
        {
            if let Some(evicted) = state.ring.pop_front() {
                state.ring_bytes = state.ring_bytes.saturating_sub(evicted.approx_bytes);
            } else {
                break;
            }
        }
    }

    pub fn publish_interaction_resolved(
        &self,
        interaction_id: impl Into<String>,
        resolved_by_device: impl Into<String>,
    ) {
        let _ = self.tx.send(SessionHubEvent::InteractionResolved {
            session_id: Arc::clone(&self.session_id),
            interaction_id: interaction_id.into(),
            resolved_by_device: resolved_by_device.into(),
        });
    }

    pub fn publish_closed(&self, reason: impl Into<String>) {
        let _ = self.tx.send(SessionHubEvent::SessionClosed {
            session_id: Arc::clone(&self.session_id),
            reason: reason.into(),
        });
    }

    pub fn publish_parked(&self, updated_at_ms: i64) {
        let _ = self.tx.send(SessionHubEvent::SessionParked {
            session_id: Arc::clone(&self.session_id),
            updated_at_ms,
        });
    }

    /// Atomically subscribes to live events and computes whether `(client_epoch, from_seq_exclusive)`
    /// can be caught up from the ring buffer or requires a full snapshot.
    pub fn subscribe_with_cursor(
        &self,
        client_epoch: Option<u64>,
        from_seq_exclusive: Option<u64>,
    ) -> SubscribePlan {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.last_active_at = std::time::Instant::now();
        // Subscribe BEFORE inspecting the ring buffer so zero events can slip between
        // buffered catch-up and live broadcast delivery.
        let rx = self.tx.subscribe();
        let current_seq = state.next_seq.saturating_sub(1);

        let (Some(epoch), Some(from_seq)) = (client_epoch, from_seq_exclusive) else {
            return SubscribePlan::NeedSnapshot {
                epoch: self.epoch,
                current_seq,
                rx,
            };
        };

        if epoch != self.epoch || from_seq > current_seq {
            return SubscribePlan::NeedSnapshot {
                epoch: self.epoch,
                current_seq,
                rx,
            };
        }

        if from_seq == current_seq {
            return SubscribePlan::Replay {
                epoch: self.epoch,
                events: Vec::new(),
                current_seq,
                rx,
            };
        }

        let oldest_retained = state.ring.front().map(|item| item.seq);
        let Some(oldest) = oldest_retained else {
            return SubscribePlan::NeedSnapshot {
                epoch: self.epoch,
                current_seq,
                rx,
            };
        };

        if from_seq.saturating_add(1) < oldest {
            return SubscribePlan::NeedSnapshot {
                epoch: self.epoch,
                current_seq,
                rx,
            };
        }

        let events = state
            .ring
            .iter()
            .filter(|item| item.seq > from_seq)
            .map(|item| SequencedRpcEvent {
                seq: item.seq,
                raw: Arc::clone(&item.raw),
            })
            .collect();

        SubscribePlan::Replay {
            epoch: self.epoch,
            events,
            current_seq,
            rx,
        }
    }

    /// Converts a cached hub `Arc<RawValue>` payload (either native `RpcEventFrame` or legacy
    /// interactive v1 JSON event) into a typed `pi-rpc` v2 [`RpcEventFrame`] preserving `(epoch, seq)`.
    pub fn decode_v2_event_frame(
        session_id: &Arc<str>,
        epoch: u64,
        seq: u64,
        raw: &RawValue,
    ) -> Option<RpcEventFrame> {
        if let Ok(mut frame) = serde_json::from_str::<RpcEventFrame>(raw.get()) {
            frame.session_id = Arc::clone(session_id);
            frame.epoch = epoch;
            frame.seq = seq;
            return Some(frame);
        }
        let val: Value = serde_json::from_str(raw.get()).ok()?;
        let event = v1_raw_json_to_v2_stream_event(&val)?;
        Some(RpcEventFrame {
            session_id: Arc::clone(session_id),
            epoch,
            seq,
            event,
        })
    }
}

fn v1_raw_json_to_v2_stream_event(val: &Value) -> Option<RpcStreamEvent> {
    let kind = val.get("type").and_then(Value::as_str)?;
    let stream_id: Arc<str> = Arc::from("daemon-interactive");
    match kind {
        "agent_start" => Some(RpcStreamEvent::AgentStart {}),
        "agent_end" => Some(RpcStreamEvent::AgentEnd {
            will_retry: val
                .get("willRetry")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            message_count: val
                .get("messageCount")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .or_else(|| val.get("messages").and_then(Value::as_array).map(Vec::len))
                .unwrap_or(0),
        }),
        "agent_settled" => Some(RpcStreamEvent::AgentSettled {
            aborted: val.get("aborted").and_then(Value::as_bool).unwrap_or(false),
        }),
        "turn_start" => Some(RpcStreamEvent::TurnStart {}),
        "turn_end" => Some(RpcStreamEvent::TurnEnd {
            stop_reason: val
                .get("stopReason")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            tool_result_count: val
                .get("toolResultCount")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            message: val.get("message").cloned(),
        }),
        "message_start" => Some(RpcStreamEvent::MessageStart {
            message: val.get("message").cloned().unwrap_or(Value::Null),
        }),
        "message_end" => Some(RpcStreamEvent::MessageEnd {
            message: val.get("message").cloned().unwrap_or(Value::Null),
        }),
        "message_update" => {
            let inner = val.get("assistantMessageEvent")?;
            let sub = inner.get("type").and_then(Value::as_str)?;
            let idx = inner
                .get("contentIndex")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            match sub {
                "start" => Some(RpcStreamEvent::StreamStart { stream_id }),
                "text_start" => Some(RpcStreamEvent::TextStart {
                    stream_id,
                    content_index: idx,
                }),
                "text_delta" => Some(RpcStreamEvent::TextDelta {
                    stream_id,
                    content_index: idx,
                    delta: inner
                        .get("delta")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                }),
                "text_end" => Some(RpcStreamEvent::TextEnd {
                    stream_id,
                    content_index: idx,
                    content: inner
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                }),
                "thinking_start" => Some(RpcStreamEvent::ThinkingStart {
                    stream_id,
                    content_index: idx,
                }),
                "thinking_delta" => Some(RpcStreamEvent::ThinkingDelta {
                    stream_id,
                    content_index: idx,
                    delta: inner
                        .get("delta")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                }),
                "thinking_end" => Some(RpcStreamEvent::ThinkingEnd {
                    stream_id,
                    content_index: idx,
                    content: inner
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                }),
                "toolcall_delta" => Some(RpcStreamEvent::ToolCallDelta {
                    stream_id,
                    content_index: idx,
                    arguments_delta: inner
                        .get("delta")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                }),
                _ => None,
            }
        }
        "tool_execution_start" => Some(RpcStreamEvent::ToolExecutionStart {
            tool_call_id: val
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            tool_name: val
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            args: val.get("args").cloned().unwrap_or(Value::Null),
        }),
        "tool_execution_update" => Some(RpcStreamEvent::ToolExecutionUpdate {
            tool_call_id: val
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            tool_name: val
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            args: val.get("args").cloned().unwrap_or(Value::Null),
            partial_result: val.get("partialResult").cloned().unwrap_or(Value::Null),
        }),
        "tool_execution_end" => Some(RpcStreamEvent::ToolExecutionEnd {
            tool_call_id: val
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            tool_name: val
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            result: val.get("result").cloned().unwrap_or(Value::Null),
            is_error: val.get("isError").and_then(Value::as_bool).unwrap_or(false),
            duration_ms: val.get("durationMs").and_then(Value::as_u64),
        }),
        "queue_update" => Some(RpcStreamEvent::QueueUpdate {
            steering: val
                .get("steering")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
            follow_up: val
                .get("followUp")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
        }),
        "permission_request" => Some(RpcStreamEvent::ApprovalRequested {
            approval: val.clone(),
        }),
        "extension_ui_request" => match val.get("method").and_then(Value::as_str) {
            Some("notify") => Some(RpcStreamEvent::Notice {
                level: val
                    .get("notifyType")
                    .and_then(Value::as_str)
                    .unwrap_or("info")
                    .to_owned(),
                message: val
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
            }),
            Some("setStatus") => Some(RpcStreamEvent::UiRequest {
                request_id: Arc::from("notify"),
                method: "notification".to_owned(),
                payload: serde_json::json!({
                    "type": "status",
                    "key": val.get("statusKey").cloned().unwrap_or(Value::Null),
                    "text": val.get("statusText").cloned().unwrap_or(Value::Null),
                }),
            }),
            Some("setWidget") => Some(RpcStreamEvent::UiRequest {
                request_id: Arc::from("notify"),
                method: "notification".to_owned(),
                payload: serde_json::json!({
                    "type": "widget",
                    "key": val.get("widgetKey").cloned().unwrap_or(Value::Null),
                    "lines": val.get("widgetLines").cloned().unwrap_or_else(|| serde_json::json!([])),
                }),
            }),
            Some("setTitle") => Some(RpcStreamEvent::UiRequest {
                request_id: Arc::from("notify"),
                method: "notification".to_owned(),
                payload: serde_json::json!({
                    "type": "title",
                    "title": val.get("title").cloned().unwrap_or(Value::Null),
                }),
            }),
            Some("set_editor_text") => Some(RpcStreamEvent::UiRequest {
                request_id: Arc::from("notify"),
                method: "notification".to_owned(),
                payload: serde_json::json!({
                    "type": "editorText",
                    "text": val.get("text").cloned().unwrap_or(Value::Null),
                }),
            }),
            other => Some(RpcStreamEvent::UiRequest {
                request_id: Arc::from(val.get("id").and_then(Value::as_str).unwrap_or_default()),
                method: other.unwrap_or("dialog").to_owned(),
                payload: val.clone(),
            }),
        },
        "extension_error" => Some(RpcStreamEvent::ExtensionError {
            extension_path: val
                .get("extensionPath")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            event: val
                .get("event")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            error: val
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        }),
        _ => serde_json::from_value::<RpcStreamEvent>(val.clone()).ok(),
    }
}

pub const DEFAULT_BACKGROUND_HUB_MAX_IDLE: usize = 256;
pub const DEFAULT_BACKGROUND_HUB_IDLE_TTL: std::time::Duration =
    std::time::Duration::from_secs(30 * 60);

/// Shared registry of per-session [`SessionBroadcastHub`] instances for Always-On background
/// sessions across local IPC (`daemon.sock`) and remote gateway (`/v1/ws`), with idle eviction
/// for hubs that currently have zero live subscribers (`receiver_count() == 0`).
pub struct BackgroundHubRegistry {
    hubs: Mutex<std::collections::HashMap<String, Arc<SessionBroadcastHub>>>,
    epoch_counter: std::sync::atomic::AtomicU64,
    max_idle_hubs: usize,
    idle_ttl: std::time::Duration,
}

impl Default for BackgroundHubRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl BackgroundHubRegistry {
    pub fn new() -> Self {
        Self::with_limits(
            DEFAULT_BACKGROUND_HUB_MAX_IDLE,
            DEFAULT_BACKGROUND_HUB_IDLE_TTL,
        )
    }

    pub fn with_limits(max_idle_hubs: usize, idle_ttl: std::time::Duration) -> Self {
        Self {
            hubs: Mutex::new(std::collections::HashMap::new()),
            epoch_counter: std::sync::atomic::AtomicU64::new(1),
            max_idle_hubs: max_idle_hubs.max(1),
            idle_ttl,
        }
    }

    pub fn len(&self) -> usize {
        self.hubs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn hub_for_session(&self, session_id: &str) -> Arc<SessionBroadcastHub> {
        let mut hubs = self
            .hubs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = hubs.get(session_id) {
            return Arc::clone(existing);
        }
        self.evict_idle_locked(&mut hubs, std::time::Instant::now());
        let epoch = self
            .epoch_counter
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let hub = Arc::new(SessionBroadcastHub::new(session_id, epoch));
        hubs.insert(session_id.to_owned(), Arc::clone(&hub));
        hub
    }

    /// Publishes an `RpcStreamEvent` to `session_id`'s hub, returning `(hub, assigned_seq)`.
    pub fn publish_stream_event(
        &self,
        session_id: &str,
        event: RpcStreamEvent,
    ) -> (Arc<SessionBroadcastHub>, u64) {
        let hub = self.hub_for_session(session_id);
        let seq = hub.publish_rpc_v2_event(event);
        (hub, seq)
    }

    /// Publishes `frame` unless it was already stamped and published onto the exact same shared hub.
    pub fn ensure_published(&self, frame: &RpcEventFrame) -> u64 {
        let hub = self.hub_for_session(&frame.session_id);
        if frame.epoch != 0
            && frame.seq != 0
            && hub.epoch() == frame.epoch
            && hub.current_seq() >= frame.seq
        {
            return hub.current_seq();
        }
        hub.publish_rpc_v2_event(frame.event.clone())
    }

    /// Merges any hubs from `other` that are not yet present in `self`.
    pub fn absorb_missing_from(&self, other: &Self) {
        if std::ptr::eq(self, other) {
            return;
        }
        let entries: Vec<(String, Arc<SessionBroadcastHub>)> = other
            .hubs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        if entries.is_empty() {
            return;
        }
        let max_next_epoch = entries
            .iter()
            .map(|(_, hub)| hub.epoch().saturating_add(1))
            .max()
            .unwrap_or(1);
        self.epoch_counter
            .fetch_max(max_next_epoch, std::sync::atomic::Ordering::AcqRel);
        let mut guard = self
            .hubs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (id, hub) in entries {
            guard.entry(id).or_insert(hub);
        }
        self.evict_idle_locked(&mut guard, std::time::Instant::now());
    }

    pub fn evict_idle(&self) -> usize {
        let mut hubs = self
            .hubs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.evict_idle_locked(&mut hubs, std::time::Instant::now())
    }

    fn evict_idle_locked(
        &self,
        hubs: &mut std::collections::HashMap<String, Arc<SessionBroadcastHub>>,
        now: std::time::Instant,
    ) -> usize {
        let before = hubs.len();
        hubs.retain(|_, hub| {
            hub.receiver_count() > 0
                || now.saturating_duration_since(hub.last_active_at()) < self.idle_ttl
        });
        let mut zero_sub: Vec<(String, std::time::Instant)> = hubs
            .iter()
            .filter(|(_, hub)| hub.receiver_count() == 0)
            .map(|(id, hub)| (id.clone(), hub.last_active_at()))
            .collect();
        if zero_sub.len() > self.max_idle_hubs {
            zero_sub.sort_by_key(|(_, active_at)| *active_at);
            let excess = zero_sub.len() - self.max_idle_hubs;
            for (id, _) in zero_sub.into_iter().take(excess) {
                hubs.remove(&id);
            }
        }
        before.saturating_sub(hubs.len())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn replay_returns_exact_delta_and_empty_when_caught_up() {
        let hub = SessionBroadcastHub::with_limits("sess-1", 7, 10, 64 * 1024);
        assert_eq!(hub.publish_rpc_event(json!({"n": 1})), 1);
        assert_eq!(hub.publish_rpc_event(json!({"n": 2})), 2);
        assert_eq!(hub.publish_rpc_event(json!({"n": 3})), 3);

        match hub.subscribe_with_cursor(Some(7), Some(1)) {
            SubscribePlan::Replay {
                epoch,
                events,
                current_seq,
                ..
            } => {
                assert_eq!(epoch, 7);
                assert_eq!(current_seq, 3);
                assert_eq!(events.len(), 2);
                assert_eq!(events[0].seq, 2);
                assert_eq!(events[1].seq, 3);
            }
            SubscribePlan::NeedSnapshot { .. } => panic!("expected replay"),
        }

        match hub.subscribe_with_cursor(Some(7), Some(3)) {
            SubscribePlan::Replay {
                events,
                current_seq,
                ..
            } => {
                assert_eq!(current_seq, 3);
                assert!(events.is_empty());
            }
            SubscribePlan::NeedSnapshot { .. } => panic!("expected empty replay"),
        }
    }

    #[test]
    fn epoch_mismatch_and_ring_overflow_fall_back_to_snapshot() {
        let hub = SessionBroadcastHub::with_limits("sess-1", 4, 3, 64 * 1024);
        for n in 1..=5 {
            hub.publish_rpc_event(json!({"n": n}));
        }

        assert!(matches!(
            hub.subscribe_with_cursor(Some(3), Some(4)),
            SubscribePlan::NeedSnapshot {
                epoch: 4,
                current_seq: 5,
                ..
            }
        ));

        assert!(matches!(
            hub.subscribe_with_cursor(Some(4), Some(1)),
            SubscribePlan::NeedSnapshot {
                epoch: 4,
                current_seq: 5,
                ..
            }
        ));

        match hub.subscribe_with_cursor(Some(4), Some(2)) {
            SubscribePlan::Replay { events, .. } => {
                let seqs: Vec<u64> = events.iter().map(|e| e.seq).collect();
                assert_eq!(seqs, vec![3, 4, 5]);
            }
            SubscribePlan::NeedSnapshot { .. } => panic!("expected replay from seq 2"),
        }
    }

    #[test]
    fn background_hub_registry_evicts_zero_subscriber_idle_hubs_and_dedupes_stamped_frames() {
        let registry = BackgroundHubRegistry::with_limits(2, std::time::Duration::from_secs(60));
        let h1 = registry.hub_for_session("bg-1");
        let _sub_kept = h1.subscribe_with_cursor(None, None);

        let _ = registry.hub_for_session("bg-2");
        let _ = registry.hub_for_session("bg-3");
        let _ = registry.hub_for_session("bg-4");
        // `bg-1` has an active subscriber so it cannot be evicted; among the 3 zero-subscriber hubs,
        // `max_idle_hubs = 2` evicts the oldest zero-subscriber hub.
        registry.evict_idle();
        assert_eq!(registry.len(), 3);

        let (hub, seq) = registry.publish_stream_event("bg-1", RpcStreamEvent::AgentStart {});
        let stamped = RpcEventFrame {
            session_id: Arc::from("bg-1"),
            epoch: hub.epoch(),
            seq,
            event: RpcStreamEvent::AgentStart {},
        };
        assert_eq!(registry.ensure_published(&stamped), seq);
        assert_eq!(hub.current_seq(), 1);
    }

    #[test]
    fn absorb_missing_from_advances_epoch_counter_and_enforces_idle_cap() {
        let source = BackgroundHubRegistry::with_limits(8, std::time::Duration::from_secs(60));
        let h1 = source.hub_for_session("bg-1");
        let h2 = source.hub_for_session("bg-2");
        let h3 = source.hub_for_session("bg-3");
        assert_eq!((h1.epoch(), h2.epoch(), h3.epoch()), (1, 2, 3));

        let target = BackgroundHubRegistry::with_limits(1, std::time::Duration::from_secs(60));
        target.absorb_missing_from(&source);
        assert!(
            target.len() <= 1,
            "absorb_missing_from must enforce max_idle_hubs immediately, got len={}",
            target.len()
        );

        // Recreating an evicted hub on `target` must strictly advance past the absorbed max epoch (3).
        let recreated = target.hub_for_session("bg-1");
        assert!(
            recreated.epoch() > 3,
            "recreated hub after absorb_missing_from must not reuse old epochs <= 3, got {}",
            recreated.epoch()
        );
    }
}
