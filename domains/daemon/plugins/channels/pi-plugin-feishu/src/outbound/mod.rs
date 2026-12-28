mod cardkit;
mod delivery;
mod progress;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use pi_channel_sdk::{
    ChannelDeliveryError, ChannelLogLevel, ChannelLogSink, LiveProgressTarget, RunProgressView,
    ThreadKey,
};
use pi_contract::AbortSignal;
use tokio::sync::Mutex as AsyncMutex;

use crate::FeishuOptions;
use crate::attachments::FeishuAttachmentStore;
use crate::auth::{FeishuApiError, FeishuAuthClient};
use crate::cards::{EmbeddedCardImage, is_terminal_progress_stage};
use crate::inbound::FeishuInboundRouter;

/// Minimum non-terminal update interval when running in `PATCH /im/v1/messages/:id` mode
/// (Feishu enforces 5 QPS per message on message PATCH).
const PATCH_MIN_THROTTLE_MS: u64 = 1_000;
/// Bounded uncancelled timeout for best-effort `streaming_mode: false` cleanup calls.
const STREAMING_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Total bounded budget for closing all active CardKit streaming cards during channel shutdown/reload
/// so cleanup fits cleanly inside `DaemonEngineOptions::channel_drain_timeout` (5s default).
const SHUTDOWN_STREAMING_CLOSE_BUDGET: Duration = Duration::from_millis(3_500);
/// Maximum number of recently retired `run_id` tombstones retained per thread to prevent late
/// in-flight `update_live_progress` calls from spawning a duplicate card after `DirectReply`.
const MAX_RETIRED_RUN_IDS_PER_THREAD: usize = 16;
/// Maximum window during which a `Completed` progress card may be replaced in-place by an
/// arriving `DirectReply` (prevents silent-run cards from being overwritten hours later).
const COMPLETED_SLOT_REUSE_TTL: Duration = Duration::from_secs(30);
/// Opportunistic cleanup watermark for idle per-thread slot entries.
const MAX_CACHED_THREAD_SLOTS: usize = 1_024;

/// Feishu permission/scope error codes indicating missing `cardkit:card:write` capability.
const CARDKIT_PERMISSION_CODES: &[i64] = &[
    99_991_672, // Missing app scope (e.g. cardkit:card:write)
    99_991_671, // No permission / scope mismatch
    99_991_679, // Unauthorized scope
];
/// Feishu `/im/v1/messages/:id/reply` error codes indicating `reply_in_thread: true` is
/// unsupported for this chat/message; retry once with `reply_in_thread: false`.
const REPLY_IN_THREAD_UNSUPPORTED_CODES: &[i64] = &[230_071, 230_072];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveCardMode {
    CardKit,
    Patch,
}

struct ActiveProgressCard {
    run_id: String,
    mode: ActiveCardMode,
    card_id: Option<String>,
    message_id: String,
    sequence: i32,
    streaming_closed: bool,
    completed: bool,
    last_status_md: String,
    last_body_md: String,
    last_update_at: Instant,
}

impl ActiveProgressCard {
    fn next_sequence(&mut self) -> i32 {
        self.sequence = self.sequence.saturating_add(1);
        self.sequence
    }

    fn is_expired_completed(&self, ttl: Duration) -> bool {
        self.completed && self.last_update_at.elapsed() > ttl
    }
}

#[derive(Default)]
struct ThreadProgressSlot {
    active: Option<ActiveProgressCard>,
    retired_run_ids: VecDeque<String>,
}

impl ThreadProgressSlot {
    fn is_run_retired(&self, run_id: &str) -> bool {
        self.retired_run_ids.iter().any(|id| id == run_id)
    }

    fn record_retired_run(&mut self, run_id: String) {
        if self.is_run_retired(&run_id) {
            return;
        }
        if self.retired_run_ids.len() >= MAX_RETIRED_RUN_IDS_PER_THREAD {
            self.retired_run_ids.pop_front();
        }
        self.retired_run_ids.push_back(run_id);
    }
}

enum MessageDestination<'a> {
    ReplyInThread(&'a str),
    Chat(&'a str),
}

struct OutboundShared {
    options: FeishuOptions,
    auth: FeishuAuthClient,
    attachments: FeishuAttachmentStore,
    inbound: FeishuInboundRouter,
    fallback_to_patch: AtomicBool,
    log_sink: StdRwLock<Option<Arc<dyn ChannelLogSink>>>,
    thread_slots: StdMutex<HashMap<ThreadKey, Arc<AsyncMutex<ThreadProgressSlot>>>>,
    #[cfg(test)]
    completed_slot_ttl: StdMutex<Duration>,
}

/// Handles Feishu outbound card/file delivery and CardKit v1 (+ PATCH auto-fallback) streaming updates.
#[derive(Clone)]
pub(crate) struct FeishuOutbound {
    shared: Arc<OutboundShared>,
}

impl FeishuOutbound {
    pub(crate) fn new(
        options: FeishuOptions,
        auth: FeishuAuthClient,
        attachments: FeishuAttachmentStore,
        inbound: FeishuInboundRouter,
    ) -> Self {
        Self {
            shared: Arc::new(OutboundShared {
                options,
                auth,
                attachments,
                inbound,
                fallback_to_patch: AtomicBool::new(false),
                log_sink: StdRwLock::new(None),
                thread_slots: StdMutex::new(HashMap::new()),
                #[cfg(test)]
                completed_slot_ttl: StdMutex::new(COMPLETED_SLOT_REUSE_TTL),
            }),
        }
    }

    pub(crate) fn set_log_sink(&self, sink: Option<Arc<dyn ChannelLogSink>>) {
        let mut guard = self
            .shared
            .log_sink
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = sink;
    }

    fn log_event(&self, level: ChannelLogLevel, message: &str) {
        let sink = self
            .shared
            .log_sink
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(sink) = sink {
            let redacted = self.shared.auth.redact_text(message, None);
            sink.log(level, "feishu.outbound", &redacted);
        }
    }

    fn map_api_error(&self, operation: &str, err: &FeishuApiError) -> ChannelDeliveryError {
        let delivery_err = err.to_delivery_error();
        if err.is_rate_limited() {
            self.log_event(
                ChannelLogLevel::Warn,
                &format!(
                    "{operation}: rate-limited retry (code={:?}, status={:?}, retry_after_ms={:?}): {err}",
                    err.api_code(),
                    err.http_status(),
                    err.retry_after_ms(),
                ),
            );
        } else {
            match &delivery_err {
                ChannelDeliveryError::Permanent { .. } => {
                    self.log_event(
                        ChannelLogLevel::Error,
                        &format!(
                            "{operation}: permanent error (code={:?}, status={:?}): {err}",
                            err.api_code(),
                            err.http_status(),
                        ),
                    );
                }
                ChannelDeliveryError::Retryable { retry_after_ms, .. } => {
                    self.log_event(
                        ChannelLogLevel::Warn,
                        &format!(
                            "{operation}: retryable error (code={:?}, status={:?}, retry_after_ms={retry_after_ms:?}): {err}",
                            err.api_code(),
                            err.http_status(),
                        ),
                    );
                }
                ChannelDeliveryError::Aborted | ChannelDeliveryError::UnknownChannel { .. } => {}
            }
        }
        delivery_err
    }

    fn log_delivery_error(&self, operation: &str, err: &ChannelDeliveryError) {
        match err {
            ChannelDeliveryError::Permanent { message } => {
                self.log_event(
                    ChannelLogLevel::Error,
                    &format!("{operation}: permanent error: {message}"),
                );
            }
            ChannelDeliveryError::Retryable {
                message,
                retry_after_ms,
            } => {
                self.log_event(
                    ChannelLogLevel::Warn,
                    &format!(
                        "{operation}: retryable error (retry_after_ms={retry_after_ms:?}): {message}"
                    ),
                );
            }
            ChannelDeliveryError::Aborted | ChannelDeliveryError::UnknownChannel { .. } => {}
        }
    }

    /// Best-effort closes `streaming_mode: false` on all open CardKit progress cards across threads
    /// within a bounded total budget (leaving `slot.active` intact so an in-flight `DirectReply`
    /// drain can still replace the card in-place). Zero HTTP calls when idle.
    pub(crate) async fn close_all_active_streaming_cards(&self) {
        let slots: Vec<Arc<AsyncMutex<ThreadProgressSlot>>> = {
            let guard = self
                .shared
                .thread_slots
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.values().cloned().collect()
        };
        if slots.is_empty() {
            return;
        }

        let deadline = Instant::now() + SHUTDOWN_STREAMING_CLOSE_BUDGET;
        for slot_arc in slots {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            if remaining.is_zero() {
                break;
            }
            let Ok(mut slot) = tokio::time::timeout(remaining, slot_arc.lock()).await else {
                break;
            };
            let Some(active) = slot.active.as_mut() else {
                continue;
            };
            if active.mode != ActiveCardMode::CardKit || active.streaming_closed {
                continue;
            }
            let Some(card_id) = active.card_id.clone() else {
                continue;
            };
            let Some(call_remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            if call_remaining.is_zero() {
                break;
            }
            let close_seq = active.next_sequence();
            if self
                .cardkit_close_streaming_mode_with_timeout(
                    &card_id,
                    close_seq,
                    call_remaining.min(STREAMING_CLOSE_TIMEOUT),
                )
                .await
                .is_ok()
            {
                active.streaming_closed = true;
            }
        }
    }

    fn completed_slot_reuse_ttl(&self) -> Duration {
        #[cfg(test)]
        {
            *self
                .shared
                .completed_slot_ttl
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        }
        #[cfg(not(test))]
        {
            COMPLETED_SLOT_REUSE_TTL
        }
    }

    #[cfg(test)]
    fn set_completed_slot_ttl_for_test(&self, ttl: Duration) {
        *self
            .shared
            .completed_slot_ttl
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = ttl;
    }

    /// Updates (or initializes / finalizes) an in-place live progress card for `target.thread`.
    pub(crate) async fn update_live_progress(
        &self,
        target: &LiveProgressTarget,
        snapshot: &RunProgressView,
        signal: AbortSignal,
    ) -> Result<(), ChannelDeliveryError> {
        let is_terminal = is_terminal_progress_stage(snapshot.stage);
        if !is_terminal && signal.is_aborted() {
            return Err(ChannelDeliveryError::Aborted);
        }

        let slot_arc = self.thread_slot(&target.thread);
        let result = {
            let mut slot = slot_arc.lock().await;
            if is_terminal {
                self.handle_terminal_progress(&mut slot, target, snapshot, &signal)
                    .await
            } else {
                self.handle_non_terminal_progress(&mut slot, target, snapshot, &signal)
                    .await
            }
        };
        drop(slot_arc);
        self.prune_idle_slots_if_needed();
        result
    }
}

#[cfg(test)]
#[path = "../../tests/unit/outbound_tests.rs"]
mod tests;
