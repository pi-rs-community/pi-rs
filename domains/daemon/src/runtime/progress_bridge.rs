//! Event-driven per-run `tokio::sync::watch` progress actors with O(1) ring-tail preview.
//!
//! Spawns a lightweight progress actor ONLY while a background run is active — zero timers
//! and zero background wakeups when the daemon is idle.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pi_channel_sdk::{LiveProgressTarget, RunProgressStage, RunProgressView, ThreadKey};
use pi_contract::{
    AbortHandle, AbortSignal, FrameStyle, Presentation, SemanticColor, StatusIcon, ViewBlock,
    ViewLine, ViewSpan, ViewStyle,
};
use pi_core::{ContentBlock, Message, StopReason, StreamEvent};
use pi_daemon_store::PendingApproval;
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use tokio::sync::{mpsc, watch};

use super::EngineSharedState;

const MAX_ASSISTANT_PREVIEW_CHARS: usize = 16_000;
const MAX_RECENT_TOOL_CARDS: usize = 6;
const MAX_THINKING_PREVIEW_CHARS: usize = 400;
const PROGRESS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
const MAX_PROGRESS_CALL_TIMEOUT: Duration = Duration::from_secs(10);
const MIN_PROGRESS_CALL_TIMEOUT: Duration = Duration::from_millis(100);

pub(super) struct AbortOnDrop(pub(super) AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// O(1)-per-char bounded sliding-window character ring avoiding O(N) `chars().count()`
/// rescans and full-string reallocations on every streaming token delta.
#[derive(Debug, Clone)]
struct RingTailText {
    buf: VecDeque<char>,
    max_chars: usize,
    truncated: bool,
}

impl RingTailText {
    fn new(max_chars: usize) -> Self {
        Self {
            buf: VecDeque::with_capacity(max_chars.min(1024)),
            max_chars: max_chars.max(1),
            truncated: false,
        }
    }

    fn clear(&mut self) {
        self.buf.clear();
        self.truncated = false;
    }

    fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn push_str(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        for ch in text.chars() {
            if self.buf.len() == self.max_chars {
                self.buf.pop_front();
                self.truncated = true;
            }
            self.buf.push_back(ch);
        }
    }

    fn to_preview_string(&self, prefix_ellipsis: bool) -> String {
        let mut out = String::with_capacity(self.buf.len() + 3);
        if prefix_ellipsis && self.truncated {
            out.push('…');
        }
        out.extend(self.buf.iter());
        out
    }
}

struct TrackedToolCard {
    tool_call_id: String,
    args_snippet: String,
    card: Presentation,
    running: bool,
}

struct TrackedRunProgress {
    target: LiveProgressTarget,
    started_at: Instant,
    stage: RunProgressStage,
    headline: Option<String>,
    thinking_preview: RingTailText,
    assistant_preview: RingTailText,
    recent_tools: VecDeque<TrackedToolCard>,
    latest_stream_event: Option<StreamEvent>,
    total_tokens: u64,
    interrupt_action_id: Option<String>,
    interrupted: bool,
    last_assistant_error: Option<String>,
    terminal_flushed: bool,
    watch_tx: watch::Sender<Arc<RunProgressSnapshot>>,
    actor_handle: tokio::task::JoinHandle<()>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlushMode {
    Throttled,
    ImmediateUncancellable,
    Terminal,
}

#[derive(Clone)]
struct RunProgressSnapshot {
    view: RunProgressView,
    mode: FlushMode,
    version: u64,
}

impl TrackedRunProgress {
    fn spawn(
        state: &Arc<EngineSharedState>,
        bridge_stop_signal: &AbortSignal,
        session_id: &str,
        thread: ThreadKey,
        run_id: String,
        external_message_id: Option<String>,
    ) -> Self {
        let started_at = Instant::now();
        let target = LiveProgressTarget {
            thread,
            external_message_id,
            run_id,
        };
        let initial_view = RunProgressView {
            stage: RunProgressStage::Starting,
            headline: Some("Starting...".to_owned()),
            assistant_preview: None,
            recent_tool_cards: Vec::new(),
            latest_stream_event: None,
            elapsed_ms: 0,
            total_tokens: 0,
            interrupt_action_id: Some(session_id.to_owned()),
        };
        let initial_snap = Arc::new(RunProgressSnapshot {
            view: initial_view,
            mode: FlushMode::Throttled,
            version: 1,
        });
        let (watch_tx, watch_rx) = watch::channel(initial_snap);
        let actor_handle = tokio::spawn(run_per_run_progress_actor(
            Arc::clone(state),
            target.clone(),
            started_at,
            watch_rx,
            bridge_stop_signal.child(),
        ));

        Self {
            target,
            started_at,
            stage: RunProgressStage::Starting,
            headline: Some("Starting...".to_owned()),
            thinking_preview: RingTailText::new(MAX_THINKING_PREVIEW_CHARS),
            assistant_preview: RingTailText::new(MAX_ASSISTANT_PREVIEW_CHARS),
            recent_tools: VecDeque::new(),
            latest_stream_event: None,
            total_tokens: 0,
            interrupt_action_id: Some(session_id.to_owned()),
            interrupted: false,
            last_assistant_error: None,
            terminal_flushed: false,
            watch_tx,
            actor_handle,
        }
    }

    fn build_view(&self) -> RunProgressView {
        RunProgressView {
            stage: self.stage,
            headline: self.headline.clone(),
            assistant_preview: (!self.assistant_preview.is_empty())
                .then(|| self.assistant_preview.to_preview_string(true)),
            recent_tool_cards: self
                .recent_tools
                .iter()
                .map(|entry| entry.card.clone())
                .collect(),
            latest_stream_event: self.latest_stream_event.clone(),
            elapsed_ms: u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            total_tokens: self.total_tokens,
            interrupt_action_id: self.interrupt_action_id.clone(),
        }
    }

    fn publish_update(&self, mode: FlushMode) {
        let next_version = self.watch_tx.borrow().version.saturating_add(1);
        let snap = Arc::new(RunProgressSnapshot {
            view: self.build_view(),
            mode,
            version: next_version,
        });
        let _ = self.watch_tx.send(snap);
    }

    async fn finish_and_join(mut self, state: &EngineSharedState) {
        if !self.terminal_flushed {
            self.terminal_flushed = true;
            self.publish_update(FlushMode::Terminal);
        }
        // Drop watch_tx so the actor sees channel close after flushing its terminal snapshot.
        drop(self.watch_tx);
        let timeout = progress_call_timeout(state) + Duration::from_millis(250);
        let abort_handle = self.actor_handle.abort_handle();
        if tokio::time::timeout(timeout, self.actor_handle)
            .await
            .is_err()
        {
            abort_handle.abort();
        }
    }
}

async fn run_per_run_progress_actor(
    state: Arc<EngineSharedState>,
    target: LiveProgressTarget,
    started_at: Instant,
    mut watch_rx: watch::Receiver<Arc<RunProgressSnapshot>>,
    stop_signal: AbortSignal,
) {
    let supports_live_progress = state
        .channel_driver
        .capabilities(&target.thread.channel_id)
        .is_some_and(|caps| caps.live_progress);
    if !supports_live_progress {
        // Consume updates without network I/O until sender drops.
        while watch_rx.changed().await.is_ok() {
            if watch_rx.borrow().mode == FlushMode::Terminal {
                break;
            }
        }
        return;
    }

    let period = state
        .options
        .progress_throttle_interval
        .max(Duration::from_millis(10));
    let mut last_flushed_version = 0u64;
    let mut last_flushed_at = Instant::now();
    let mut next_throttle_at: Option<tokio::time::Instant> = None;

    loop {
        let current = watch_rx.borrow_and_update().clone();
        match current.mode {
            FlushMode::Terminal => {
                if current.version != last_flushed_version {
                    flush_terminal_view(&state, &target, &current.view).await;
                }
                return;
            }
            FlushMode::ImmediateUncancellable => {
                if current.version != last_flushed_version {
                    flush_terminal_view(&state, &target, &current.view).await;
                    last_flushed_version = current.version;
                    last_flushed_at = Instant::now();
                    next_throttle_at = None;
                }
                // Remain parked waiting for either a subsequent update or sender drop/shutdown;
                // do NOT emit heartbeat updates while paused awaiting approval.
                tokio::select! {
                    biased;
                    changed = watch_rx.changed() => {
                        if changed.is_err() {
                            let final_snap = watch_rx.borrow().clone();
                            if final_snap.mode != FlushMode::Throttled
                                && final_snap.version != last_flushed_version
                            {
                                flush_terminal_view(&state, &target, &final_snap.view).await;
                            }
                            return;
                        }
                    }
                    () = stop_signal.wait() => {
                        let final_snap = watch_rx.borrow().clone();
                        if final_snap.mode != FlushMode::Throttled
                            && final_snap.version != last_flushed_version
                        {
                            flush_terminal_view(&state, &target, &final_snap.view).await;
                        }
                        return;
                    }
                }
                continue;
            }
            FlushMode::Throttled => {}
        }

        let dirty = current.version != last_flushed_version;
        if dirty && last_flushed_at.elapsed() >= period {
            flush_non_terminal_view(&state, &target, &current.view, stop_signal.child()).await;
            last_flushed_version = current.version;
            last_flushed_at = Instant::now();
            next_throttle_at = None;
        } else if dirty && next_throttle_at.is_none() {
            let remaining = period.saturating_sub(last_flushed_at.elapsed());
            next_throttle_at = Some(tokio::time::Instant::now() + remaining);
        }

        let heartbeat_deadline = tokio::time::Instant::now()
            + PROGRESS_HEARTBEAT_INTERVAL.saturating_sub(last_flushed_at.elapsed());
        let wake_at = match next_throttle_at {
            Some(t) => t.min(heartbeat_deadline),
            None => heartbeat_deadline,
        };

        tokio::select! {
            biased;
            changed = watch_rx.changed() => {
                if changed.is_err() {
                    let final_snap = watch_rx.borrow().clone();
                    if final_snap.mode != FlushMode::Throttled
                        && final_snap.version != last_flushed_version
                    {
                        flush_terminal_view(&state, &target, &final_snap.view).await;
                    }
                    return;
                }
            }
            () = stop_signal.wait() => {
                let final_snap = watch_rx.borrow().clone();
                if final_snap.mode != FlushMode::Throttled
                    && final_snap.version != last_flushed_version
                {
                    flush_terminal_view(&state, &target, &final_snap.view).await;
                }
                return;
            }
            () = tokio::time::sleep_until(wake_at) => {
                next_throttle_at = None;
                let snap = watch_rx.borrow_and_update().clone();
                match snap.mode {
                    FlushMode::Terminal => {
                        if snap.version != last_flushed_version {
                            flush_terminal_view(&state, &target, &snap.view).await;
                        }
                        return;
                    }
                    FlushMode::ImmediateUncancellable => {
                        if snap.version != last_flushed_version {
                            flush_terminal_view(&state, &target, &snap.view).await;
                            last_flushed_version = snap.version;
                            last_flushed_at = Instant::now();
                        }
                    }
                    FlushMode::Throttled => {
                        let mut view = snap.view.clone();
                        view.elapsed_ms = u64::try_from(started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                        flush_non_terminal_view(&state, &target, &view, stop_signal.child()).await;
                        last_flushed_version = snap.version;
                        last_flushed_at = Instant::now();
                    }
                }
            }
        }
    }
}

pub(super) async fn run_live_progress_bridge(
    state: Arc<EngineSharedState>,
    mut live_rx: mpsc::UnboundedReceiver<Arc<RpcEventFrame>>,
    bridge_stop_signal: AbortSignal,
) {
    let mut active_runs: HashMap<String, TrackedRunProgress> = HashMap::new();

    // Pure event-driven select: ZERO timers when no runs are active!
    loop {
        tokio::select! {
            biased;
            () = bridge_stop_signal.wait() => {
                break;
            }
            recv = live_rx.recv() => {
                match recv {
                    Some(frame) => {
                        handle_live_progress_event(&state, &bridge_stop_signal, &mut active_runs, frame).await;
                    }
                    None => break,
                }
            }
        }
    }

    // Drain every remaining queued event losslessly so terminal transitions aren't dropped.
    while let Ok(frame) = live_rx.try_recv() {
        handle_live_progress_event(&state, &bridge_stop_signal, &mut active_runs, frame).await;
    }

    // Close any still-open non-terminal runs on shutdown without clobbering already-flushed
    // `AwaitingApproval` cards.
    for (_, mut run) in active_runs.drain() {
        if run.stage == RunProgressStage::AwaitingApproval && run.terminal_flushed {
            run.finish_and_join(&state).await;
            continue;
        }
        run.stage = RunProgressStage::Interrupted;
        run.headline = Some("Interrupted".to_owned());
        run.interrupt_action_id = None;
        run.terminal_flushed = false;
        run.finish_and_join(&state).await;
    }
}

async fn handle_live_progress_event(
    state: &Arc<EngineSharedState>,
    bridge_stop_signal: &AbortSignal,
    active_runs: &mut HashMap<String, TrackedRunProgress>,
    frame: Arc<RpcEventFrame>,
) {
    let session_id = frame.session_id.as_ref();
    match &frame.event {
        RpcStreamEvent::RunStarted {
            claim_id,
            thread,
            reply_to_message_id,
        } => {
            let parsed_thread = thread
                .as_ref()
                .and_then(|v| serde_json::from_value::<ThreadKey>(v.clone()).ok());
            let Some(target_thread) =
                parsed_thread.or_else(|| state.host.thread_for_session(session_id))
            else {
                return;
            };
            let run_id = claim_id.clone().unwrap_or_else(|| session_id.to_owned());
            if let Some(mut previous) = active_runs.remove(session_id)
                && previous.target.run_id != run_id
                && !(previous.stage == RunProgressStage::AwaitingApproval
                    && previous.terminal_flushed)
            {
                previous.stage = RunProgressStage::Interrupted;
                previous.headline = Some("Interrupted".to_owned());
                previous.interrupt_action_id = None;
                previous.terminal_flushed = false;
                previous.finish_and_join(state).await;
            }
            active_runs.insert(
                session_id.to_owned(),
                TrackedRunProgress::spawn(
                    state,
                    bridge_stop_signal,
                    session_id,
                    target_thread,
                    run_id,
                    reply_to_message_id.clone(),
                ),
            );
        }
        RpcStreamEvent::TextDelta { delta, .. } => {
            let Some(run) =
                ensure_tracked_run(state, bridge_stop_signal, active_runs, session_id, None)
            else {
                return;
            };
            run.thinking_preview.clear();
            run.assistant_preview.push_str(delta);
            run.stage = RunProgressStage::StreamingResponse;
            run.headline = Some("Streaming response...".to_owned());
            run.latest_stream_event = Some(StreamEvent::TextDelta {
                content_index: 0,
                delta: delta.clone(),
            });
            run.terminal_flushed = false;
            run.publish_update(FlushMode::Throttled);
        }
        RpcStreamEvent::ThinkingStart { .. } => {
            let Some(run) =
                ensure_tracked_run(state, bridge_stop_signal, active_runs, session_id, None)
            else {
                return;
            };
            if run.stage == RunProgressStage::AwaitingApproval {
                return;
            }
            run.thinking_preview.clear();
            run.stage = RunProgressStage::Thinking;
            if run.headline.is_none() || run.headline.as_deref() == Some("Starting...") {
                run.headline = Some("Thinking...".to_owned());
            }
            run.publish_update(FlushMode::Throttled);
        }
        RpcStreamEvent::ThinkingDelta { delta, .. } => {
            let Some(run) =
                ensure_tracked_run(state, bridge_stop_signal, active_runs, session_id, None)
            else {
                return;
            };
            if run.stage == RunProgressStage::AwaitingApproval {
                return;
            }
            if delta.is_empty() {
                run.thinking_preview.clear();
                run.stage = RunProgressStage::Thinking;
                if run.headline.is_none() || run.headline.as_deref() == Some("Starting...") {
                    run.headline = Some("Thinking...".to_owned());
                }
            } else {
                run.thinking_preview.push_str(delta);
                run.stage = RunProgressStage::Thinking;
                let snippet =
                    compact_tail_snippet(&run.thinking_preview.to_preview_string(false), 180);
                run.headline = Some(if snippet.is_empty() {
                    "Thinking...".to_owned()
                } else {
                    snippet
                });
                run.latest_stream_event = Some(StreamEvent::ThinkingDelta {
                    content_index: 0,
                    delta: delta.clone(),
                });
            }
            run.publish_update(FlushMode::Throttled);
        }
        RpcStreamEvent::MessageEnd { message } => {
            let Some(run) =
                ensure_tracked_run(state, bridge_stop_signal, active_runs, session_id, None)
            else {
                return;
            };
            if let Ok(Message::Assistant(assistant)) =
                serde_json::from_value::<Message>(message.clone())
            {
                run.total_tokens = run
                    .total_tokens
                    .saturating_add(assistant.usage.total_tokens);
                if assistant.stop_reason == StopReason::Aborted {
                    run.interrupted = true;
                    run.last_assistant_error = None;
                } else if assistant.stop_reason == StopReason::Error {
                    run.interrupted = false;
                    run.last_assistant_error = assistant
                        .error_message
                        .clone()
                        .or_else(|| Some("assistant error".to_owned()));
                } else {
                    run.interrupted = false;
                    run.last_assistant_error = None;
                }
                if run.assistant_preview.is_empty() {
                    let fallback_text: String = assistant
                        .content
                        .iter()
                        .filter_map(|block| match block {
                            ContentBlock::Text(text) => Some(text.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    run.assistant_preview.push_str(&fallback_text);
                }
                run.publish_update(FlushMode::Throttled);
            }
        }
        RpcStreamEvent::ToolExecutionStart {
            tool_call_id,
            tool_name,
            args,
        } => {
            let Some(run) =
                ensure_tracked_run(state, bridge_stop_signal, active_runs, session_id, None)
            else {
                return;
            };
            let args_json = serde_json::to_string(args).unwrap_or_default();
            let args_snippet = compact_snippet(&args_json, 120);
            let card = build_running_tool_card(tool_name, &args_snippet);
            if let Some(existing) = run
                .recent_tools
                .iter_mut()
                .find(|entry| entry.tool_call_id == *tool_call_id)
            {
                existing.args_snippet = args_snippet;
                existing.card = card;
                existing.running = true;
            } else {
                if run.recent_tools.len() >= MAX_RECENT_TOOL_CARDS {
                    run.recent_tools.pop_front();
                }
                run.recent_tools.push_back(TrackedToolCard {
                    tool_call_id: tool_call_id.clone(),
                    args_snippet,
                    card,
                    running: true,
                });
            }
            run.stage = RunProgressStage::ExecutingTools;
            run.headline = Some(format!("Running {tool_name}..."));
            run.terminal_flushed = false;
            run.publish_update(FlushMode::Throttled);
        }
        RpcStreamEvent::ToolExecutionEnd {
            tool_call_id,
            tool_name,
            result,
            is_error,
            ..
        } => {
            let Some(run) =
                ensure_tracked_run(state, bridge_stop_signal, active_runs, session_id, None)
            else {
                return;
            };
            let output_preview = extract_tool_result_preview(result);
            let output_snippet = compact_snippet(&output_preview, 240);
            if let Some(existing) = run
                .recent_tools
                .iter_mut()
                .find(|entry| entry.tool_call_id == *tool_call_id)
            {
                existing.card = build_finished_tool_card(
                    tool_name,
                    &existing.args_snippet,
                    &output_snippet,
                    *is_error,
                );
                existing.running = false;
            } else {
                if run.recent_tools.len() >= MAX_RECENT_TOOL_CARDS {
                    run.recent_tools.pop_front();
                }
                run.recent_tools.push_back(TrackedToolCard {
                    tool_call_id: tool_call_id.clone(),
                    args_snippet: String::new(),
                    card: build_finished_tool_card(tool_name, "", &output_snippet, *is_error),
                    running: false,
                });
            }
            if !run.recent_tools.iter().any(|entry| entry.running) {
                run.stage = RunProgressStage::Thinking;
                run.headline = Some("Thinking...".to_owned());
            }
            run.publish_update(FlushMode::Throttled);
        }
        RpcStreamEvent::ApprovalRequested { approval } => {
            let parsed = serde_json::from_value::<PendingApproval>(approval.clone()).ok();
            let fallback_thread = parsed.as_ref().and_then(|a| a.thread.clone());
            let summary = parsed
                .as_ref()
                .map(|a| a.summary.as_str())
                .or_else(|| approval.get("summary").and_then(serde_json::Value::as_str))
                .unwrap_or("tool execution");
            let Some(run) = ensure_tracked_run(
                state,
                bridge_stop_signal,
                active_runs,
                session_id,
                fallback_thread,
            ) else {
                return;
            };
            run.stage = RunProgressStage::AwaitingApproval;
            run.headline = Some(format!("Awaiting approval: {summary}"));
            run.interrupt_action_id = None;
            run.terminal_flushed = true;
            run.publish_update(FlushMode::ImmediateUncancellable);
        }
        RpcStreamEvent::ApprovalResolved { .. } => {}
        RpcStreamEvent::RunFinished {
            deferred_for_approval,
            error,
            ..
        } => {
            let Some(mut run) = active_runs.remove(session_id) else {
                return;
            };
            if *deferred_for_approval {
                if run.stage == RunProgressStage::AwaitingApproval && run.terminal_flushed {
                    run.finish_and_join(state).await;
                    return;
                }
                run.stage = RunProgressStage::AwaitingApproval;
                if run.headline.is_none() {
                    run.headline = Some("Awaiting approval".to_owned());
                }
            } else if run.interrupted || error.as_deref().is_some_and(is_interrupt_error) {
                run.stage = RunProgressStage::Interrupted;
                run.headline = error.clone().or_else(|| Some("Interrupted".to_owned()));
            } else if let Some(err_msg) = error.clone().or_else(|| run.last_assistant_error.take())
            {
                run.stage = RunProgressStage::Failed;
                run.headline = Some(err_msg);
            } else {
                run.stage = RunProgressStage::Completed;
                run.headline = Some("Completed".to_owned());
            }
            run.interrupt_action_id = None;
            run.terminal_flushed = false;
            run.finish_and_join(state).await;
        }
        _ => {}
    }
}

fn extract_tool_result_preview(result: &serde_json::Value) -> String {
    if let Some(s) = result.as_str() {
        return s.to_owned();
    }
    if let Some(preview) = result
        .get("outputPreview")
        .and_then(serde_json::Value::as_str)
    {
        return preview.to_owned();
    }
    if let Some(blocks) = result.get("content").and_then(serde_json::Value::as_array) {
        let mut preview = String::new();
        for block in blocks {
            if let Some(text) = block.get("text").and_then(serde_json::Value::as_str) {
                if !preview.is_empty() {
                    preview.push('\n');
                }
                preview.push_str(text);
            }
        }
        return preview;
    }
    String::new()
}

fn ensure_tracked_run<'a>(
    state: &Arc<EngineSharedState>,
    bridge_stop_signal: &AbortSignal,
    active_runs: &'a mut HashMap<String, TrackedRunProgress>,
    session_id: &str,
    fallback_thread: Option<ThreadKey>,
) -> Option<&'a mut TrackedRunProgress> {
    if !active_runs.contains_key(session_id) {
        let thread = fallback_thread.or_else(|| state.host.thread_for_session(session_id))?;
        active_runs.insert(
            session_id.to_owned(),
            TrackedRunProgress::spawn(
                state,
                bridge_stop_signal,
                session_id,
                thread,
                session_id.to_owned(),
                None,
            ),
        );
    }
    active_runs.get_mut(session_id)
}

fn progress_call_timeout(state: &EngineSharedState) -> Duration {
    state
        .options
        .channel_drain_timeout
        .min(MAX_PROGRESS_CALL_TIMEOUT)
        .max(MIN_PROGRESS_CALL_TIMEOUT)
}

async fn flush_non_terminal_view(
    state: &EngineSharedState,
    target: &LiveProgressTarget,
    view: &RunProgressView,
    signal: AbortSignal,
) {
    let _ = tokio::time::timeout(
        progress_call_timeout(state),
        state
            .channel_driver
            .update_live_progress(target, view, signal),
    )
    .await;
}

async fn flush_terminal_view(
    state: &EngineSharedState,
    target: &LiveProgressTarget,
    view: &RunProgressView,
) {
    let supports_live_progress = state
        .channel_driver
        .capabilities(&target.thread.channel_id)
        .is_some_and(|caps| caps.live_progress);
    if !supports_live_progress {
        return;
    }
    let (call_abort, call_signal) = AbortHandle::new();
    if tokio::time::timeout(
        progress_call_timeout(state),
        state
            .channel_driver
            .update_live_progress(target, view, call_signal),
    )
    .await
    .is_err()
    {
        call_abort.abort();
    }
}

fn is_interrupt_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("interrupted")
        || lower.contains("aborted")
        || lower.contains("cancelled")
        || lower.contains("canceled")
}

fn compact_snippet(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    let mut chars = trimmed.chars();
    for _ in 0..max_chars {
        match chars.next() {
            Some(c) => out.push(c),
            None => return out,
        }
    }
    if chars.next().is_some() {
        out.push('…');
    }
    out
}

fn compact_tail_snippet(raw: &str, max_chars: usize) -> String {
    let normalized = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        return String::new();
    }
    let count = normalized.chars().count();
    if count <= max_chars {
        normalized
    } else {
        let skip = count - max_chars;
        if let Some((byte_idx, _)) = normalized.char_indices().nth(skip) {
            format!("…{}", &normalized[byte_idx..])
        } else {
            normalized
        }
    }
}

fn build_tool_header(tool_name: &str, args_snippet: &str) -> ViewLine {
    let mut spans = vec![ViewSpan::styled(
        tool_name,
        ViewStyle::semantic(SemanticColor::ToolTitle).bold(),
    )];
    if !args_snippet.is_empty() {
        spans.push(ViewSpan::styled(
            format!(" {args_snippet}"),
            ViewStyle::semantic(SemanticColor::Muted),
        ));
    }
    ViewLine::new(spans)
}

fn build_running_tool_card(tool_name: &str, args_snippet: &str) -> Presentation {
    Presentation {
        frame: FrameStyle::Plain,
        icon: Some(StatusIcon::spinner(ViewStyle::semantic(
            SemanticColor::Accent,
        ))),
        header: build_tool_header(tool_name, args_snippet),
        body: Vec::new(),
        footer: None,
        collapsible: true,
    }
}

fn build_finished_tool_card(
    tool_name: &str,
    args_snippet: &str,
    output_snippet: &str,
    is_error: bool,
) -> Presentation {
    let icon = if is_error {
        StatusIcon::symbol("✗", ViewStyle::semantic(SemanticColor::Error))
    } else {
        StatusIcon::symbol("✓", ViewStyle::semantic(SemanticColor::Success))
    };
    let body = if output_snippet.is_empty() {
        Vec::new()
    } else {
        vec![ViewBlock::Paragraph {
            text: output_snippet.to_owned(),
            style: ViewStyle::semantic(if is_error {
                SemanticColor::Error
            } else {
                SemanticColor::ToolOutput
            }),
            max_lines: Some(3),
            tail: false,
        }]
    };
    Presentation {
        frame: FrameStyle::Plain,
        icon: Some(icon),
        header: build_tool_header(tool_name, args_snippet),
        body,
        footer: None,
        collapsible: true,
    }
}
