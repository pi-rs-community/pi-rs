//! Unified interactive `pi attach` TUI loop driven over [`SessionPort`] (JSON-RPC 2.0).
//!
//! Replaces the duplicated 3,205-line `apps/pi-cli/src/modes/attach.rs` by hydrating and
//! rendering the exact same [`App`], Markdown/Tidy/Starline registries, Theme, Composer,
//! Approval modal, and `/resume` session picker used by local interactive sessions.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEventKind};
use pi_contract::FrozenRegistries;
use pi_core::{ContentBlock, Message, ToolCallId, Usage};
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use pi_tui_sdk::{TuiFrozenRegistriesExt, TuiLifecycleEvent};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::layout::Rect;
use serde_json::{Value, json};

use crate::model::state::App;
use crate::model::transcript::{
    AssistantSegment, ToolState, TranscriptItem, TranscriptItemMeta, TranscriptStore,
};
use crate::platform::input::InputStream;
use crate::platform::terminal::{RgbColor, TerminalSession, UiPalette};
use crate::ports::{
    ApprovalDecisionInput, LocalSessionPort, RemoteSessionSnapshot, SessionPort, SessionSummary,
    SessionTakeoverTarget,
};
use crate::ui::view::draw_with_areas_and_cursor_mode_into_surface;
use crate::{ACTIVITY_ANIMATION_INTERVAL, MIN_FRAME_INTERVAL};

/// Terminal outcome of an attached TUI session (`pi attach`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachExit {
    /// Cleanly detached from the remote daemon/gateway session without interrupting it.
    Detached,
    /// Released the remote session lease and handed off to a local interactive resume.
    Takeover(SessionTakeoverTarget),
}

/// Tracks the highest applied `(epoch, seq)` for an attached session so replayed or
/// duplicate frames are dropped and `SnapshotResync` resets cleanly.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttachSeqTracker {
    pub epoch: u64,
    pub last_seq: u64,
}

impl AttachSeqTracker {
    pub fn new(epoch: u64, last_seq: u64) -> Self {
        Self { epoch, last_seq }
    }

    /// Returns `true` when `frame` is strictly newer than the last applied sequence (or
    /// unsequenced `seq == 0`), updating the cursor in place.
    pub fn accept(&mut self, epoch: u64, seq: u64) -> bool {
        if seq == 0 {
            if epoch > self.epoch {
                self.epoch = epoch;
            }
            return true;
        }
        if epoch > self.epoch {
            self.epoch = epoch;
            self.last_seq = seq;
            return true;
        }
        if epoch < self.epoch || seq <= self.last_seq {
            return false;
        }
        self.last_seq = seq;
        true
    }
}

#[derive(Debug, Clone)]
struct AttachResumePicker {
    sessions: Vec<SessionSummary>,
    selected: usize,
}

#[derive(Debug, Clone, Default)]
enum ApprovalInputState {
    #[default]
    Idle,
    ReviseDraft {
        approval_id: String,
        draft: String,
    },
}

/// Hydrates a standard [`App`] from a [`RemoteSessionSnapshot`] so rendering, themes,
/// Markdown, Tidy, and Starline produce output identical to a local [`pi_session::Session`].
pub fn app_from_remote_snapshot(
    snapshot: &RemoteSessionSnapshot,
    registries: Option<&Arc<FrozenRegistries>>,
    palette: UiPalette,
) -> App {
    let mut app = App::for_test();
    app.session.provider = snapshot.provider.clone();
    app.session.model = snapshot.model.clone();
    app.session.thinking = snapshot.thinking.clone();
    app.session.cwd = snapshot.cwd.display().to_string();
    app.session.active_workspace_preset = snapshot.workspace_preset.clone();
    app.session.git_branch = snapshot
        .branch
        .clone()
        .or_else(|| pi_tui_kit::detect_git_branch(&snapshot.cwd));
    app.session.session_name = snapshot.session_name.clone();
    app.session.is_running = snapshot.is_running;
    app.session.epoch = snapshot.epoch;

    // Populate domain workspace metadata on `runtime_env` so `TuiLayoutEnv::cwd()` and
    // Starline pills resolve the exact attached cwd and workspace preset.
    let mut ws_meta = json!({
        "executionDir": snapshot.cwd.display().to_string(),
    });
    if let Some(ref preset) = snapshot.workspace_preset {
        ws_meta["preset"] = json!(preset);
    }
    if let Ok(env) = pi_core::Environment::default().with_metadata("pi-rs.workspace", &ws_meta) {
        app.session.runtime_env = env;
    }

    app.viewport.appearance.set(palette.terminal_appearance);
    app.viewport
        .has_terminal_background
        .set(palette.has_background());
    app.viewport.terminal_colors.set(palette.terminal_colors);
    if let Some(regs) = registries {
        app.host.presenters = regs.presenters();
        app.host.tui_registry = regs.tui_registry();
    }

    let mut items = Vec::new();
    let mut total_usage = Usage::default();
    let mut last_context_tokens: Option<u64> = None;
    for msg in &snapshot.messages {
        if let Message::Assistant(assistant) = msg {
            accumulate_usage(&mut total_usage, &assistant.usage);
            if assistant.usage.total_tokens > 0 {
                last_context_tokens = Some(assistant.usage.total_tokens);
            }
        }
        push_message_to_transcript(&mut items, msg);
    }
    app.session.session_usage = total_usage;
    app.session.context_tokens = last_context_tokens;
    app.transcript.items = TranscriptStore::from_vec(items);
    app
}

fn accumulate_usage(dst: &mut Usage, src: &Usage) {
    dst.input = dst.input.saturating_add(src.input);
    dst.output = dst.output.saturating_add(src.output);
    dst.cache_read = dst.cache_read.saturating_add(src.cache_read);
    dst.cache_write = dst.cache_write.saturating_add(src.cache_write);
    dst.total_tokens = dst.total_tokens.saturating_add(src.total_tokens);
    dst.cost.input += src.cost.input;
    dst.cost.output += src.cost.output;
    dst.cost.cache_read += src.cost.cache_read;
    dst.cost.cache_write += src.cost.cache_write;
    dst.cost.total += src.cost.total;
}

fn push_message_to_transcript(items: &mut Vec<TranscriptItem>, message: &Message) {
    match message {
        Message::User(user) => {
            let text = user
                .display_text
                .as_deref()
                .map(ToString::to_string)
                .unwrap_or_else(|| {
                    user.content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                });
            items.push(TranscriptItem::User(text));
        }
        Message::Assistant(assistant) => {
            let mut text = String::new();
            let mut thinking = String::new();
            let mut segments = Vec::new();
            let mut tool_calls = Vec::new();
            for block in &assistant.content {
                match block {
                    ContentBlock::Text(t) => {
                        text.push_str(&t.text);
                        segments.push(AssistantSegment::Text(t.text.clone()));
                    }
                    ContentBlock::Thinking(t) => {
                        thinking.push_str(&t.thinking);
                        segments.push(AssistantSegment::Thinking(t.thinking.clone()));
                    }
                    ContentBlock::ToolCall(call) => {
                        tool_calls.push((
                            call.id.clone(),
                            call.name.clone(),
                            call.arguments.get().to_string(),
                        ));
                    }
                    _ => {}
                }
            }
            if !text.is_empty()
                || !thinking.is_empty()
                || assistant.error_message.is_some()
                || tool_calls.is_empty()
            {
                items.push(TranscriptItem::Assistant {
                    text,
                    thinking,
                    segments,
                    streaming: false,
                    error: assistant.error_message.clone(),
                });
            }
            for (id, name, args) in tool_calls {
                items.push(TranscriptItem::Tool {
                    id,
                    name,
                    detail: None,
                    input: Some(args),
                    output: None,
                    render_result: None,
                    state: ToolState::Pending,
                });
            }
        }
        Message::ToolResult(tr) => {
            let out_text = tr
                .content
                .iter()
                .filter_map(|b| match b {
                    ContentBlock::Text(t) => Some(t.text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            let render_val = serde_json::to_value(tr).ok();
            let state = if tr.is_error {
                ToolState::Failed(out_text.clone())
            } else {
                ToolState::Succeeded
            };
            if let Some(TranscriptItem::Tool {
                output,
                render_result,
                state: slot_state,
                ..
            }) = items.iter_mut().rev().find(
                |item| matches!(item, TranscriptItem::Tool { id, .. } if id == &tr.tool_call_id),
            ) {
                *output = Some(out_text);
                *render_result = render_val;
                *slot_state = state;
            } else {
                items.push(TranscriptItem::Tool {
                    id: tr.tool_call_id.clone(),
                    name: tr.tool_name.clone(),
                    detail: None,
                    input: None,
                    output: Some(out_text),
                    render_result: render_val,
                    state,
                });
            }
        }
        Message::System(_) | Message::Custom(_) => {}
    }
}

/// Applies one multiplexed `pi-rpc` v2 [`RpcEventFrame`] with `(epoch, seq)` deduplication
/// and full `SnapshotResync` re-hydration support.
pub fn apply_rpc_event_frame_tracked(
    app: &mut App,
    tracker: &mut AttachSeqTracker,
    frame: &RpcEventFrame,
    registries: Option<&Arc<FrozenRegistries>>,
    palette: UiPalette,
) -> bool {
    if let RpcStreamEvent::SnapshotResync { snapshot } = &frame.event {
        tracker.epoch = frame.epoch;
        tracker.last_seq = frame.seq;
        let parsed = crate::ports::parse_remote_snapshot_public(
            frame.session_id.as_ref(),
            frame.epoch,
            frame.seq,
            snapshot,
        );
        let agent_dir = app.host.agent_dir.clone();
        let fullscreen = app.viewport.fullscreen;
        *app = app_from_remote_snapshot(&parsed, registries, palette);
        app.host.agent_dir = agent_dir;
        app.viewport.fullscreen = fullscreen;
        app.status = "Resynced from remote snapshot".to_string();
        return true;
    }
    if !tracker.accept(frame.epoch, frame.seq) {
        return false;
    }
    apply_rpc_event_frame(app, frame);
    true
}

/// Applies one multiplexed `pi-rpc` v2 [`RpcEventFrame`] directly onto [`App`].
pub fn apply_rpc_event_frame(app: &mut App, frame: &RpcEventFrame) {
    let now_ms = chrono::Utc::now().timestamp_millis();
    if frame.epoch > 0 {
        app.session.epoch = frame.epoch;
    }
    match &frame.event {
        RpcStreamEvent::AgentStart {} | RpcStreamEvent::RunStarted { .. } => {
            app.session.is_running = true;
            app.transcript.working_started_at = Some(Instant::now());
            app.status = "Running...".to_string();
        }
        RpcStreamEvent::AgentEnd { will_retry, .. } => {
            if !will_retry {
                app.session.is_running = false;
                app.transcript.working_started_at = None;
                if let Some(idx) = app.transcript.streaming_assistant.take()
                    && let Some(TranscriptItem::Assistant { streaming, .. }) =
                        app.transcript.items.get_mut(idx)
                {
                    *streaming = false;
                }
                app.status.clear();
            }
        }
        RpcStreamEvent::AgentSettled { aborted } => {
            app.session.is_running = false;
            app.transcript.working_started_at = None;
            if let Some(idx) = app.transcript.streaming_assistant.take()
                && let Some(TranscriptItem::Assistant { streaming, .. }) =
                    app.transcript.items.get_mut(idx)
            {
                *streaming = false;
            }
            app.status = if *aborted {
                "Aborted".to_string()
            } else {
                String::new()
            };
            let _ = app.host.tui_registry.dispatch_tui_event(
                TuiLifecycleEvent::AgentSettled {
                    aborted: *aborted,
                    run_id: None,
                    run: None,
                    entries: &[],
                },
                now_ms,
            );
        }
        RpcStreamEvent::RunFinished { error, .. } => {
            app.session.is_running = false;
            app.transcript.working_started_at = None;
            if let Some(err) = error {
                app.status = format!("Run failed: {err}");
            }
            let _ = app.host.tui_registry.dispatch_tui_event(
                TuiLifecycleEvent::AgentSettled {
                    aborted: false,
                    run_id: None,
                    run: None,
                    entries: &[],
                },
                now_ms,
            );
        }
        RpcStreamEvent::TextDelta { delta, .. } => {
            let idx = ensure_streaming_assistant(app);
            if let Some(TranscriptItem::Assistant { text, segments, .. }) =
                app.transcript.items.get_mut(idx)
            {
                text.push_str(delta);
                if let Some(AssistantSegment::Text(last)) = segments.last_mut() {
                    last.push_str(delta);
                } else {
                    segments.push(AssistantSegment::Text(delta.clone()));
                }
            }
        }
        RpcStreamEvent::ThinkingDelta { delta, .. } => {
            let idx = ensure_streaming_assistant(app);
            if let Some(TranscriptItem::Assistant {
                thinking, segments, ..
            }) = app.transcript.items.get_mut(idx)
            {
                thinking.push_str(delta);
                if let Some(AssistantSegment::Thinking(last)) = segments.last_mut() {
                    last.push_str(delta);
                } else {
                    segments.push(AssistantSegment::Thinking(delta.clone()));
                }
            }
        }
        RpcStreamEvent::ToolExecutionStart {
            tool_call_id,
            tool_name,
            args,
        } => {
            let call_id = ToolCallId::new(tool_call_id.clone());
            let args_json = serde_json::to_string(args).ok();
            let existing = (0..app.transcript.items.len()).rev().find(|&i| {
                matches!(
                    app.transcript.items.get(i),
                    Some(TranscriptItem::Tool { id, .. }) if id == &call_id
                )
            });
            if let Some(idx) = existing {
                if let Some(TranscriptItem::Tool { input, state, .. }) =
                    app.transcript.items.get_mut(idx)
                {
                    if args_json.is_some() {
                        *input = args_json;
                    }
                    *state = ToolState::Running;
                }
            } else {
                let idx = app.transcript.items.len();
                app.transcript.items.push(TranscriptItem::Tool {
                    id: call_id.clone(),
                    name: tool_name.clone(),
                    detail: None,
                    input: args_json,
                    output: None,
                    render_result: None,
                    state: ToolState::Running,
                });
                app.transcript.meta.insert(
                    idx,
                    TranscriptItemMeta {
                        tool_started_at_ms: Some(now_ms),
                        ..Default::default()
                    },
                );
            }
            app.transcript
                .tool_started_at
                .insert(call_id, Instant::now());
        }
        RpcStreamEvent::ToolExecutionEnd {
            tool_call_id,
            tool_name,
            result,
            is_error,
            duration_ms,
        } => {
            let call_id = ToolCallId::new(tool_call_id.clone());
            app.transcript.tool_started_at.remove(&call_id);
            let out_text = extract_rpc_tool_text(result);
            let new_state = if *is_error {
                ToolState::Failed(out_text.clone())
            } else {
                ToolState::Succeeded
            };
            let existing = (0..app.transcript.items.len()).rev().find(|&i| {
                matches!(
                    app.transcript.items.get(i),
                    Some(TranscriptItem::Tool { id, .. }) if id == &call_id
                )
            });
            if let Some(idx) = existing {
                if let Some(TranscriptItem::Tool {
                    output,
                    render_result,
                    state,
                    ..
                }) = app.transcript.items.get_mut(idx)
                {
                    *output = Some(out_text);
                    *render_result = Some(result.clone());
                    *state = new_state;
                }
                if let Some(ms) = duration_ms {
                    let mut meta = app.transcript.meta.get(&idx).cloned().unwrap_or_default();
                    meta.duration_ms = Some(*ms);
                    app.transcript.meta.insert(idx, meta);
                }
            } else {
                let idx = app.transcript.items.len();
                app.transcript.items.push(TranscriptItem::Tool {
                    id: call_id,
                    name: tool_name.clone(),
                    detail: None,
                    input: None,
                    output: Some(out_text),
                    render_result: Some(result.clone()),
                    state: new_state,
                });
                if let Some(ms) = duration_ms {
                    app.transcript.meta.insert(
                        idx,
                        TranscriptItemMeta {
                            duration_ms: Some(*ms),
                            ..Default::default()
                        },
                    );
                }
            }
        }
        RpcStreamEvent::MessageEnd { message } => {
            if let Ok(parsed) = serde_json::from_value::<Message>(message.clone()) {
                match parsed {
                    Message::User(_) => {
                        let mut tmp = Vec::new();
                        push_message_to_transcript(&mut tmp, &parsed);
                        for item in tmp {
                            app.transcript.items.push(item);
                        }
                    }
                    Message::Assistant(assistant)
                        if assistant.usage.total_tokens > 0 || assistant.usage.cost.total > 0.0 =>
                    {
                        accumulate_usage(&mut app.session.session_usage, &assistant.usage);
                        if assistant.usage.total_tokens > 0 {
                            app.session.context_tokens = Some(assistant.usage.total_tokens);
                        }
                        let _ = app.host.tui_registry.dispatch_tui_event(
                            TuiLifecycleEvent::UsageRecorded(&assistant.usage),
                            now_ms,
                        );
                    }
                    _ => {}
                }
            }
        }
        RpcStreamEvent::QueueUpdate {
            steering,
            follow_up,
        } => {
            app.session.queue.steering = steering.clone();
            app.session.queue.follow_up = follow_up.clone();
        }
        RpcStreamEvent::SessionInfoChanged { name } => {
            app.session.session_name = name.clone();
        }
        RpcStreamEvent::ThinkingLevelChanged { level } => {
            let core_level: pi_core::ThinkingLevel = (*level).into();
            app.session.thinking = core_level.as_str().to_string();
        }
        RpcStreamEvent::Notice { message, .. } => {
            app.transcript
                .items
                .push(TranscriptItem::Notice(message.clone()));
        }
        RpcStreamEvent::ApprovalRequested { approval } => {
            let summary = approval
                .get("summary")
                .or_else(|| approval.get("toolName"))
                .and_then(Value::as_str)
                .unwrap_or("tool call");
            let id = approval
                .get("approvalId")
                .or_else(|| approval.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("");
            app.status = format!(
                "Approval [{id}]: {summary} (a=allow, s=session, w=always, e=revise, d=dismiss, r=reject)"
            );
        }
        RpcStreamEvent::ApprovalResolved { .. } => {
            app.status = "Approval resolved".to_string();
        }
        _ => {}
    }
    app.host.transcript_ui_revision = app.host.transcript_ui_revision.wrapping_add(1);
}

fn ensure_streaming_assistant(app: &mut App) -> usize {
    if let Some(idx) = app.transcript.streaming_assistant
        && matches!(
            app.transcript.items.get(idx),
            Some(TranscriptItem::Assistant { .. })
        )
    {
        return idx;
    }
    let idx = app.transcript.items.len();
    app.transcript.items.push(TranscriptItem::Assistant {
        text: String::new(),
        thinking: String::new(),
        segments: Vec::new(),
        streaming: true,
        error: None,
    });
    app.transcript.streaming_assistant = Some(idx);
    idx
}

fn extract_rpc_tool_text(result: &Value) -> String {
    if let Some(blocks) = result.get("content").and_then(Value::as_array) {
        let texts: Vec<&str> = blocks
            .iter()
            .filter_map(|b| {
                (b.get("type").and_then(Value::as_str) == Some("text"))
                    .then(|| b.get("text").and_then(Value::as_str))
                    .flatten()
            })
            .collect();
        if !texts.is_empty() {
            return texts.join("\n");
        }
    }
    result.as_str().map(ToString::to_string).unwrap_or_default()
}

/// Runs the interactive Ratatui console attached to a remote session over [`SessionPort`].
///
/// Supports `/resume` switching (both interactive picker and direct target with proper
/// unsubscription), prompt/steer input, `Shift+Enter` multiline editing, mouse wheel and
/// keyboard transcript scrolling, `Ctrl+C` abort, interactive approval resolution
/// (allow once/session/always, revise, dismiss, reject), and `--takeover` / `/takeover`.
pub async fn run_attached(
    port: Arc<dyn SessionPort>,
    initial_target: Option<&str>,
    immediate_takeover: bool,
    fullscreen: bool,
    agent_dir: PathBuf,
    registries: Option<Arc<FrozenRegistries>>,
) -> Result<AttachExit, String> {
    let sessions = port.list_sessions().await?;
    let target_id = resolve_attach_target(initial_target, &sessions)?;

    if immediate_takeover {
        let target = port.release_lease(&target_id).await?;
        return Ok(AttachExit::Takeover(target));
    }

    let (snapshot, mut events_rx) = port.subscribe(&target_id).await?;
    let palette = UiPalette::detect();
    let mut app = app_from_remote_snapshot(&snapshot, registries.as_ref(), palette);
    app.host.agent_dir = Some(agent_dir);
    app.viewport.fullscreen = fullscreen;
    let mut seq_tracker = AttachSeqTracker::new(snapshot.epoch, snapshot.seq);
    let mut pending_approvals = snapshot.pending_approvals.clone();
    let mut current_session_id = snapshot.session_id.clone();
    let mut resume_picker: Option<AttachResumePicker> = None;
    let mut approval_input = ApprovalInputState::Idle;

    let mut terminal = TerminalSession::new(fullscreen).map_err(|err| err.to_string())?;
    let mut input_stream = InputStream::new();
    let mut anim_tick = tokio::time::interval(ACTIVITY_ANIMATION_INTERVAL);
    let mut last_draw = Instant::now() - MIN_FRAME_INTERVAL;
    let mut dirty = true;

    let outcome: Result<AttachExit, String> = loop {
        if dirty && last_draw.elapsed() >= MIN_FRAME_INTERVAL {
            let show_hw_cursor = app
                .host
                .ui_settings
                .show_hardware_cursor
                .unwrap_or_else(crate::platform::terminal::hardware_cursor_enabled);
            if let Err(err) = terminal.terminal_mut().draw(|frame| {
                let _ = draw_with_areas_and_cursor_mode_into_surface(
                    frame,
                    &app,
                    palette,
                    show_hw_cursor,
                    None,
                );
            }) {
                break Err(err.to_string());
            }
            last_draw = Instant::now();
            dirty = false;
        }

        tokio::select! {
            _ = anim_tick.tick(), if app.session.is_running => {
                app.viewport.animation_frame = app.viewport.animation_frame.wrapping_add(1);
                dirty = true;
            }
            maybe_event = events_rx.recv() => {
                let Some(frame) = maybe_event else {
                    app.status = "Remote session stream closed".to_string();
                    break Ok(AttachExit::Detached);
                };
                if let RpcStreamEvent::ApprovalRequested { ref approval } = frame.event {
                    pending_approvals.push(approval.clone());
                } else if let RpcStreamEvent::ApprovalResolved { ref approval } = frame.event {
                    let resolved_id = approval
                        .get("approvalId")
                        .or_else(|| approval.get("id"))
                        .and_then(Value::as_str);
                    if let Some(rid) = resolved_id {
                        pending_approvals.retain(|p| {
                            p.get("approvalId")
                                .or_else(|| p.get("id"))
                                .and_then(Value::as_str)
                                != Some(rid)
                        });
                    }
                }
                if apply_rpc_event_frame_tracked(
                    &mut app,
                    &mut seq_tracker,
                    &frame,
                    registries.as_ref(),
                    palette,
                ) {
                    dirty = true;
                }
            }
            maybe_input = input_stream.next() => {
                let Some(Ok(packet)) = maybe_input else {
                    break Ok(AttachExit::Detached);
                };
                let Some(event) = packet.event else {
                    continue;
                };
                match event {
                    Event::Resize(_, _) => {
                        dirty = true;
                    }
                    Event::Mouse(mouse) => match mouse.kind {
                        MouseEventKind::ScrollUp if app.scroll_transcript_up(3) => {
                            dirty = true;
                        }
                        MouseEventKind::ScrollDown if app.scroll_transcript_down(3) => {
                            dirty = true;
                        }
                        _ => {}
                    },
                    Event::Key(key) if key.kind == KeyEventKind::Press => {
                        if let Some(exit) = handle_attached_key(
                            key,
                            &mut app,
                            &port,
                            &mut current_session_id,
                            &mut events_rx,
                            &mut seq_tracker,
                            &mut pending_approvals,
                            &mut resume_picker,
                            &mut approval_input,
                            registries.as_ref(),
                            palette,
                        ).await? {
                            break Ok(exit);
                        }
                        dirty = true;
                    }
                    _ => {}
                }
            }
        }
    };

    let _ = port.unsubscribe(&current_session_id).await;
    let _ = terminal.finish();
    outcome
}

fn resolve_attach_target(
    requested: Option<&str>,
    sessions: &[SessionSummary],
) -> Result<String, String> {
    if let Some(raw) = requested.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(found) = sessions.iter().find(|s| {
            s.session_id == raw || s.session_id.starts_with(raw) || s.name.as_deref() == Some(raw)
        }) {
            return Ok(found.session_id.clone());
        }
        return Ok(raw.to_string());
    }
    sessions
        .iter()
        .max_by_key(|s| (s.is_running, s.updated_at_ms))
        .map(|s| s.session_id.clone())
        .ok_or_else(|| "no active daemon sessions available to attach".to_string())
}

fn format_resume_picker_status(picker: &AttachResumePicker) -> String {
    let items: Vec<String> = picker
        .sessions
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let marker = if i == picker.selected { ">" } else { " " };
            let state = if s.is_running { "●" } else { "○" };
            let label = s.name.as_deref().unwrap_or(&s.session_id);
            format!("{marker}{state} {label}")
        })
        .collect();
    format!(
        "Resume picker (↑/↓ select, Enter attach, Esc cancel): {}",
        items.join(" | ")
    )
}

#[allow(clippy::too_many_arguments)]
async fn switch_attached_session(
    next_id: &str,
    app: &mut App,
    port: &Arc<dyn SessionPort>,
    current_session_id: &mut String,
    events_rx: &mut tokio::sync::mpsc::UnboundedReceiver<RpcEventFrame>,
    seq_tracker: &mut AttachSeqTracker,
    pending_approvals: &mut Vec<Value>,
    registries: Option<&Arc<FrozenRegistries>>,
    palette: UiPalette,
) -> Result<(), String> {
    if current_session_id != next_id {
        let _ = port.unsubscribe(current_session_id).await;
    }
    let (next_snap, next_rx) = port.subscribe(next_id).await?;
    *current_session_id = next_snap.session_id.clone();
    *events_rx = next_rx;
    *seq_tracker = AttachSeqTracker::new(next_snap.epoch, next_snap.seq);
    *pending_approvals = next_snap.pending_approvals.clone();
    let agent_dir = app.host.agent_dir.clone();
    let fullscreen = app.viewport.fullscreen;
    *app = app_from_remote_snapshot(&next_snap, registries, palette);
    app.host.agent_dir = agent_dir;
    app.viewport.fullscreen = fullscreen;
    app.status = format!("Attached to {current_session_id}");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_attached_key(
    key: KeyEvent,
    app: &mut App,
    port: &Arc<dyn SessionPort>,
    current_session_id: &mut String,
    events_rx: &mut tokio::sync::mpsc::UnboundedReceiver<RpcEventFrame>,
    seq_tracker: &mut AttachSeqTracker,
    pending_approvals: &mut Vec<Value>,
    resume_picker: &mut Option<AttachResumePicker>,
    approval_input: &mut ApprovalInputState,
    registries: Option<&Arc<FrozenRegistries>>,
    palette: UiPalette,
) -> Result<Option<AttachExit>, String> {
    if key.modifiers.contains(KeyModifiers::CONTROL) {
        match key.code {
            KeyCode::Char('d') if app.composer.input.is_empty() && resume_picker.is_none() => {
                return Ok(Some(AttachExit::Detached));
            }
            KeyCode::Char('q') => return Ok(Some(AttachExit::Detached)),
            KeyCode::Char('c') => {
                if resume_picker.take().is_some() {
                    app.status.clear();
                    return Ok(None);
                }
                if !matches!(approval_input, ApprovalInputState::Idle) {
                    *approval_input = ApprovalInputState::Idle;
                    app.status.clear();
                    return Ok(None);
                }
                if app.session.is_running {
                    let _ = port.abort(current_session_id).await;
                    app.status = "Abort requested".to_string();
                    return Ok(None);
                }
                return Ok(Some(AttachExit::Detached));
            }
            KeyCode::Char('t') => {
                let target = port.release_lease(current_session_id).await?;
                return Ok(Some(AttachExit::Takeover(target)));
            }
            KeyCode::Char('u') => {
                let _ = app.scroll_transcript_up(10);
                return Ok(None);
            }
            KeyCode::Char('d') => {
                let _ = app.scroll_transcript_down(10);
                return Ok(None);
            }
            _ => {}
        }
    }

    // Active `/resume` picker navigation.
    if let Some(mut picker) = resume_picker.take() {
        match key.code {
            KeyCode::Esc => {
                app.status.clear();
                return Ok(None);
            }
            KeyCode::Up | KeyCode::Char('k') => {
                picker.selected = picker.selected.saturating_sub(1);
                app.status = format_resume_picker_status(&picker);
                *resume_picker = Some(picker);
                return Ok(None);
            }
            KeyCode::Down | KeyCode::Char('j') => {
                if picker.selected + 1 < picker.sessions.len() {
                    picker.selected += 1;
                }
                app.status = format_resume_picker_status(&picker);
                *resume_picker = Some(picker);
                return Ok(None);
            }
            KeyCode::Enter => {
                if let Some(chosen) = picker.sessions.get(picker.selected) {
                    switch_attached_session(
                        &chosen.session_id,
                        app,
                        port,
                        current_session_id,
                        events_rx,
                        seq_tracker,
                        pending_approvals,
                        registries,
                        palette,
                    )
                    .await?;
                }
                return Ok(None);
            }
            _ => {
                *resume_picker = Some(picker);
                return Ok(None);
            }
        }
    }

    // Active approval Revise draft entry.
    if let ApprovalInputState::ReviseDraft { approval_id, draft } = approval_input {
        match key.code {
            KeyCode::Esc => {
                *approval_input = ApprovalInputState::Idle;
                app.status = "Revise cancelled".to_string();
            }
            KeyCode::Enter => {
                let id = approval_id.clone();
                let instruction = draft.trim().to_owned();
                *approval_input = ApprovalInputState::Idle;
                if !instruction.is_empty() {
                    port.resolve_approval(
                        current_session_id,
                        &id,
                        ApprovalDecisionInput::Revise { instruction },
                    )
                    .await?;
                    pending_approvals.retain(|p| {
                        p.get("approvalId")
                            .or_else(|| p.get("id"))
                            .and_then(Value::as_str)
                            != Some(id.as_str())
                    });
                    app.status = format!("Sent revision for {id}");
                }
            }
            KeyCode::Backspace => {
                draft.pop();
                app.status = format!("Revise [{approval_id}]: {draft} (Enter send, Esc cancel)");
            }
            KeyCode::Char(c) => {
                draft.push(c);
                app.status = format!("Revise [{approval_id}]: {draft} (Enter send, Esc cancel)");
            }
            _ => {}
        }
        return Ok(None);
    }

    // Keyboard transcript scrolling.
    match key.code {
        KeyCode::PageUp => {
            let _ = app.scroll_transcript_up(12);
            return Ok(None);
        }
        KeyCode::PageDown => {
            let _ = app.scroll_transcript_down(12);
            return Ok(None);
        }
        _ => {}
    }

    if let Some(front) = pending_approvals.first().cloned()
        && app.composer.input.is_empty()
        && let Some(approval_id) = front
            .get("approvalId")
            .or_else(|| front.get("id"))
            .and_then(Value::as_str)
    {
        match key.code {
            KeyCode::Char('a') => {
                port.resolve_approval(
                    current_session_id,
                    approval_id,
                    ApprovalDecisionInput::AllowOnce,
                )
                .await?;
                pending_approvals.remove(0);
                app.status = format!("Approved {approval_id}");
                return Ok(None);
            }
            KeyCode::Char('s') => {
                port.resolve_approval(
                    current_session_id,
                    approval_id,
                    ApprovalDecisionInput::AllowSession,
                )
                .await?;
                pending_approvals.remove(0);
                app.status = format!("Approved {approval_id} for session");
                return Ok(None);
            }
            KeyCode::Char('w') => {
                let suggested_rule = front
                    .get("suggestedRule")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                port.resolve_approval(
                    current_session_id,
                    approval_id,
                    ApprovalDecisionInput::AllowAlways {
                        rule: suggested_rule,
                    },
                )
                .await?;
                pending_approvals.remove(0);
                app.status = format!("Approved {approval_id} always");
                return Ok(None);
            }
            KeyCode::Char('d') => {
                port.resolve_approval(
                    current_session_id,
                    approval_id,
                    ApprovalDecisionInput::Dismiss { reason: None },
                )
                .await?;
                pending_approvals.remove(0);
                app.status = format!("Dismissed {approval_id} silently");
                return Ok(None);
            }
            KeyCode::Char('e') => {
                *approval_input = ApprovalInputState::ReviseDraft {
                    approval_id: approval_id.to_owned(),
                    draft: String::new(),
                };
                app.status =
                    format!("Revise [{approval_id}]: (type instruction, Enter send, Esc cancel)");
                return Ok(None);
            }
            KeyCode::Char('r') => {
                port.resolve_approval(
                    current_session_id,
                    approval_id,
                    ApprovalDecisionInput::Reject { reason: None },
                )
                .await?;
                pending_approvals.remove(0);
                app.status = format!("Rejected {approval_id}");
                return Ok(None);
            }
            _ => {}
        }
    }

    match key.code {
        KeyCode::Enter
            if key
                .modifiers
                .intersects(KeyModifiers::SHIFT | KeyModifiers::ALT) =>
        {
            app.composer.input.insert_newline();
        }
        KeyCode::Enter => {
            let text = app.composer.input.take_expanded_text();
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if trimmed == "/detach" || trimmed == "/quit" || trimmed == "/exit" {
                return Ok(Some(AttachExit::Detached));
            }
            if trimmed == "/takeover" {
                let target = port.release_lease(current_session_id).await?;
                return Ok(Some(AttachExit::Takeover(target)));
            }
            if let Some(rest) = trimmed.strip_prefix("/resume") {
                let sessions = port.list_sessions().await?;
                let arg = rest.trim();
                if arg.is_empty() {
                    if sessions.is_empty() {
                        app.status = "No daemon sessions available".to_string();
                    } else {
                        let initial_idx = sessions
                            .iter()
                            .position(|s| s.session_id == *current_session_id)
                            .unwrap_or(0);
                        let picker = AttachResumePicker {
                            sessions,
                            selected: initial_idx,
                        };
                        app.status = format_resume_picker_status(&picker);
                        *resume_picker = Some(picker);
                    }
                    return Ok(None);
                }
                let next_id = resolve_attach_target(Some(arg), &sessions)?;
                switch_attached_session(
                    &next_id,
                    app,
                    port,
                    current_session_id,
                    events_rx,
                    seq_tracker,
                    pending_approvals,
                    registries,
                    palette,
                )
                .await?;
                return Ok(None);
            }
            let steer = app.session.is_running;
            port.send_prompt(current_session_id, trimmed, steer).await?;
        }
        _ => {
            let _ = app.composer.input.handle_key(key);
        }
    }
    Ok(None)
}

/// Deterministic [`TestBackend`] frame rendering helper for an attached `pi-rpc` v2 session.
pub fn render_attached_test_frame_lines(
    snapshot: &RemoteSessionSnapshot,
    events: &[RpcEventFrame],
    width: u16,
    height: u16,
) -> Vec<String> {
    render_attached_test_frame_lines_with_registries(snapshot, events, None, width, height)
}

/// Deterministic [`TestBackend`] frame rendering helper with explicit TUI plugin registries
/// (`Tidy`, `Starline`, coding tool presenters) and `(epoch, seq)` deduplication.
pub fn render_attached_test_frame_lines_with_registries(
    snapshot: &RemoteSessionSnapshot,
    events: &[RpcEventFrame],
    registries: Option<&Arc<FrozenRegistries>>,
    width: u16,
    height: u16,
) -> Vec<String> {
    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut app = app_from_remote_snapshot(snapshot, registries, palette);
    let mut tracker = AttachSeqTracker::new(snapshot.epoch, snapshot.seq);
    for event in events {
        apply_rpc_event_frame_tracked(&mut app, &mut tracker, event, registries, palette);
    }
    render_app_test_frame_lines(&app, palette, width, height)
}

/// Renders a live in-process [`LocalSessionPort`] through the exact same `SessionPort::subscribe`
/// and `app_from_remote_snapshot` pipeline used by `RpcClientSessionPort`.
pub async fn render_local_session_port_test_frame_lines(
    port: &LocalSessionPort,
    registries: Option<&Arc<FrozenRegistries>>,
    width: u16,
    height: u16,
) -> Result<Vec<String>, String> {
    let sid = port.session().id();
    let (snapshot, _rx) = port.subscribe(&sid).await?;
    Ok(render_attached_test_frame_lines_with_registries(
        &snapshot,
        &[],
        registries,
        width,
        height,
    ))
}

/// Deterministic [`TestBackend`] frame rendering helper for an equivalent local session state.
pub fn render_local_test_frame_lines(
    user_text: &str,
    assistant_text: &str,
    provider: &str,
    model: &str,
    thinking: &str,
    width: u16,
    height: u16,
) -> Vec<String> {
    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut app = App::for_test();
    app.session.provider = provider.to_string();
    app.session.model = model.to_string();
    app.session.thinking = thinking.to_string();
    app.session.cwd = "/tmp/repo".to_string();
    app.session.git_branch = pi_tui_kit::detect_git_branch(std::path::Path::new("/tmp/repo"));
    app.viewport.appearance.set(palette.terminal_appearance);
    app.viewport
        .has_terminal_background
        .set(palette.has_background());
    app.viewport.terminal_colors.set(palette.terminal_colors);
    app.transcript.items = TranscriptStore::from_vec(vec![
        TranscriptItem::User(user_text.to_string()),
        TranscriptItem::Assistant {
            text: assistant_text.to_string(),
            thinking: String::new(),
            segments: vec![AssistantSegment::Text(assistant_text.to_string())],
            streaming: false,
            error: None,
        },
    ]);
    render_app_test_frame_lines(&app, palette, width, height)
}

fn render_app_test_frame_lines(
    app: &App,
    palette: UiPalette,
    width: u16,
    height: u16,
) -> Vec<String> {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).expect("test terminal");
    terminal
        .draw(|frame| {
            let _ = draw_with_areas_and_cursor_mode_into_surface(frame, app, palette, false, None);
        })
        .expect("draw frame");
    let buf = terminal.backend().buffer();
    let area = Rect::new(0, 0, width, height);
    (0..area.height)
        .map(|y| {
            let mut row = String::with_capacity(usize::from(area.width));
            for x in 0..area.width {
                row.push_str(buf[(x, y)].symbol());
            }
            row.trim_end().to_string()
        })
        .collect()
}
