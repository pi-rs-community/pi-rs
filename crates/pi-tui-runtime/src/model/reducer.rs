//! Pure in-memory session and agent event reducers for [`App`].

use std::time::{Duration, Instant};

use pi_core::{AgentEvent, Message, StopReason, StreamEvent, ToolCallId};
use pi_session::{
    AgentSessionEvent, CacheMissTracker, QueueSnapshot, SessionEntry, format_cache_miss_notice,
    format_cache_warming_usage, should_notify_cache_miss,
};

use super::state::{App, ToolDeltaThrottleEntry};
use crate::transcript::{
    AssistantSegment, ShellState, ToolState, TranscriptItem, TranscriptItemMeta,
    assistant_context_usage, assistant_error, assistant_meta, assistant_segments,
    format_tool_input, format_tool_result, parse_skill_block, session_entry_token_usage,
    summarize_tool_args, thinking_text, tool_result_text, user_text,
};
use crate::workspace_meta::assistant_text;

impl App {
    #[cfg(any(test, feature = "test-support"))]
    pub fn apply_session_event(&mut self, event: AgentSessionEvent) {
        self.apply_session_event_with_runs(event, None, None);
    }

    pub fn apply_session_event_with_runs(
        &mut self,
        event: AgentSessionEvent,
        event_run_id: Option<String>,
        synced_runs: Option<Vec<pi_tui_sdk::TranscriptRunSummary>>,
    ) {
        match event {
            AgentSessionEvent::Agent(event) => {
                if matches!(event.as_ref(), AgentEvent::AgentStart) {
                    self.session.active_run_id = event_run_id;
                } else if let Some(rid) = event_run_id {
                    self.session.active_run_id = Some(rid);
                }
                if self.host.tui_registry.has_tui_event_listeners() {
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_tui_sdk::TuiLifecycleEvent::Agent(event.as_ref()),
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
                self.apply_agent_event(*event);
            }
            AgentSessionEvent::AgentEnd { messages, .. } => {
                if self.session.active_run_id.is_none()
                    && let Some(rid) = event_run_id
                {
                    self.session.active_run_id = Some(rid);
                }
                let agent_event = AgentEvent::AgentEnd { messages };
                if self.host.tui_registry.has_tui_event_listeners() {
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_tui_sdk::TuiLifecycleEvent::Agent(&agent_event),
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
                self.apply_agent_event(agent_event);
            }
            AgentSessionEvent::AgentSettled { aborted } => {
                let now_ms = pi_core::time::unix_timestamp_ms();
                self.transcript.awaiting_assistant = false;
                self.transcript.working_started_at = None;
                if let Some(index) = self.transcript.streaming_assistant.take()
                    && let Some(TranscriptItem::Assistant { streaming, .. }) =
                        self.transcript.items.get_mut(index)
                {
                    *streaming = false;
                }
                self.session.is_running = false;
                self.session.is_suspending = false;
                if self.session.git_branch_dirty {
                    self.session.last_git_branch_refresh = None;
                }
                let settled_run_id = event_run_id.or(self.session.active_run_id.take());
                let settled_run = settled_run_id.as_deref().and_then(|rid| {
                    synced_runs
                        .as_deref()?
                        .iter()
                        .rev()
                        .find(|run| run.run_id == rid)
                });
                if let Some(run) = settled_run {
                    let entry_set: std::collections::HashSet<&str> =
                        run.entry_ids.iter().map(String::as_str).collect();
                    for idx in (0..self.transcript.items.len()).rev() {
                        let matches_entry = self
                            .transcript
                            .meta
                            .get(&idx)
                            .and_then(|m| m.entry_id.as_deref())
                            .is_some_and(|eid| entry_set.contains(eid));
                        let tool_start = match &self.transcript.items[idx] {
                            TranscriptItem::Tool { id, .. } => {
                                run.tool_start_times.get(id.as_str()).copied()
                            }
                            _ => None,
                        };
                        if matches_entry || tool_start.is_some() {
                            self.transcript.meta.update_if_changed(idx, |m| {
                                if matches_entry && m.run_id.as_deref() != Some(run.run_id.as_str())
                                {
                                    m.run_id = Some(run.run_id.clone());
                                }
                                if let Some(start_ms) = tool_start {
                                    m.tool_started_at_ms = Some(start_ms);
                                    if m.run_id.is_none() {
                                        m.run_id = Some(run.run_id.clone());
                                    }
                                }
                            });
                        }
                    }
                }
                if self.host.tui_registry.has_tui_event_listeners() {
                    let effects = crate::layout_cache::with_synced_mw_entries(self, |entries| {
                        self.host.tui_registry.dispatch_tui_event(
                            pi_tui_sdk::TuiLifecycleEvent::AgentSettled {
                                aborted,
                                run_id: settled_run_id.as_deref(),
                                run: settled_run,
                                entries,
                            },
                            now_ms,
                        )
                    });
                    self.host.pending_tui_effects.extend(effects);
                }
                self.status = if self.session.suspended.is_some() {
                    "Paused · /continue to resume".to_string()
                } else if aborted {
                    "Stopped".to_string()
                } else {
                    "Ready".to_string()
                };
            }
            AgentSessionEvent::SuspendRequested { .. } => {
                self.session.is_suspending = true;
                self.status = "Pausing after current step...".to_string();
            }
            AgentSessionEvent::SessionSuspended { reason } => {
                self.session.is_suspending = false;
                self.session.suspended = Some(reason);
            }
            AgentSessionEvent::QueueUpdate {
                steering,
                follow_up,
                items,
                ..
            } => {
                self.session.queue = QueueSnapshot {
                    steering,
                    follow_up,
                    items,
                };
            }
            AgentSessionEvent::CompactionStart { .. } => {
                self.transcript.awaiting_assistant = false;
                self.session.compacting = true;
                self.status = "Compacting context…".to_string();
            }
            AgentSessionEvent::CompactionEnd {
                result,
                aborted,
                error_message,
                ..
            } => {
                self.session.compacting = false;
                if result.is_some() && !aborted {
                    self.session.context_tokens = None;
                }
                self.status = error_message.unwrap_or_else(|| "Compaction complete".to_string());
            }
            AgentSessionEvent::EntryAppended { entry, .. } => {
                let effective_run_id = event_run_id
                    .as_deref()
                    .or(self.session.active_run_id.as_deref());
                let entry_id = (!entry.id.is_empty()).then(|| entry.id.clone());
                let is_custom_role_message = matches!(
                    entry.entry.as_ref(),
                    SessionEntry::Message(msg) if msg.message.role() == "custom"
                );
                if is_custom_role_message
                    || matches!(
                        entry.entry.as_ref(),
                        SessionEntry::Custom(_)
                            | SessionEntry::CustomMessage(_)
                            | SessionEntry::Compaction(_)
                            | SessionEntry::BranchSummary(_)
                    )
                {
                    self.transcript.items.push_history_record_with_run_meta(
                        &mut self.transcript.meta,
                        &entry,
                        effective_run_id,
                    );
                }
                if let SessionEntry::Message(msg_entry) = entry.entry.as_ref() {
                    let mut spliced_skill_user = false;
                    if let Some(display) = msg_entry.message.display_text()
                        && let Some(Message::User(user)) = msg_entry.message.as_standard()
                        && let Some((name, content, user_message)) =
                            parse_skill_block(&user_text(&user.content))
                        && let Some(pos) = self.transcript.items.iter().rposition(
                            |item| matches!(item, TranscriptItem::User(text) if text == display),
                        )
                    {
                        spliced_skill_user = true;
                        let had_user = user_message.is_some();
                        let ts = (user.timestamp_ms > 0)
                            .then_some(user.timestamp_ms)
                            .or_else(|| (entry.timestamp_ms > 0).then_some(entry.timestamp_ms));
                        let mut replacement =
                            vec![TranscriptItem::SkillInvocation { name, content }];
                        if let Some(msg) = user_message {
                            replacement.push(TranscriptItem::User(msg));
                        }
                        let shift = replacement.len().saturating_sub(1);
                        self.transcript.items.splice_replace(pos, replacement);
                        self.transcript.meta.shift_keys_above(pos, shift);
                        self.transcript.meta.insert(
                            pos,
                            TranscriptItemMeta {
                                timestamp_ms: ts,
                                skill_has_trailing_user: had_user,
                                entry_id: entry_id.clone(),
                                run_id: effective_run_id.map(str::to_string),
                                ..Default::default()
                            },
                        );
                        if had_user {
                            self.transcript.meta.insert(
                                pos + 1,
                                TranscriptItemMeta {
                                    timestamp_ms: ts,
                                    entry_id: entry_id.clone(),
                                    run_id: effective_run_id.map(str::to_string),
                                    ..Default::default()
                                },
                            );
                        }
                        self.transcript.overrides_revision =
                            self.transcript.overrides_revision.wrapping_add(1);
                    }
                    if let Some(standard) = msg_entry.message.as_standard() {
                        match standard {
                            Message::User(_) if !spliced_skill_user => {
                                if let Some(pos) =
                                    (0..self.transcript.items.len()).rev().find(|&idx| {
                                        matches!(
                                            self.transcript.items[idx],
                                            TranscriptItem::User(_)
                                        ) && self
                                            .transcript
                                            .meta
                                            .get(&idx)
                                            .is_none_or(|m| m.entry_id.is_none())
                                    })
                                {
                                    self.transcript.meta.update_if_changed(pos, |m| {
                                        m.entry_id = entry_id.clone();
                                        if m.run_id.is_none() {
                                            m.run_id = effective_run_id.map(str::to_string);
                                        }
                                    });
                                }
                            }
                            Message::Assistant(assistant) => {
                                let prompt_tokens = assistant.usage.input
                                    + assistant.usage.cache_read
                                    + assistant.usage.cache_write;
                                self.session.latest_cache_hit_rate =
                                    (prompt_tokens > 0).then(|| {
                                        (assistant.usage.cache_read as f64 / prompt_tokens as f64)
                                            * 100.0
                                    });
                                if let Some(pos) =
                                    (0..self.transcript.items.len()).rev().find(|&idx| {
                                        matches!(
                                            self.transcript.items[idx],
                                            TranscriptItem::Assistant { .. }
                                        ) && self
                                            .transcript
                                            .meta
                                            .get(&idx)
                                            .is_none_or(|m| m.entry_id.is_none())
                                    })
                                {
                                    self.transcript.meta.update_if_changed(pos, |m| {
                                        m.entry_id = entry_id.clone();
                                        if m.run_id.is_none() {
                                            m.run_id = effective_run_id.map(str::to_string);
                                        }
                                    });
                                }
                                for call in assistant.tool_calls() {
                                    if let Some(pos) =
                                        (0..self.transcript.items.len()).rev().find(|&idx| {
                                            matches!(
                                                &self.transcript.items[idx],
                                                TranscriptItem::Tool { id, .. } if id == &call.id
                                            )
                                        })
                                    {
                                        self.transcript.meta.update_if_changed(pos, |m| {
                                            if m.entry_id.is_none() {
                                                m.entry_id = entry_id.clone();
                                            }
                                            if m.run_id.is_none() {
                                                m.run_id = effective_run_id.map(str::to_string);
                                            }
                                        });
                                    }
                                }
                            }
                            Message::ToolResult(result) => {
                                if let Some(pos) =
                                    (0..self.transcript.items.len()).rev().find(|&idx| {
                                        matches!(
                                            &self.transcript.items[idx],
                                            TranscriptItem::Tool { id, .. }
                                                if id == &result.tool_call_id
                                        )
                                    })
                                {
                                    let finish_ts = (result.timestamp_ms > 0)
                                        .then_some(result.timestamp_ms)
                                        .or_else(|| {
                                            (entry.timestamp_ms > 0).then_some(entry.timestamp_ms)
                                        });
                                    self.transcript.meta.update_if_changed(pos, |m| {
                                        if m.entry_id.is_none() {
                                            m.entry_id = entry_id.clone();
                                        }
                                        if m.run_id.is_none() {
                                            m.run_id = effective_run_id.map(str::to_string);
                                        }
                                        if finish_ts.is_some() {
                                            m.timestamp_ms = finish_ts;
                                        }
                                        m.is_error = result.is_error;
                                        m.duration_ms =
                                            result.duration_ms.or(m.duration_ms).or_else(|| {
                                                m.tool_started_at_ms.zip(m.timestamp_ms).and_then(
                                                    |(s, e)| (e >= s).then_some((e - s) as u64),
                                                )
                                            });
                                    });
                                }
                            }
                            _ => {}
                        }
                    }
                }
                if let Some(usage) = pi_session::session_entry_usage(&entry.entry) {
                    self.record_usage_delta(usage);
                }
                if let Some(miss) = self.session.cache_miss_tracker.observe_entry(
                    entry.entry.as_ref(),
                    |provider, model| {
                        self.session
                            .model_specs
                            .iter()
                            .find(|spec| {
                                spec.provider.as_str() == provider && spec.id.as_str() == model
                            })
                            .map(|spec| spec.cost.cache_read)
                    },
                ) && self.host.ui_settings.notices.cache_misses
                    && should_notify_cache_miss(&miss)
                {
                    let notice = format_cache_miss_notice(&miss);
                    self.transcript.items.push(TranscriptItem::Notice(notice));
                }
                self.session.session_tokens = self
                    .session
                    .session_tokens
                    .saturating_add(session_entry_token_usage(&entry.entry));
                if self.host.tui_registry.has_tui_event_listeners()
                    && let Some(view) = crate::ratatui_host::session_record_to_entry_view(&entry)
                {
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    let effects = crate::layout_cache::with_synced_mw_entries(self, |entries| {
                        self.host.tui_registry.dispatch_tui_event(
                            pi_tui_sdk::TuiLifecycleEvent::EntryAppended {
                                entry: &view,
                                entries,
                            },
                            now_ms,
                        )
                    });
                    self.host.pending_tui_effects.extend(effects);
                }
            }
            AgentSessionEvent::TreeChanged { document } => {
                self.session.is_suspending = false;
                self.session.suspended = None;
                self.session.cache_miss_tracker = CacheMissTracker::from_document(&document);
                self.session.last_cache_warming_notice = None;
                if self.host.tui_registry.has_tui_event_listeners() {
                    let runs = crate::ratatui_host::summarize_transcript_runs(&document);
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_tui_sdk::TuiLifecycleEvent::RunsSynced { runs: &runs },
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
            }
            AgentSessionEvent::CacheWarmed { usage, note } => {
                let now_ms = pi_core::time::unix_timestamp_ms();
                self.session.cache_miss_tracker.observe_cache_warm(
                    &self.session.provider,
                    &self.session.model,
                    &usage,
                    now_ms,
                );
                if self.host.ui_settings.notices.cache_warming {
                    if let Some((index, accumulated_cost, previous_note)) =
                        self.session.last_cache_warming_notice.as_mut()
                        && *index + 1 == self.transcript.items.len()
                        && *previous_note == note
                        && let Some(TranscriptItem::Notice(text)) =
                            self.transcript.items.get_mut(*index)
                    {
                        *accumulated_cost += usage.cost.total;
                        *text =
                            format_cache_warming_usage(*accumulated_cost, previous_note.as_deref());
                    } else {
                        let notice = format_cache_warming_usage(usage.cost.total, note.as_deref());
                        let index = self.transcript.items.len();
                        self.transcript.items.push(TranscriptItem::Notice(notice));
                        self.session.last_cache_warming_notice =
                            Some((index, usage.cost.total, note));
                    }
                }
            }
            AgentSessionEvent::UsageRecorded { usage } => {
                self.record_usage_delta(&usage);
                self.session.session_tokens = self
                    .session
                    .session_tokens
                    .saturating_add(usage.input)
                    .saturating_add(usage.output)
                    .saturating_add(usage.cache_read)
                    .saturating_add(usage.cache_write);
                if self.host.tui_registry.has_tui_event_listeners() {
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_tui_sdk::TuiLifecycleEvent::UsageRecorded(&usage),
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
            }
            AgentSessionEvent::ThinkingLevelChanged { level } => {
                self.status = format!("Thinking: {}", level.as_str());
            }
            AgentSessionEvent::BashExecutionStart {
                command,
                exclude_from_context,
                ..
            } => {
                self.transcript.awaiting_assistant = false;
                self.transcript.items.push(TranscriptItem::Shell {
                    command,
                    output: String::new(),
                    excluded_from_context: exclude_from_context,
                    state: ShellState::Running,
                });
                self.transcript.bash_line = Some(self.transcript.items.len() - 1);
                self.status = "Shell running… Esc cancels".to_string();
            }
            AgentSessionEvent::BashExecutionUpdate { delta, .. } => {
                if let Some(index) = self.transcript.bash_line
                    && let Some(TranscriptItem::Shell { output, .. }) =
                        self.transcript.items.get_mut(index)
                {
                    append_live_shell_output(output, &delta);
                }
            }
            AgentSessionEvent::BashExecutionEnd {
                result,
                error_message,
                ..
            } => {
                if let Some(index) = self.transcript.bash_line.take()
                    && let Some(TranscriptItem::Shell { output, state, .. }) =
                        self.transcript.items.get_mut(index)
                {
                    if let Some(error) = error_message.as_ref() {
                        *state = ShellState::Failed(error.clone());
                    } else if let Some(result) = result.as_ref() {
                        *output = result.output.clone();
                        *state = ShellState::Finished {
                            exit_code: result.exit_code,
                            cancelled: result.cancelled,
                            timed_out: result.timed_out,
                            truncated: result.truncated,
                        };
                    }
                }
                self.session.git_branch_dirty = true;
                self.session.last_git_branch_refresh = None;
                self.status = error_message.unwrap_or_else(|| "Shell complete".to_string());
            }
            AgentSessionEvent::SessionInfoChanged { name } => {
                self.session.session_name = name.clone();
                self.status = name.map_or_else(
                    || "Session name cleared".to_string(),
                    |name| format!("Session: {name}"),
                );
            }
            AgentSessionEvent::PluginNotice { level, message } => {
                self.status.clone_from(&message);
                let idx = self.transcript.items.len();
                self.transcript.items.push(TranscriptItem::Notice(message));
                self.transcript.meta.insert(
                    idx,
                    TranscriptItemMeta {
                        is_error: matches!(level, pi_plugin::NoticeLevel::Error),
                        ..Default::default()
                    },
                );
            }
            AgentSessionEvent::ActivityUpdated { activity } => {
                self.session.activities.upsert(activity);
            }
            AgentSessionEvent::ActivityRemoved { id } => {
                self.session.activities.remove(&id);
            }
            _ => {}
        }
    }

    pub fn apply_agent_event(&mut self, event: AgentEvent) {
        match event {
            AgentEvent::AgentStart => {
                self.transcript.awaiting_assistant = true;
                self.transcript
                    .working_started_at
                    .get_or_insert_with(Instant::now);
                self.session.is_running = true;
                self.session.is_suspending = false;
                self.session.suspended = None;
                self.status = "Agent running… Esc stops".to_string();
            }
            AgentEvent::MessageStart { message } => match message {
                Message::System(_) => {}
                Message::User(user) => {
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    let ts = (user.timestamp_ms > 0)
                        .then_some(user.timestamp_ms)
                        .or(Some(now_ms));
                    let idx = self.transcript.items.len();
                    self.transcript
                        .items
                        .push(TranscriptItem::User(user_text(&user.content)));
                    self.transcript.meta.insert(
                        idx,
                        TranscriptItemMeta {
                            timestamp_ms: ts,
                            run_id: self.session.active_run_id.clone(),
                            ..Default::default()
                        },
                    );
                }
                Message::Assistant(assistant) => {
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    self.transcript.awaiting_assistant = false;
                    let idx = self.transcript.items.len();
                    self.transcript.items.push(TranscriptItem::Assistant {
                        thinking: String::new(),
                        text: String::new(),
                        segments: Vec::new(),
                        streaming: true,
                        error: None,
                    });
                    let mut meta = assistant_meta(&assistant);
                    if meta.timestamp_ms.is_none() {
                        meta.timestamp_ms = Some(now_ms);
                    }
                    if meta.provider.is_none() && !self.session.provider.is_empty() {
                        meta.provider = Some(self.session.provider.clone());
                    }
                    if meta.model.is_none() && !self.session.model.is_empty() {
                        meta.model = Some(self.session.model.clone());
                    }
                    meta.run_id = self.session.active_run_id.clone();
                    self.transcript.meta.insert(idx, meta);
                    self.transcript.streaming_assistant = Some(idx);
                }
                Message::ToolResult(_) => {}
                // Custom messages are rendered from EntryAppended, including
                // messages added without a provider turn. One event owns insertion.
                Message::Custom(_) => {}
            },
            AgentEvent::MessageUpdate { stream, update } => {
                if let StreamEvent::TextDelta { delta, .. } = update.as_ref()
                    && let Some(index) = self.transcript.streaming_assistant
                    && let Some(TranscriptItem::Assistant {
                        text: current,
                        segments,
                        streaming,
                        ..
                    }) = self.transcript.items.get_mut(index)
                {
                    current.push_str(delta);
                    if let Some(AssistantSegment::Text(seg)) = segments.last_mut() {
                        seg.push_str(delta);
                    } else {
                        segments.push(AssistantSegment::Text(delta.clone()));
                    }
                    *streaming = true;
                }
                if let StreamEvent::ThinkingDelta { delta, .. } = update.as_ref()
                    && let Some(index) = self.transcript.streaming_assistant
                    && let Some(TranscriptItem::Assistant {
                        thinking, segments, ..
                    }) = self.transcript.items.get_mut(index)
                {
                    thinking.push_str(delta);
                    if let Some(AssistantSegment::Thinking(seg)) = segments.last_mut() {
                        seg.push_str(delta);
                    } else {
                        segments.push(AssistantSegment::Thinking(delta.clone()));
                    }
                }
                match update.as_ref() {
                    StreamEvent::ToolCallStart { id, name, .. } => {
                        self.transcript.tool_delta_throttle.remove(id);
                        self.upsert_tool(
                            id.clone(),
                            name.clone(),
                            None,
                            None,
                            None,
                            ToolState::Pending,
                        );
                    }
                    StreamEvent::ToolCallDelta { content_index, .. } => {
                        const SUMMARY_THROTTLE_INTERVAL: Duration = Duration::from_millis(64);
                        const SUMMARY_THROTTLE_BYTES: usize = 4 * 1024;
                        const INITIAL_SUMMARY_SCAN_CAP: usize = 1024;
                        if let Some(message) = stream.snapshot() {
                            let target_call = match message.content.get(*content_index) {
                                Some(pi_core::ContentBlock::ToolCall(call)) => Some(call.as_ref()),
                                _ => message.content.iter().rev().find_map(|block| match block {
                                    pi_core::ContentBlock::ToolCall(call) => Some(call.as_ref()),
                                    _ => None,
                                }),
                            };
                            if let Some(call) = target_call {
                                let raw = call.arguments.get();
                                let raw_len = raw.len();
                                let now = Instant::now();
                                let should_sample =
                                    match self.transcript.tool_delta_throttle.get(&call.id) {
                                        None => true,
                                        Some(entry)
                                            if !entry.has_summary
                                                && raw_len <= INITIAL_SUMMARY_SCAN_CAP =>
                                        {
                                            true
                                        }
                                        Some(entry) => {
                                            now.duration_since(entry.last_sampled_at)
                                                >= SUMMARY_THROTTLE_INTERVAL
                                                || raw_len.saturating_sub(entry.last_sampled_len)
                                                    >= SUMMARY_THROTTLE_BYTES
                                        }
                                    };
                                if should_sample {
                                    let detail = serde_json::from_str(raw)
                                        .ok()
                                        .and_then(|args| summarize_tool_args(&args));
                                    let has_summary = detail.is_some()
                                        || self
                                            .transcript
                                            .tool_delta_throttle
                                            .get(&call.id)
                                            .is_some_and(|prev| prev.has_summary);
                                    self.transcript.tool_delta_throttle.insert(
                                        call.id.clone(),
                                        ToolDeltaThrottleEntry {
                                            last_sampled_at: now,
                                            last_sampled_len: raw_len,
                                            has_summary,
                                        },
                                    );
                                    self.upsert_tool(
                                        call.id.clone(),
                                        call.name.clone(),
                                        detail,
                                        None,
                                        None,
                                        ToolState::Pending,
                                    );
                                }
                            }
                        }
                    }
                    StreamEvent::ToolCallEnd { content_index, .. } => {
                        if let Some(message) = stream.snapshot() {
                            let target_call = match message.content.get(*content_index) {
                                Some(pi_core::ContentBlock::ToolCall(call)) => Some(call.as_ref()),
                                _ => None,
                            };
                            if let Some(call) = target_call {
                                self.transcript.tool_delta_throttle.remove(&call.id);
                                let arguments =
                                    serde_json::from_str(call.arguments.get()).unwrap_or_default();
                                self.upsert_tool(
                                    call.id.clone(),
                                    call.name.clone(),
                                    summarize_tool_args(&arguments),
                                    format_tool_input(&arguments),
                                    None,
                                    ToolState::Pending,
                                );
                            } else {
                                for call in message.tool_calls() {
                                    self.transcript.tool_delta_throttle.remove(&call.id);
                                    let arguments = serde_json::from_str(call.arguments.get())
                                        .unwrap_or_default();
                                    self.upsert_tool(
                                        call.id.clone(),
                                        call.name.clone(),
                                        summarize_tool_args(&arguments),
                                        format_tool_input(&arguments),
                                        None,
                                        ToolState::Pending,
                                    );
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            AgentEvent::MessageEnd {
                message: Message::Assistant(message),
            } => {
                if !matches!(message.stop_reason, StopReason::Aborted | StopReason::Error)
                    && pi_session::calculate_context_tokens(&message.usage) > 0
                {
                    self.session.context_tokens = Some(assistant_context_usage(&message));
                }
                let text = assistant_text(&Message::Assistant(message.clone())).unwrap_or_default();
                let thinking = thinking_text(&message.content);
                let segments = assistant_segments(&message.content);
                let error = assistant_error(&message);
                let mut final_meta = assistant_meta(&message);
                final_meta.run_id = self.session.active_run_id.clone();
                if let Some(index) = self.transcript.streaming_assistant.take() {
                    if text.trim().is_empty()
                        && thinking.is_empty()
                        && error.is_none()
                        && index + 1 == self.transcript.items.len()
                    {
                        self.transcript.items.pop();
                        self.transcript.meta.remove(&index);
                    } else if let Some(TranscriptItem::Assistant {
                        text: current,
                        streaming,
                        error: current_error,
                        thinking: current_thinking,
                        segments: current_segments,
                    }) = self.transcript.items.get_mut(index)
                    {
                        *current = text;
                        *current_thinking = thinking;
                        *current_segments = segments;
                        *streaming = false;
                        *current_error = error;
                        if let Some(prev) = self.transcript.meta.get(&index) {
                            if final_meta.entry_id.is_none() {
                                final_meta.entry_id = prev.entry_id.clone();
                            }
                            if final_meta.run_id.is_none() {
                                final_meta.run_id = prev.run_id.clone();
                            }
                        }
                        self.transcript.meta.insert(index, final_meta);
                    }
                } else if !text.trim().is_empty() || !thinking.is_empty() || error.is_some() {
                    let idx = self.transcript.items.len();
                    self.transcript.items.push(TranscriptItem::Assistant {
                        thinking,
                        text,
                        segments,
                        streaming: false,
                        error,
                    });
                    self.transcript.meta.insert(idx, final_meta);
                }
                for call in message.tool_calls() {
                    self.transcript.tool_delta_throttle.remove(&call.id);
                    let arguments = serde_json::from_str(call.arguments.get()).unwrap_or_default();
                    self.maybe_compute_edit_preview(&call.id, &call.name, &arguments);
                    let _ = self.upsert_tool(
                        call.id,
                        call.name,
                        summarize_tool_args(&arguments),
                        format_tool_input(&arguments),
                        None,
                        ToolState::Pending,
                    );
                }
            }
            AgentEvent::ToolExecutionStart {
                tool_call_id,
                tool_name,
                args,
            } => {
                let now_ms = pi_core::time::unix_timestamp_ms();
                self.transcript.awaiting_assistant = false;
                self.transcript.tool_delta_throttle.remove(&tool_call_id);
                self.transcript
                    .tool_started_at
                    .insert(tool_call_id.clone(), Instant::now());
                let args = serde_json::from_str(args.get()).unwrap_or_default();
                self.maybe_compute_edit_preview(&tool_call_id, &tool_name, &args);
                let idx = self.upsert_tool(
                    tool_call_id,
                    tool_name.clone(),
                    summarize_tool_args(&args),
                    format_tool_input(&args),
                    None,
                    ToolState::Running,
                );
                let active_run_id = self.session.active_run_id.clone();
                self.transcript.meta.update_if_changed(idx, |m| {
                    m.tool_started_at_ms.get_or_insert(now_ms);
                    if m.run_id.is_none() {
                        m.run_id = active_run_id;
                    }
                });
                self.status = format!("Running {tool_name}…");
            }
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                tool_name,
                result,
                is_error,
                duration_ms,
                ..
            } => {
                let now_ms = pi_core::time::unix_timestamp_ms();
                self.transcript.tool_delta_throttle.remove(&tool_call_id);
                self.transcript.tool_edit_previews.remove(&tool_call_id);
                self.transcript
                    .pending_edit_preview_jobs
                    .retain(|job| job.tool_call_id != tool_call_id);
                let observed_duration_ms = self
                    .transcript
                    .tool_started_at
                    .remove(&tool_call_id)
                    .map(|started| started.elapsed().as_secs_f64() * 1_000.0);
                let duration_ms = duration_ms.map(|ms| ms as f64).or(observed_duration_ms);
                let state = if is_error {
                    ToolState::Failed(tool_result_text(&result))
                } else {
                    ToolState::Succeeded
                };
                let idx = self.upsert_tool(
                    tool_call_id.clone(),
                    tool_name.clone(),
                    None,
                    None,
                    Some(format_tool_result(&result)),
                    state,
                );
                let active_run_id = self.session.active_run_id.clone();
                self.transcript.meta.update_if_changed(idx, |m| {
                    m.timestamp_ms = Some(now_ms);
                    m.is_error = is_error;
                    if let Some(ms) = duration_ms.filter(|v| v.is_finite() && *v >= 0.0) {
                        m.duration_ms = Some(ms.round() as u64);
                    }
                    if m.run_id.is_none() {
                        m.run_id = active_run_id;
                    }
                });
                self.set_tool_render_result(
                    &tool_call_id,
                    serde_json::json!({
                        "content": result.content,
                        "details": result.details,
                        "isError": is_error,
                        "durationMs": duration_ms,
                    }),
                );
                self.session.git_branch_dirty = true;
                self.status = if is_error {
                    format!("{tool_name} failed")
                } else {
                    format!("{tool_name} complete")
                };
            }
            AgentEvent::AgentEnd { .. } => {
                self.transcript.awaiting_assistant = false;
                self.transcript.working_started_at = None;
                self.session.is_running = false;
            }
            AgentEvent::ToolExecutionUpdate {
                tool_call_id,
                tool_name,
                args,
                partial_result,
            } => {
                let args = serde_json::from_str(args.get()).unwrap_or_default();
                self.upsert_tool(
                    tool_call_id.clone(),
                    tool_name.clone(),
                    summarize_tool_args(&args),
                    format_tool_input(&args),
                    Some(format_tool_result(&partial_result)),
                    ToolState::Running,
                );
                self.set_tool_render_result(
                    &tool_call_id,
                    serde_json::json!({
                        "content": partial_result.content,
                        "details": partial_result.details,
                    }),
                );
                self.status = format!("Running {tool_name}…");
            }
            AgentEvent::TurnStart => {
                self.transcript.awaiting_assistant = true;
            }
            AgentEvent::TurnEnd { .. } | AgentEvent::MessageEnd { .. } => {}
        }
    }

    fn upsert_tool(
        &mut self,
        id: ToolCallId,
        name: String,
        detail: Option<String>,
        input: Option<String>,
        output: Option<String>,
        state: ToolState,
    ) -> usize {
        if let Some(idx) = self.transcript.items.iter().rposition(
            |item| matches!(item, TranscriptItem::Tool { id: current_id, .. } if current_id == &id),
        ) {
            let needs_item_mutation = match self.transcript.items.get(idx) {
                Some(TranscriptItem::Tool {
                    name: current_name,
                    detail: current_detail,
                    input: current_input,
                    output: current_output,
                    state: current_state,
                    ..
                }) => {
                    *current_name != name
                        || (detail.is_some() && *current_detail != detail)
                        || (input.is_some() && *current_input != input)
                        || (output.is_some() && *current_output != output)
                        || *current_state != state
                }
                _ => false,
            };
            if needs_item_mutation
                && let Some(TranscriptItem::Tool {
                    name: current_name,
                    detail: current_detail,
                    input: current_input,
                    output: current_output,
                    state: current_state,
                    ..
                }) = self.transcript.items.get_mut(idx)
            {
                *current_name = name;
                if detail.is_some() {
                    *current_detail = detail;
                }
                if input.is_some() {
                    *current_input = input;
                }
                if output.is_some() {
                    *current_output = output;
                }
                *current_state = state;
            }
            let active_run_id = self.session.active_run_id.clone();
            if active_run_id.is_some() {
                self.transcript.meta.update_if_changed(idx, |m| {
                    if m.run_id.is_none() {
                        m.run_id = active_run_id;
                    }
                });
            }
            return idx;
        }
        let idx = self.transcript.items.len();
        self.transcript.items.push(TranscriptItem::Tool {
            render_result: None,
            id,
            name,
            detail,
            input,
            output,
            state,
        });
        if let Some(run_id) = self.session.active_run_id.clone() {
            self.transcript.meta.insert(
                idx,
                TranscriptItemMeta {
                    run_id: Some(run_id),
                    ..Default::default()
                },
            );
        }
        idx
    }

    fn set_tool_render_result(&mut self, id: &ToolCallId, result: serde_json::Value) {
        if let Some(TranscriptItem::Tool { render_result, .. }) =
            self.transcript.items.find_last_mut(
                |item| matches!(item, TranscriptItem::Tool { id: current, .. } if current == id),
            )
        {
            *render_result = Some(result);
        }
    }
}

pub const MAX_LIVE_SHELL_PREVIEW_BYTES: usize = 256 * 1024;
const LIVE_SHELL_TRUNCATION_PREFIX: &str = "... [live output truncated; showing latest 256 KiB]\n";
const LIVE_SHELL_NEWLINE_SNAP_BYTES: usize = 256;

fn append_live_shell_output(output: &mut String, delta: &str) {
    if delta.is_empty() {
        return;
    }

    if delta.len() >= MAX_LIVE_SHELL_PREVIEW_BYTES {
        let raw_start = delta.len() - MAX_LIVE_SHELL_PREVIEW_BYTES;
        let mut start = delta.ceil_char_boundary(raw_start);
        let snap_end = start
            .saturating_add(LIVE_SHELL_NEWLINE_SNAP_BYTES)
            .min(delta.len());
        if let Some(nl_rel) = delta.as_bytes()[start..snap_end]
            .iter()
            .position(|&b| b == b'\n')
            && start + nl_rel + 1 < delta.len()
        {
            start += nl_rel + 1;
        }
        output.clear();
        output.reserve(LIVE_SHELL_TRUNCATION_PREFIX.len() + (delta.len() - start));
        output.push_str(LIVE_SHELL_TRUNCATION_PREFIX);
        output.push_str(&delta[start..]);
        return;
    }

    let already_truncated = output.starts_with(LIVE_SHELL_TRUNCATION_PREFIX);
    let body_offset = if already_truncated {
        LIVE_SHELL_TRUNCATION_PREFIX.len()
    } else {
        0
    };
    let current_body_len = output.len() - body_offset;
    if !already_truncated && current_body_len + delta.len() <= MAX_LIVE_SHELL_PREVIEW_BYTES {
        output.push_str(delta);
        return;
    }

    output.push_str(delta);
    let total_body_len = output.len() - body_offset;
    if total_body_len <= MAX_LIVE_SHELL_PREVIEW_BYTES {
        return;
    }

    let excess = total_body_len - MAX_LIVE_SHELL_PREVIEW_BYTES;
    let raw_keep_start = body_offset + excess;
    let mut keep_start = output.ceil_char_boundary(raw_keep_start);
    let snap_end = keep_start
        .saturating_add(LIVE_SHELL_NEWLINE_SNAP_BYTES)
        .min(output.len());
    if let Some(nl_rel) = output.as_bytes()[keep_start..snap_end]
        .iter()
        .position(|&b| b == b'\n')
        && keep_start + nl_rel + 1 < output.len()
    {
        keep_start += nl_rel + 1;
    }
    if already_truncated {
        output.drain(body_offset..keep_start);
    } else {
        output.drain(..keep_start);
        output.insert_str(0, LIVE_SHELL_TRUNCATION_PREFIX);
    }
}

#[cfg(test)]
mod live_shell_reducer_tests {
    #[test]
    fn bash_execution_update_caps_live_shell_preview_at_rolling_256_kib() {
        use super::{App, MAX_LIVE_SHELL_PREVIEW_BYTES};
        use crate::transcript::TranscriptItem;
        use pi_session::AgentSessionEvent;

        let mut app = App::for_test();
        app.apply_session_event(AgentSessionEvent::BashExecutionStart {
            id: "bash-1".to_string(),
            command: "yes 🦀".to_string(),
            exclude_from_context: false,
        });

        // Stream 2 MiB of multi-byte UTF-8 chunks across 256 updates (8 KiB each).
        let unit = "line-🦀-0123456789abcdef\n";
        let mut chunk = String::new();
        while chunk.len() < 8 * 1024 {
            chunk.push_str(unit);
        }
        let mut total_streamed = 0usize;
        while total_streamed < 2 * 1024 * 1024 {
            total_streamed += chunk.len();
            app.apply_session_event(AgentSessionEvent::BashExecutionUpdate {
                id: "bash-1".to_string(),
                request_id: None,
                stream: pi_shell::ShellStream::Stdout,
                delta: chunk.clone(),
            });
        }
        app.apply_session_event(AgentSessionEvent::BashExecutionUpdate {
            id: "bash-1".to_string(),
            request_id: None,
            stream: pi_shell::ShellStream::Stdout,
            delta: "FINAL_TAIL_MARKER\n".to_string(),
        });

        let Some(TranscriptItem::Shell { output, .. }) = app.transcript.items.last() else {
            panic!("expected live TranscriptItem::Shell");
        };
        assert!(
            output.len() <= MAX_LIVE_SHELL_PREVIEW_BYTES + 256,
            "live shell preview grew to {} bytes (max allowed {})",
            output.len(),
            MAX_LIVE_SHELL_PREVIEW_BYTES + 256
        );
        assert!(
            output.ends_with("FINAL_TAIL_MARKER\n"),
            "rolling live shell buffer must preserve the newest output tail"
        );
    }

    #[test]
    fn append_live_shell_output_handles_multibyte_utf8_at_newline_snap_boundary() {
        use super::{MAX_LIVE_SHELL_PREVIEW_BYTES, append_live_shell_output};

        // `'中'` is 3 UTF-8 bytes (`256 % 3 == 1`), so `start + 256` lands mid-character.
        let mut oversized = String::from("x");
        while oversized.len() < MAX_LIVE_SHELL_PREVIEW_BYTES + 512 {
            oversized.push('中');
        }
        let mut output = String::new();
        append_live_shell_output(&mut output, &oversized);
        assert!(output.ends_with('中'));

        // Also exercise the incremental `keep_start + 256` branch across all 3-byte alignments.
        for pad in 0..3 {
            let mut rolling = "a".repeat(MAX_LIVE_SHELL_PREVIEW_BYTES - pad);
            let tail = "中".repeat(200);
            append_live_shell_output(&mut rolling, &tail);
            assert!(rolling.ends_with('中'));
        }
    }
}
