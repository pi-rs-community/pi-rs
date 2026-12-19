//! [`TidyTranscriptMiddleware`] block cache, error dedupe, and transcript layout orchestration.

//! Whole-turn folding, `"pi-tidy:turn"` session persistence, LLM/tool timing & metrics,
//! final reply framing, anchored sub-agent delegate notices, and [`TidyTranscriptMiddleware`]
//! matching `Andy8647/pi-tidy` (`turns/turn-state.ts`, `turns/turn-view.ts`, `turns/delegate-notices.ts`).

use std::any::Any;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Instant;

use pi_core::{AgentEvent, Message, StopReason, StreamEvent};
use pi_plugin::PresentationIconSet;
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{
    AttachmentTransform, MarkdownOpts, NextTranscriptLayout, RenderedBlock, RenderedView,
    ThemeBgToken, ThemeToken, TranscriptAssistantSegment, TranscriptEntry, TranscriptEntryKind,
    TranscriptLayout, TranscriptMiddleware, TuiEffect, TuiHost, TuiLayoutEnv, TuiLifecycleEvent,
    TuiResetReason, TuiSpot, TuiSpotEvent,
};

use crate::config::{TidyCollapseTurns, TidyConfig};
use crate::icons::{COPIED_CHIP, COPY_CHIP};

use super::super::chrome::{
    ACTION_COPY_CHIP, ACTION_GROUP_HEADER, ACTION_GROUP_THOUGHT_ROW, ACTION_GROUP_TOOL_ROW,
    ACTION_NESTED_FOLD_ROW, ACTION_NOTICE_ROW, ACTION_QUOTE_CHIP, ACTION_SKILL_TOGGLE,
    ACTION_TURN_HEADER, GAP_PART, GAP_RUN, decode_copy_chip_payload, join_box_corners,
    make_copy_chip_spot, wrap_plain_lines,
};
use super::super::groups::{
    GroupEntry, THOUGHT_TICK_MS, collect_tool_group, is_hidden_job_notification, is_pinned_tool,
    next_group_is_open, render_standalone_thinking_segment, render_tool_group_block,
};
use super::super::state::TidyUiState;
use super::super::tools::{
    render_tidy_error_card, render_tidy_notice_card, render_tidy_notice_inline,
    render_tidy_shell_card, render_tidy_skill_invocation, render_tidy_summary_card,
    render_tidy_user_message,
};

use super::derive::{DerivedTurn, derive_turns, failed_last_index, is_turn_folded};
use super::render::{
    apply_open_turn_rail, open_turn_rail_spacer, render_anchored_notice_rows,
    render_final_reply_block, render_turn_summary_block, splice_padded_quote_chip,
};
use super::state::{TurnOutcome, TurnStore};

#[derive(Default)]
struct TidyBlockRenderCache {
    epoch_hash: u64,
    current: HashMap<u64, Option<RenderedBlock>>,
    previous: HashMap<u64, Option<RenderedBlock>>,
}

const MAX_TIDY_RENDER_CACHE_ENTRIES: usize = 2_048;

pub(crate) struct TidyTranscriptMiddleware {
    ui_state: Arc<TidyUiState>,
    render_cache: std::sync::RwLock<TidyBlockRenderCache>,
}

impl TidyTranscriptMiddleware {
    pub(crate) fn new(ui_state: Arc<TidyUiState>) -> Self {
        Self {
            ui_state,
            render_cache: std::sync::RwLock::new(TidyBlockRenderCache::default()),
        }
    }

    fn compute_cache_epoch(
        &self,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        copied_chip_id: Option<&str>,
    ) -> u64 {
        let theme = host.theme();
        let mut h = DefaultHasher::new();
        self.ui_state.config_revision().hash(&mut h);
        env.width.hash(&mut h);
        env.pad.hash(&mut h);
        env.tools_expanded.hash(&mut h);
        env.hide_thinking.hash(&mut h);
        std::mem::discriminant(&env.density).hash(&mut h);
        std::mem::discriminant(&env.icon_set).hash(&mut h);
        env.expand_hint.hash(&mut h);
        env.code_block_indent.hash(&mut h);
        env.hyperlinks.hash(&mut h);
        env.show_images.hash(&mut h);
        env.expanded_tool_max_lines.hash(&mut h);
        env.cwd().hash(&mut h);
        env.active_provider.hash(&mut h);
        env.active_model.hash(&mut h);
        copied_chip_id.hash(&mut h);
        theme.appearance().hash(&mut h);
        theme.ascii_only().hash(&mut h);
        theme.quantize_256().hash(&mut h);
        for token in [
            ThemeToken::Text,
            ThemeToken::Accent,
            ThemeToken::Border,
            ThemeToken::BorderAccent,
            ThemeToken::BorderMuted,
            ThemeToken::Muted,
            ThemeToken::Dim,
            ThemeToken::UserMessageText,
            ThemeToken::MdHeading,
            ThemeToken::MdCodeBlock,
            ThemeToken::SyntaxKeyword,
            ThemeToken::ToolDiffAdded,
            ThemeToken::ToolDiffRemoved,
        ] {
            theme.fg_color(token).hash(&mut h);
        }
        theme.bg(ThemeBgToken::SelectedBg).hash(&mut h);
        theme.bg(ThemeBgToken::UserMessageBg).hash(&mut h);
        theme.resolve_color("mdCodeBlockBg").hash(&mut h);
        theme.resolve_color("mdCodeBg").hash(&mut h);
        h.finish()
    }

    fn sync_cache_epoch(&self, epoch_hash: u64) {
        if let Ok(guard) = self.render_cache.read()
            && guard.epoch_hash == epoch_hash
        {
            return;
        }
        if let Ok(mut guard) = self.render_cache.write()
            && guard.epoch_hash != epoch_hash
        {
            guard.epoch_hash = epoch_hash;
            guard.current.clear();
            guard.previous.clear();
        }
    }

    fn cache_lookup(&self, epoch_hash: u64, block_key: u64) -> Option<Option<RenderedBlock>> {
        let guard = self.render_cache.read().ok()?;
        if guard.epoch_hash != epoch_hash {
            return None;
        }
        guard
            .current
            .get(&block_key)
            .or_else(|| guard.previous.get(&block_key))
            .cloned()
    }

    fn cache_store(&self, epoch_hash: u64, block_key: u64, value: &Option<RenderedBlock>) {
        if let Ok(mut guard) = self.render_cache.write()
            && guard.epoch_hash == epoch_hash
        {
            if guard.current.len() >= MAX_TIDY_RENDER_CACHE_ENTRIES {
                let promoted = std::mem::take(&mut guard.current);
                guard.previous = promoted;
            }
            guard.current.insert(block_key, value.clone());
        }
    }

    fn item_cache_key(
        &self,
        cfg: &TidyConfig,
        entries: &[TranscriptEntry],
        index: usize,
        width: usize,
        in_rail: bool,
        env: &TuiLayoutEnv<'_>,
    ) -> Option<u64> {
        let entry = entries.get(index)?;
        let minute_bucket = (cfg.user_message_time || !cfg.message_time_format.is_empty())
            .then_some(env.now_ms / 60_000);
        // Fast O(1) version-based key for real host TranscriptStore entries (`item_version != 0`),
        // avoiding hashing megabytes of historical message text on every frame.
        if entry.item_version != 0 {
            match &entry.kind {
                TranscriptEntryKind::Shell {
                    state: pi_plugin::ratatui::TranscriptShellState::Running,
                    ..
                }
                | TranscriptEntryKind::Assistant {
                    streaming: true, ..
                } => return None,
                TranscriptEntryKind::User { .. }
                | TranscriptEntryKind::Notice { .. }
                | TranscriptEntryKind::SkillInvocation { .. }
                | TranscriptEntryKind::Shell { .. }
                | TranscriptEntryKind::CompactionSummary { .. }
                | TranscriptEntryKind::BranchSummary { .. }
                | TranscriptEntryKind::Assistant { .. } => {}
                _ => return None,
            }
            let mut h = DefaultHasher::new();
            1u8.hash(&mut h);
            index.hash(&mut h);
            width.hash(&mut h);
            in_rail.hash(&mut h);
            entry.item_version.hash(&mut h);
            entry.meta_version.hash(&mut h);
            match &entry.kind {
                TranscriptEntryKind::User { .. } => {
                    1u8.hash(&mut h);
                    minute_bucket.hash(&mut h);
                }
                TranscriptEntryKind::SkillInvocation { .. } => {
                    2u8.hash(&mut h);
                    minute_bucket.hash(&mut h);
                    if entry.meta.skill_has_trailing_user
                        && let Some(next) = entries.get(index + 1)
                    {
                        next.item_version.hash(&mut h);
                        next.meta_version.hash(&mut h);
                    }
                }
                TranscriptEntryKind::Assistant {
                    thinking, segments, ..
                } => {
                    6u8.hash(&mut h);
                    let mut thought_idx = 0usize;
                    for seg in segments {
                        if let TranscriptAssistantSegment::Thinking(t) = seg
                            && !t.trim().is_empty()
                        {
                            self.ui_state
                                .thought_expanded(index, thought_idx)
                                .hash(&mut h);
                            thought_idx += 1;
                        }
                    }
                    if segments.is_empty() && !thinking.trim().is_empty() {
                        self.ui_state.thought_expanded(index, 0).hash(&mut h);
                    }
                }
                _ => {}
            }
            return Some(h.finish());
        }

        // Unversioned fallback (synthetic unit tests without TranscriptStore).
        let mut h = DefaultHasher::new();
        1u8.hash(&mut h);
        index.hash(&mut h);
        width.hash(&mut h);
        in_rail.hash(&mut h);
        entry.meta.hash(&mut h);
        match &entry.kind {
            TranscriptEntryKind::User { text } => {
                1u8.hash(&mut h);
                minute_bucket.hash(&mut h);
                text.hash(&mut h);
            }
            TranscriptEntryKind::SkillInvocation { name, content } => {
                2u8.hash(&mut h);
                minute_bucket.hash(&mut h);
                name.hash(&mut h);
                content.hash(&mut h);
                if entry.meta.skill_has_trailing_user
                    && let Some(TranscriptEntry {
                        kind: TranscriptEntryKind::User { text },
                        ..
                    }) = entries.get(index + 1)
                {
                    text.hash(&mut h);
                }
            }
            TranscriptEntryKind::Shell {
                command,
                output,
                excluded_from_context,
                state,
            } => {
                if matches!(state, pi_plugin::ratatui::TranscriptShellState::Running) {
                    return None;
                }
                3u8.hash(&mut h);
                command.hash(&mut h);
                output.hash(&mut h);
                excluded_from_context.hash(&mut h);
                match state {
                    pi_plugin::ratatui::TranscriptShellState::Running => unreachable!(),
                    pi_plugin::ratatui::TranscriptShellState::Finished {
                        exit_code,
                        cancelled,
                        timed_out,
                        truncated,
                    } => {
                        1u8.hash(&mut h);
                        exit_code.hash(&mut h);
                        cancelled.hash(&mut h);
                        timed_out.hash(&mut h);
                        truncated.hash(&mut h);
                    }
                    pi_plugin::ratatui::TranscriptShellState::Failed(msg) => {
                        2u8.hash(&mut h);
                        msg.hash(&mut h);
                    }
                }
            }
            TranscriptEntryKind::CompactionSummary {
                tokens_before,
                summary,
            } => {
                4u8.hash(&mut h);
                tokens_before.hash(&mut h);
                summary.hash(&mut h);
            }
            TranscriptEntryKind::BranchSummary { summary } => {
                5u8.hash(&mut h);
                summary.hash(&mut h);
            }
            TranscriptEntryKind::Notice { text } => {
                7u8.hash(&mut h);
                text.hash(&mut h);
            }
            TranscriptEntryKind::Assistant {
                text,
                thinking,
                segments,
                streaming,
                error,
            } => {
                if *streaming {
                    return None;
                }
                6u8.hash(&mut h);
                text.hash(&mut h);
                thinking.hash(&mut h);
                error.hash(&mut h);
                segments.len().hash(&mut h);
                let mut thought_idx = 0usize;
                for seg in segments {
                    match seg {
                        TranscriptAssistantSegment::Thinking(t) => {
                            0u8.hash(&mut h);
                            t.hash(&mut h);
                            if !t.trim().is_empty() {
                                self.ui_state
                                    .thought_expanded(index, thought_idx)
                                    .hash(&mut h);
                                thought_idx += 1;
                            }
                        }
                        TranscriptAssistantSegment::Text(t) => {
                            1u8.hash(&mut h);
                            t.hash(&mut h);
                        }
                    }
                }
                if segments.is_empty() && !thinking.trim().is_empty() {
                    self.ui_state.thought_expanded(index, 0).hash(&mut h);
                }
            }
            _ => return None,
        }
        Some(h.finish())
    }

    #[allow(clippy::too_many_arguments)]
    fn render_tidy_item_cached(
        &self,
        cache_epoch: Option<u64>,
        cfg: &TidyConfig,
        entries: &[TranscriptEntry],
        index: usize,
        width: usize,
        in_rail: bool,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> Option<RenderedBlock> {
        if let Some(epoch) = cache_epoch
            && let Some(block_key) = self.item_cache_key(cfg, entries, index, width, in_rail, env)
        {
            if let Some(hit) = self.cache_lookup(epoch, block_key) {
                return hit;
            }
            let rendered = self.render_tidy_item(cfg, entries, index, width, in_rail, env, host);
            self.cache_store(epoch, block_key, &rendered);
            return rendered;
        }
        self.render_tidy_item(cfg, entries, index, width, in_rail, env, host)
    }

    #[allow(clippy::too_many_arguments)]
    fn render_turn_summary_cached(
        &self,
        cache_epoch: Option<u64>,
        cfg: &TidyConfig,
        entries: &[TranscriptEntry],
        turn: &DerivedTurn,
        folded: bool,
        width: usize,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> RenderedBlock {
        let has_fixed_duration = turn.started_at_ms.is_none() || turn.ended_at_ms.is_some();
        let all_versioned = turn
            .item_indices
            .iter()
            .all(|&idx| entries.get(idx).is_some_and(|e| e.item_version != 0));
        if let Some(epoch) = cache_epoch
            && turn.outcome != TurnOutcome::Running
            && has_fixed_duration
            && all_versioned
        {
            let mut h = DefaultHasher::new();
            3u8.hash(&mut h);
            turn.key.hash(&mut h);
            turn.ordinal.hash(&mut h);
            folded.hash(&mut h);
            width.hash(&mut h);
            (turn.outcome as u8).hash(&mut h);
            turn.started_at_ms.hash(&mut h);
            turn.ended_at_ms.hash(&mut h);
            turn.tool_ms.hash(&mut h);
            turn.llm_ms.hash(&mut h);
            turn.llm_metrics.ttft_ms.map(f64::to_bits).hash(&mut h);
            turn.llm_metrics.tps.map(f64::to_bits).hash(&mut h);
            turn.delegates.completed.hash(&mut h);
            turn.delegates.failed.hash(&mut h);
            turn.delegates.other.hash(&mut h);
            turn.final_reply_index.hash(&mut h);
            turn.last_assistant_index.hash(&mut h);
            env.active_provider.hash(&mut h);
            turn.item_indices.len().hash(&mut h);
            turn.tool_indices.len().hash(&mut h);
            for &idx in &turn.item_indices {
                if let Some(entry) = entries.get(idx) {
                    idx.hash(&mut h);
                    entry.item_version.hash(&mut h);
                    entry.meta_version.hash(&mut h);
                }
            }
            let block_key = h.finish();
            if let Some(Some(hit)) = self.cache_lookup(epoch, block_key) {
                return hit;
            }
            let rendered = render_turn_summary_block(cfg, entries, turn, folded, width, env, host);
            self.cache_store(epoch, block_key, &Some(rendered.clone()));
            return rendered;
        }
        render_turn_summary_block(cfg, entries, turn, folded, width, env, host)
    }

    #[allow(clippy::too_many_arguments)]
    fn render_tool_group_cached(
        &self,
        cache_epoch: Option<u64>,
        cfg: &TidyConfig,
        entries: &[TranscriptEntry],
        group: &super::super::groups::ToolGroup,
        anchored_by_tool: &HashMap<String, Vec<super::derive::AnchoredDelegateNotice>>,
        width: usize,
        rail: Option<(usize, pi_plugin::ratatui::style::Style, bool)>,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> (RenderedBlock, Option<u64>) {
        let is_settled = group.member_indices.iter().all(|&idx| {
            entries.get(idx).is_some_and(|entry| {
                entry.item_version != 0
                    && match &entry.kind {
                        TranscriptEntryKind::Tool { state, .. } => matches!(
                            state,
                            pi_plugin::ratatui::TranscriptToolState::Succeeded
                                | pi_plugin::ratatui::TranscriptToolState::Failed(_)
                        ),
                        TranscriptEntryKind::Assistant { streaming, .. } => !*streaming,
                        _ => true,
                    }
            })
        });
        if let Some(epoch) = cache_epoch
            && is_settled
        {
            let mut h = DefaultHasher::new();
            if rail.is_some() { 5u8 } else { 4u8 }.hash(&mut h);
            group.key.hash(&mut h);
            width.hash(&mut h);
            self.ui_state
                .group_is_open(&group.key, cfg.group_open)
                .hash(&mut h);
            self.ui_state.tool_widget_revision().hash(&mut h);
            if let Some((pad, rail_style, ascii)) = rail {
                pad.hash(&mut h);
                rail_style.fg.hash(&mut h);
                ascii.hash(&mut h);
            }
            for &idx in &group.member_indices {
                if let Some(entry) = entries.get(idx) {
                    idx.hash(&mut h);
                    entry.item_version.hash(&mut h);
                    entry.meta_version.hash(&mut h);
                    match &entry.kind {
                        TranscriptEntryKind::Tool { id, .. } => {
                            let expanded_l2 = self.ui_state.group_tool_expanded(idx);
                            expanded_l2.hash(&mut h);
                            if expanded_l2 {
                                host.scroll_offset(idx as u64).hash(&mut h);
                            }
                            if let Some(notices) = anchored_by_tool.get(id.as_str()) {
                                notices.len().hash(&mut h);
                                if let Ok(rt) = self.ui_state.runtime.read() {
                                    for notice in notices {
                                        notice.key.hash(&mut h);
                                        rt.turn_store
                                            .open_notices
                                            .contains(&notice.key)
                                            .hash(&mut h);
                                    }
                                }
                            }
                        }
                        TranscriptEntryKind::Assistant {
                            thinking, segments, ..
                        } => {
                            let mut thought_idx = 0usize;
                            for seg in segments {
                                if let TranscriptAssistantSegment::Thinking(t) = seg
                                    && !t.trim().is_empty()
                                {
                                    self.ui_state
                                        .thought_expanded(idx, thought_idx)
                                        .hash(&mut h);
                                    thought_idx += 1;
                                }
                            }
                            if segments.is_empty() && !thinking.trim().is_empty() {
                                self.ui_state.thought_expanded(idx, 0).hash(&mut h);
                            }
                        }
                        _ => {}
                    }
                }
            }
            let block_key = h.finish();
            if let Some(Some(hit)) = self.cache_lookup(epoch, block_key) {
                return (hit, None);
            }
            let (mut group_block, delay) = render_tool_group_block(
                &self.ui_state,
                cfg,
                entries,
                group,
                anchored_by_tool,
                width,
                env,
                host,
            );
            if let Some((pad, rail_style, ascii)) = rail {
                group_block =
                    apply_open_turn_rail(&group_block, pad, rail_style, ascii, false, host);
            }
            if delay.is_none() {
                self.cache_store(epoch, block_key, &Some(group_block.clone()));
            }
            return (group_block, delay);
        }
        let (mut group_block, delay) = render_tool_group_block(
            &self.ui_state,
            cfg,
            entries,
            group,
            anchored_by_tool,
            width,
            env,
            host,
        );
        if let Some((pad, rail_style, ascii)) = rail {
            group_block = apply_open_turn_rail(&group_block, pad, rail_style, ascii, false, host);
        }
        (group_block, delay)
    }

    #[allow(clippy::too_many_arguments)]
    fn render_final_reply_cached(
        &self,
        cache_epoch: Option<u64>,
        cfg: &TidyConfig,
        entries: &[TranscriptEntry],
        index: usize,
        turn: &DerivedTurn,
        rail_open: bool,
        width: usize,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> Option<RenderedBlock> {
        if let Some(epoch) = cache_epoch
            && turn.outcome != TurnOutcome::Running
            && let Some(entry) = entries.get(index)
            && let TranscriptEntryKind::Assistant {
                text,
                segments,
                streaming: false,
                error,
                ..
            } = &entry.kind
        {
            let mut h = DefaultHasher::new();
            2u8.hash(&mut h);
            index.hash(&mut h);
            width.hash(&mut h);
            rail_open.hash(&mut h);
            turn.llm_metrics.ttft_ms.map(f64::to_bits).hash(&mut h);
            turn.llm_metrics.tps.map(f64::to_bits).hash(&mut h);
            if entry.item_version != 0 {
                entry.item_version.hash(&mut h);
                entry.meta_version.hash(&mut h);
            } else {
                entry.meta.hash(&mut h);
                text.hash(&mut h);
                error.hash(&mut h);
                segments.len().hash(&mut h);
                for seg in segments {
                    match seg {
                        TranscriptAssistantSegment::Thinking(_) => 0u8.hash(&mut h),
                        TranscriptAssistantSegment::Text(t) => {
                            1u8.hash(&mut h);
                            t.hash(&mut h);
                        }
                    }
                }
            }
            let block_key = h.finish();
            if let Some(hit) = self.cache_lookup(epoch, block_key) {
                return hit;
            }
            let rendered = render_final_reply_block(
                &self.ui_state,
                cfg,
                entries,
                index,
                turn,
                rail_open,
                width,
                env,
                host,
            );
            self.cache_store(epoch, block_key, &rendered);
            return rendered;
        }
        render_final_reply_block(
            &self.ui_state,
            cfg,
            entries,
            index,
            turn,
            rail_open,
            width,
            env,
            host,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn render_tidy_assistant_entry(
        &self,
        cfg: &TidyConfig,
        entries: &[TranscriptEntry],
        index: usize,
        width: usize,
        in_rail: bool,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> Option<RenderedBlock> {
        let entry = entries.get(index)?;
        let TranscriptEntryKind::Assistant {
            text,
            thinking,
            segments,
            streaming,
            error,
        } = &entry.kind
        else {
            return None;
        };
        if text.is_empty()
            && thinking.is_empty()
            && segments.is_empty()
            && *streaming
            && error.is_none()
        {
            return host.render_entry_default(index, width);
        }
        let fallback_segments;
        let ordered: &[TranscriptAssistantSegment] = if !segments.is_empty() {
            segments
        } else {
            let mut built = Vec::new();
            if !thinking.trim().is_empty() {
                built.push(TranscriptAssistantSegment::Thinking(
                    thinking.trim().to_string(),
                ));
            }
            if !text.trim().is_empty() {
                built.push(TranscriptAssistantSegment::Text(text.trim().to_string()));
            }
            fallback_segments = built;
            &fallback_segments
        };

        let theme = host.theme();
        let pad = if in_rail { 0 } else { env.pad };
        let chip_prefix = format!("msg:{index}");
        let copied_chip = self
            .ui_state
            .active_copied_chip(Instant::now())
            .map(|(id, _)| id);

        let mut lines: Vec<Line<'static>> = Vec::new();
        let mut spots: Vec<TuiSpot> = Vec::new();
        let mut attachment_parts: Vec<Arc<dyn Any + Send + Sync>> = Vec::new();
        let mut thought_seg_idx = 0usize;
        let mut text_seg_idx = 0usize;

        for segment in ordered {
            match segment {
                TranscriptAssistantSegment::Thinking(raw) => {
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let seg_idx = thought_seg_idx;
                    thought_seg_idx += 1;
                    let offset = lines.len();
                    let (t_lines, t_spots, t_attachments) = render_standalone_thinking_segment(
                        &self.ui_state,
                        cfg,
                        entries,
                        index,
                        seg_idx,
                        trimmed,
                        *streaming,
                        width,
                        env,
                        host,
                    );
                    if let Some(att) = host.transform_attachments(
                        t_attachments,
                        AttachmentTransform {
                            row_offset: offset,
                            ..AttachmentTransform::default()
                        },
                    ) {
                        attachment_parts.push(att);
                    }
                    for mut spot in t_spots {
                        spot.line += offset;
                        spots.push(spot);
                    }
                    lines.extend(t_lines);
                }
                TranscriptAssistantSegment::Text(raw) => {
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let seg_prefix = if text_seg_idx == 0 {
                        chip_prefix.clone()
                    } else {
                        format!("{chip_prefix}:t{text_seg_idx}")
                    };
                    text_seg_idx += 1;
                    if !lines.is_empty() {
                        lines.push(Line::default());
                    }
                    let offset = lines.len();
                    let rendered = host.render_markdown(
                        trimmed,
                        MarkdownOpts {
                            width: Some(width),
                            padding_x: pad,
                            padding_y: 0,
                            code_block_indent: env.code_block_indent,
                            default_style: None,
                            hyperlinks: env.hyperlinks,
                            streaming: *streaming,
                            allow_mermaid: true,
                            show_images: env.show_images,
                            chip_prefix: Some(&seg_prefix),
                            run_middleware: true,
                        },
                    );
                    if let Some(att) = host.transform_attachments(
                        rendered.host_attachments,
                        AttachmentTransform {
                            row_offset: offset,
                            ..AttachmentTransform::default()
                        },
                    ) {
                        attachment_parts.push(att);
                    }
                    let mut seg_lines = rendered.lines;
                    for spot in rendered.spots {
                        if spot.action_id == ACTION_QUOTE_CHIP {
                            if let Some((q_chip_id, q_text)) =
                                decode_copy_chip_payload(&spot.payload)
                            {
                                let is_copied = copied_chip.as_deref() == Some(q_chip_id.as_str());
                                let glyph = if is_copied { COPIED_CHIP } else { COPY_CHIP };
                                let chip_style = if is_copied {
                                    theme.fg(ThemeToken::Success)
                                } else {
                                    theme.fg(ThemeToken::Muted)
                                };
                                if let Some(line) = seg_lines.get_mut(spot.line)
                                    && splice_padded_quote_chip(line, pad, glyph, chip_style)
                                {
                                    spots.push(make_copy_chip_spot(
                                        offset + spot.line,
                                        pad - 1,
                                        pad,
                                        &q_chip_id,
                                        &q_text,
                                    ));
                                }
                            }
                        } else {
                            let mut shifted = spot;
                            shifted.line += offset;
                            spots.push(shifted);
                        }
                    }
                    lines.extend(seg_lines);
                }
            }
        }

        if let Some(err) = error.as_deref().filter(|e| !e.trim().is_empty()) {
            if !lines.is_empty() {
                lines.push(Line::default());
            }
            let inner_w = width.saturating_sub(pad.saturating_mul(2)).max(1);
            let pad_str = " ".repeat(pad);
            for mut err_line in wrap_plain_lines(err, theme.fg(ThemeToken::Error), inner_w) {
                if pad > 0 {
                    err_line.spans.insert(0, Span::raw(pad_str.clone()));
                }
                lines.push(err_line);
            }
        }

        if lines.is_empty() {
            return None;
        }
        Some(RenderedBlock {
            transcript_index: Some(index),
            extension_index: None,
            group_key: None,
            lines: Arc::new(lines),
            spots: Arc::new(spots),
            scroll_regions: Arc::new(Vec::new()),
            background_spans: Arc::new(Vec::new()),
            is_prompt_boundary: true,
            working: false,
            gap_before: None,
            host_attachments: host.merge_attachments(attachment_parts),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn render_tidy_item(
        &self,
        cfg: &TidyConfig,
        entries: &[TranscriptEntry],
        index: usize,
        width: usize,
        in_rail: bool,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> Option<RenderedBlock> {
        let entry = entries.get(index)?;
        match &entry.kind {
            TranscriptEntryKind::User { text } => {
                if let Some(view) = render_tidy_user_message(
                    &self.ui_state,
                    cfg,
                    index,
                    text,
                    text,
                    entry.meta.timestamp_ms,
                    width,
                    env,
                    host,
                ) {
                    let mut block = RenderedBlock::from_view(Some(index), view);
                    block.is_prompt_boundary = true;
                    return Some(block);
                }
                host.render_entry_default(index, width)
            }
            TranscriptEntryKind::SkillInvocation { name, content } => {
                let paired_user = entry
                    .meta
                    .skill_has_trailing_user
                    .then(|| entries.get(index + 1))
                    .flatten()
                    .and_then(|next| match &next.kind {
                        TranscriptEntryKind::User { text } => Some(text.as_str()),
                        _ => None,
                    });
                let view = render_tidy_skill_invocation(
                    &self.ui_state,
                    cfg,
                    index,
                    name,
                    content,
                    paired_user,
                    entry.meta.expanded,
                    entry.meta.timestamp_ms,
                    width,
                    env,
                    host,
                );
                let mut block = RenderedBlock::from_view(Some(index), view);
                block.is_prompt_boundary = true;
                Some(block)
            }
            TranscriptEntryKind::Shell {
                command,
                output,
                excluded_from_context,
                state,
            } if width >= 6 => {
                let view = render_tidy_shell_card(
                    cfg,
                    command,
                    output,
                    *excluded_from_context,
                    state,
                    entry.meta.expanded,
                    width,
                    env,
                    host,
                );
                Some(RenderedBlock::from_view(Some(index), view))
            }
            TranscriptEntryKind::CompactionSummary {
                tokens_before,
                summary,
            } if cfg.frame_messages => {
                let formatted = format_with_commas(*tokens_before);
                let view = render_tidy_summary_card(
                    cfg,
                    "compaction",
                    &format!("Compacted from {formatted} tokens"),
                    &format!("**Compacted from {formatted} tokens**\n\n{summary}"),
                    entry.meta.expanded,
                    width,
                    env,
                    host,
                );
                Some(RenderedBlock::from_view(Some(index), view))
            }
            TranscriptEntryKind::BranchSummary { summary } if cfg.frame_messages => {
                let view = render_tidy_summary_card(
                    cfg,
                    "branch",
                    "Branch summary",
                    &format!("**Branch Summary**\n\n{summary}"),
                    entry.meta.expanded,
                    width,
                    env,
                    host,
                );
                Some(RenderedBlock::from_view(Some(index), view))
            }
            TranscriptEntryKind::Notice { text }
                if cfg.frame_messages && width >= 6 && dedupe_error_text(entry).is_none() =>
            {
                let normalized = text.replace("\r\n", "\n").replace('\r', "");
                let trimmed = normalized.trim();
                if trimmed.is_empty() {
                    return host.render_entry_default(index, width);
                }
                let view = if trimmed.contains('\n') {
                    render_tidy_notice_card(&self.ui_state, cfg, index, text, width, env, host)
                } else {
                    render_tidy_notice_inline(cfg, text, width, env, host)
                };
                Some(RenderedBlock::from_view(Some(index), view))
            }
            TranscriptEntryKind::Assistant { .. } => {
                self.render_tidy_assistant_entry(cfg, entries, index, width, in_rail, env, host)
            }
            _ => host.render_entry_default(index, width),
        }
    }
}

fn format_with_commas(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (idx, ch) in digits.chars().rev().enumerate() {
        if idx > 0 && idx % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}

fn dedupe_error_text(entry: &TranscriptEntry) -> Option<String> {
    match &entry.kind {
        TranscriptEntryKind::Notice { text } => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            let is_err = entry.meta.is_error
                || trimmed.starts_with("Error:")
                || trimmed.starts_with("Retry failed after ");
            is_err.then(|| trimmed.to_string())
        }
        TranscriptEntryKind::Assistant {
            text,
            thinking,
            streaming: false,
            error: Some(err),
            ..
        } => {
            if !text.trim().is_empty() || !thinking.trim().is_empty() {
                return None;
            }
            if entry.meta.has_tool_calls || entry.meta.stop_reason.as_deref() == Some("aborted") {
                return None;
            }
            let trimmed = err.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        _ => None,
    }
}

impl TranscriptMiddleware for TidyTranscriptMiddleware {
    fn state_revision(&self) -> u64 {
        self.ui_state.revision()
    }

    fn item_dynamic_stamp(
        &self,
        entries: &[TranscriptEntry],
        index: usize,
        env: &TuiLayoutEnv<'_>,
    ) -> Option<u64> {
        let (enabled, user_message_time) = self.ui_state.stamp_flags();
        if !enabled {
            return None;
        }
        let entry = entries.get(index)?;
        let mut hasher = DefaultHasher::new();
        match &entry.kind {
            TranscriptEntryKind::User { .. } => {
                if !user_message_time {
                    return None;
                }
                (env.now_ms / 60_000).hash(&mut hasher);
                Some(hasher.finish().max(1))
            }
            TranscriptEntryKind::SkillInvocation { .. } => {
                let mut any = false;
                if user_message_time {
                    (env.now_ms / 60_000).hash(&mut hasher);
                    any = true;
                }
                if let Some(next) = entries.get(index + 1)
                    && let TranscriptEntryKind::User { text } = &next.kind
                {
                    if next.item_version != 0 {
                        next.item_version.hash(&mut hasher);
                    } else {
                        text.hash(&mut hasher);
                    }
                    any = true;
                }
                any.then(|| hasher.finish().max(1))
            }
            TranscriptEntryKind::Assistant {
                streaming: true, ..
            } => {
                if let Ok(rt) = self.ui_state.runtime.read()
                    && let Some(&(chars, at)) = rt.thought_growth.get(&index)
                {
                    chars.hash(&mut hasher);
                    ((at.elapsed().as_millis() as u64) / THOUGHT_TICK_MS).hash(&mut hasher);
                    env.animation_frame.hash(&mut hasher);
                }
                Some(hasher.finish().max(1))
            }
            _ => None,
        }
    }

    fn layout(
        &self,
        entries: &[TranscriptEntry],
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        next: NextTranscriptLayout<'_>,
    ) -> TranscriptLayout {
        let cfg = self.ui_state.config();
        if !cfg.enabled {
            return next(entries, env, host);
        }

        let now = Instant::now();
        let mut next_repaint_ms: Option<u64> = None;
        let mut note_repaint = |ms: u64| {
            let clamped = ms.max(16);
            next_repaint_ms = Some(next_repaint_ms.map_or(clamped, |cur| cur.min(clamped)));
        };

        let copied_chip_id = self.ui_state.active_copied_chip(now).map(|(id, rem_ms)| {
            note_repaint(rem_ms);
            id
        });
        let cache_epoch = Some({
            let epoch = self.compute_cache_epoch(env, host, copied_chip_id.as_deref());
            self.sync_cache_epoch(epoch);
            epoch
        });

        // Update live thinking growth timestamps for streaming assistant entries.
        if let Ok(mut rt) = self.ui_state.runtime.write() {
            for entry in entries {
                if let TranscriptEntryKind::Assistant {
                    thinking,
                    segments,
                    streaming: true,
                    ..
                } = &entry.kind
                {
                    let len = if segments.is_empty() {
                        thinking.len()
                    } else {
                        segments
                            .iter()
                            .map(|s| match s {
                                TranscriptAssistantSegment::Thinking(t) => t.len(),
                                TranscriptAssistantSegment::Text(_) => 0,
                            })
                            .sum()
                    };
                    if len > 0 {
                        let grew = rt
                            .thought_growth
                            .get(&entry.index)
                            .is_none_or(|&(prev, _)| len > prev);
                        if grew {
                            rt.thought_growth.insert(entry.index, (len, now));
                        }
                    }
                }
            }
        }

        let derived = {
            let rt = self.ui_state.runtime.read().ok();
            let empty_store = TurnStore::default();
            let store_ref = rt.as_ref().map_or(&empty_store, |r| &r.turn_store);
            derive_turns(store_ref, &cfg, entries, env)
        };

        // Snapshot collapsible turn ordinals for `/tidy turn [N|last]`.
        if let Ok(mut rt) = self.ui_state.runtime.write() {
            rt.last_turns = derived
                .turns
                .iter()
                .filter(|t| t.has_process && t.ordinal > 0)
                .map(|t| {
                    let folded = is_turn_folded(&rt.turn_store, &cfg, t);
                    (t.ordinal, t.key.clone(), folded)
                })
                .collect();
        }

        let theme = host.theme();
        let width = env.width.max(1);
        let pad = 0usize;
        let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
        let fold_groups = cfg.group_tools;
        let collapse_turns_on = cfg.collapse_turns != TidyCollapseTurns::Off;
        let dedupe_errors = cfg.dedupe_errors;
        let anchored_by_tool = &derived.anchored_by_tool;

        let mut blocks: Vec<RenderedBlock> = Vec::with_capacity(entries.len());
        let mut rendered_turns: HashSet<usize> = HashSet::new();
        let mut prev_was_open_group = false;
        let mut i = 0usize;

        while i < entries.len() {
            // Unified /skill:<name> prompt adopted its immediately following User(msg).
            if i > 0
                && matches!(entries[i].kind, TranscriptEntryKind::User { .. })
                && matches!(
                    entries[i - 1].kind,
                    TranscriptEntryKind::SkillInvocation { .. }
                )
                && entries[i - 1].meta.skill_has_trailing_user
            {
                i += 1;
                continue;
            }

            if is_hidden_job_notification(&cfg, &entries[i]) {
                i += 1;
                continue;
            }

            if derived.claimed_notice_indices.contains(&i) {
                i += 1;
                continue;
            }

            // Whole-turn folding & final reply framing.
            if let Some(&turn_slot) = derived.turn_by_item.get(&i) {
                let turn = &derived.turns[turn_slot];
                if collapse_turns_on && turn.has_process {
                    if !rendered_turns.insert(turn_slot) {
                        i += 1;
                        continue;
                    }
                    let folded = self
                        .ui_state
                        .runtime
                        .read()
                        .ok()
                        .is_some_and(|rt| is_turn_folded(&rt.turn_store, &cfg, turn));
                    let mut summary_block = self.render_turn_summary_cached(
                        cache_epoch,
                        &cfg,
                        entries,
                        turn,
                        folded,
                        width,
                        env,
                        host,
                    );
                    summary_block.gap_before =
                        Some(if turn.root_index.is_none() && !blocks.is_empty() {
                            GAP_RUN
                        } else {
                            GAP_PART
                        });
                    blocks.push(summary_block);

                    if folded {
                        let visible_idx = if turn.outcome == TurnOutcome::Running {
                            turn.latest_text_index
                        } else {
                            turn.final_reply_index
                                .or_else(|| failed_last_index(entries, turn))
                        };
                        if let Some(vidx) = visible_idx {
                            let folded_gap = if cfg.folded_reply_gap { GAP_PART } else { 0 };
                            if Some(vidx) == turn.final_reply_index
                                && let Some(mut reply_block) = self.render_final_reply_cached(
                                    cache_epoch,
                                    &cfg,
                                    entries,
                                    vidx,
                                    turn,
                                    false,
                                    width,
                                    env,
                                    host,
                                )
                            {
                                reply_block.gap_before = Some(folded_gap);
                                blocks.push(reply_block);
                            } else if let Some(mut block) = self.render_tidy_item_cached(
                                cache_epoch,
                                &cfg,
                                entries,
                                vidx,
                                width,
                                false,
                                env,
                                host,
                            ) {
                                block.gap_before = Some(folded_gap);
                                blocks.push(block);
                            }
                        }
                    } else {
                        let rail_style = theme.resolve_color_or(
                            &cfg.message_border_colors.assistant,
                            ThemeToken::Border,
                        );
                        // Tool groups bring their own 1-cell lead (`" ▾"` / `" │"`), so they use
                        // 1 cell for the rail (`TURN_RAIL_CELLS`). Boxes and intermediate prose
                        // start at col `pad` and take 2 cells (`"│ "`, `TURN_RAIL_BOX_CELLS`) so
                        // their left edge clears the open-turn rail and aligns with group rails.
                        let rail_width = width.saturating_sub(1).max(4);
                        let rail_box_width = width.saturating_sub(2).max(4);
                        let final_idx = (turn.outcome != TurnOutcome::Running)
                            .then_some(turn.final_reply_index)
                            .flatten();
                        let process_indices: Vec<usize> = turn
                            .item_indices
                            .iter()
                            .copied()
                            .filter(|&idx| {
                                Some(idx) != final_idx
                                    && !derived.claimed_notice_indices.contains(&idx)
                                    && !is_hidden_job_notification(&cfg, &entries[idx])
                            })
                            .collect();

                        let mut step_emitted = false;
                        let mut turn_prev_open_group = false;
                        let mut p = 0usize;
                        while p < process_indices.len() {
                            let idx = process_indices[p];
                            if fold_groups {
                                let (group, next_global) = collect_tool_group(&cfg, entries, idx);
                                if let Some(mut group) = group {
                                    if let Some(fidx) = final_idx {
                                        group.entries.retain(|e| match e {
                                            GroupEntry::Carrier { index, .. }
                                            | GroupEntry::Tool { index } => *index < fidx,
                                        });
                                        group.tool_indices.retain(|&ti| ti < fidx);
                                        group.member_indices.retain(|&mi| mi < fidx);
                                    }
                                    if !group.tool_indices.is_empty() {
                                        let is_open =
                                            self.ui_state.group_is_open(&group.key, cfg.group_open);
                                        let (group_block, delay) = self.render_tool_group_cached(
                                            cache_epoch,
                                            &cfg,
                                            entries,
                                            &group,
                                            anchored_by_tool,
                                            rail_width,
                                            Some((pad, rail_style, ascii)),
                                            env,
                                            host,
                                        );
                                        if let Some(ms) = delay {
                                            note_repaint(ms);
                                        }
                                        if step_emitted && !turn_prev_open_group {
                                            blocks.push(open_turn_rail_spacer(
                                                pad, rail_style, ascii,
                                            ));
                                        }
                                        blocks.push(group_block);
                                        step_emitted = true;
                                        turn_prev_open_group = is_open;
                                        while p < process_indices.len()
                                            && process_indices[p] < next_global
                                        {
                                            p += 1;
                                        }
                                        continue;
                                    }
                                }
                            }

                            if let Some(mut step_block) = self.render_tidy_item_cached(
                                cache_epoch,
                                &cfg,
                                entries,
                                idx,
                                rail_box_width,
                                true,
                                env,
                                host,
                            ) {
                                let is_pinned = fold_groups && is_pinned_tool(&cfg, &entries[idx]);
                                let has_anchored_notices = match &entries[idx].kind {
                                    TranscriptEntryKind::Tool { id, .. } => {
                                        anchored_by_tool.contains_key(id.as_str())
                                    }
                                    _ => false,
                                };
                                let below_open = is_pinned
                                    && !has_anchored_notices
                                    && process_indices.get(p + 1).is_some_and(|&next_i| {
                                        next_group_is_open(&self.ui_state, &cfg, entries, next_i)
                                    });
                                let above_open = is_pinned && turn_prev_open_group;
                                if above_open || below_open {
                                    let mut lines_vec = (*step_block.lines).clone();
                                    join_box_corners(&mut lines_vec, above_open, below_open);
                                    step_block.lines = Arc::new(lines_vec);
                                }
                                if step_emitted && !above_open {
                                    blocks.push(open_turn_rail_spacer(pad, rail_style, ascii));
                                }
                                blocks.push(apply_open_turn_rail(
                                    &step_block,
                                    pad,
                                    rail_style,
                                    ascii,
                                    true,
                                    host,
                                ));
                                step_emitted = true;
                                turn_prev_open_group = below_open;

                                if let TranscriptEntryKind::Tool { id, .. } = &entries[idx].kind
                                    && let Some(notices) = anchored_by_tool.get(id.as_str())
                                {
                                    let prefix = format!("{}  ", " ".repeat(pad));
                                    let (n_lines, n_spots, n_attachments) =
                                        render_anchored_notice_rows(
                                            &self.ui_state,
                                            &cfg,
                                            notices,
                                            false,
                                            &prefix,
                                            pad,
                                            rail_box_width,
                                            env,
                                            host,
                                        );
                                    if !n_lines.is_empty() {
                                        let n_block = RenderedBlock::from_view(
                                            Some(idx),
                                            RenderedView {
                                                lines: n_lines,
                                                spots: n_spots,
                                                scroll_regions: Vec::new(),
                                                background_spans: Vec::new(),
                                                host_attachments: n_attachments,
                                            },
                                        );
                                        blocks.push(apply_open_turn_rail(
                                            &n_block, pad, rail_style, ascii, true, host,
                                        ));
                                    }
                                }
                            }
                            p += 1;
                        }

                        if let Some(fidx) = final_idx {
                            if step_emitted {
                                blocks.push(open_turn_rail_spacer(pad, rail_style, ascii));
                            }
                            if let Some(mut reply_block) = self.render_final_reply_cached(
                                cache_epoch,
                                &cfg,
                                entries,
                                fidx,
                                turn,
                                true,
                                width,
                                env,
                                host,
                            ) {
                                reply_block.gap_before = Some(0);
                                blocks.push(reply_block);
                            } else if let Some(mut block) = self.render_tidy_item_cached(
                                cache_epoch,
                                &cfg,
                                entries,
                                fidx,
                                width,
                                false,
                                env,
                                host,
                            ) {
                                block.gap_before = Some(0);
                                blocks.push(block);
                            }
                        }
                    }
                    prev_was_open_group = false;
                    i += 1;
                    continue;
                }

                if Some(i) == turn.final_reply_index
                    && let Some(mut reply_block) = self.render_final_reply_cached(
                        cache_epoch,
                        &cfg,
                        entries,
                        i,
                        turn,
                        false,
                        width,
                        env,
                        host,
                    )
                {
                    reply_block.gap_before = Some(GAP_PART);
                    blocks.push(reply_block);
                    prev_was_open_group = false;
                    i += 1;
                    continue;
                }
            }

            // Deduplicate consecutive identical error rows.
            if dedupe_errors && let Some(first_err) = dedupe_error_text(&entries[i]) {
                let mut j = i + 1;
                let mut count = 1usize;
                let mut display_err = first_err;
                while j < entries.len() {
                    if let Some(next_err) = dedupe_error_text(&entries[j]) {
                        if next_err == display_err {
                            count += 1;
                            j += 1;
                            continue;
                        }
                        if next_err.starts_with("Retry failed after ")
                            && next_err.contains(display_err.trim_start_matches("Error: "))
                        {
                            display_err = next_err;
                            count = 1;
                            j += 1;
                            continue;
                        }
                    }
                    break;
                }
                let view = render_tidy_error_card(&cfg, &display_err, count, width, env, host);
                let mut err_block = RenderedBlock::from_view(Some(i), view);
                err_block.gap_before = Some(GAP_PART);
                blocks.push(err_block);
                prev_was_open_group = false;
                i = j;
                continue;
            }

            // 3-level tidy tool & carrier-thinking groups.
            if fold_groups {
                let (group, next_idx) = collect_tool_group(&cfg, entries, i);
                if let Some(group) = group {
                    let is_open = self.ui_state.group_is_open(&group.key, cfg.group_open);
                    let (mut group_block, delay) = self.render_tool_group_cached(
                        cache_epoch,
                        &cfg,
                        entries,
                        &group,
                        anchored_by_tool,
                        width,
                        None,
                        env,
                        host,
                    );
                    if let Some(ms) = delay {
                        note_repaint(ms);
                    }
                    group_block.gap_before = Some(if prev_was_open_group { 0 } else { GAP_PART });
                    blocks.push(group_block);
                    prev_was_open_group = is_open;
                    i = next_idx;
                    continue;
                }
            }

            if let Some(mut block) =
                self.render_tidy_item_cached(cache_epoch, &cfg, entries, i, width, false, env, host)
            {
                let is_run_start = matches!(
                    entries[i].kind,
                    TranscriptEntryKind::User { .. } | TranscriptEntryKind::SkillInvocation { .. }
                );
                let gap = if is_run_start && !blocks.is_empty() {
                    GAP_RUN
                } else {
                    GAP_PART
                };
                // Outside an open-turn rail, group gutters sit at `pad + 1` while full-width
                // pinned boxes start at `pad`, so their corners stay unjoined.
                block.gap_before = Some(gap);
                blocks.push(block);
                prev_was_open_group = false;
            } else {
                prev_was_open_group = false;
            }
            i += 1;
        }

        TranscriptLayout {
            blocks,
            next_repaint_in_ms: next_repaint_ms,
        }
    }

    fn on_spot_event(
        &self,
        spot: &TuiSpot,
        event: TuiSpotEvent,
        entries: &[TranscriptEntry],
        env: &TuiLayoutEnv<'_>,
    ) -> TuiEffect {
        let TuiSpotEvent::Click = event;
        let cfg = self.ui_state.config();
        match spot.action_id.as_str() {
            ACTION_COPY_CHIP => {
                if let Some((chip_id, text)) = decode_copy_chip_payload(&spot.payload) {
                    self.ui_state.set_copied_chip(chip_id);
                    return TuiEffect::CopyToClipboard {
                        text,
                        notice: Some("Copied to clipboard".to_string()),
                    };
                }
                TuiEffect::None
            }
            ACTION_TURN_HEADER => {
                if let Ok(mut rt) = self.ui_state.runtime.write() {
                    let derived = derive_turns(&rt.turn_store, &cfg, entries, env);
                    let currently_folded = derived
                        .turns
                        .iter()
                        .find(|t| t.key == spot.payload)
                        .is_none_or(|t| is_turn_folded(&rt.turn_store, &cfg, t));
                    rt.turn_store.toggle_turn(&spot.payload, currently_folded);
                }
                self.ui_state.bump_revision();
                TuiEffect::Handled
            }
            ACTION_NOTICE_ROW => {
                if let Ok(mut rt) = self.ui_state.runtime.write() {
                    rt.turn_store.toggle_notice(&spot.payload);
                }
                self.ui_state.bump_revision();
                TuiEffect::Handled
            }
            ACTION_GROUP_HEADER => {
                self.ui_state.toggle_group(&spot.payload);
                TuiEffect::Handled
            }
            ACTION_GROUP_TOOL_ROW => {
                if let Some((group_key, idx_str)) = spot.payload.split_once('\n')
                    && let Ok(index) = idx_str.parse::<usize>()
                {
                    self.ui_state.toggle_group_tool(group_key, index);
                    if !self.ui_state.group_tool_expanded(index) {
                        return TuiEffect::batch(vec![
                            TuiEffect::Handled,
                            TuiEffect::ResetScroll { key: index as u64 },
                        ]);
                    }
                    return TuiEffect::Handled;
                }
                TuiEffect::None
            }
            ACTION_GROUP_THOUGHT_ROW => {
                let mut parts = spot.payload.splitn(3, '\n');
                if let (Some(group_key), Some(idx_s), Some(seg_s)) =
                    (parts.next(), parts.next(), parts.next())
                    && let (Ok(idx), Ok(seg)) = (idx_s.parse::<usize>(), seg_s.parse::<usize>())
                {
                    self.ui_state.toggle_thought(group_key, idx, seg);
                    return TuiEffect::Handled;
                }
                TuiEffect::None
            }
            ACTION_NESTED_FOLD_ROW => {
                if let Some((idx_s, section_id)) = spot.payload.split_once('\n')
                    && let Ok(idx) = idx_s.parse::<usize>()
                {
                    self.ui_state.toggle_folded_section(idx, section_id);
                    if !self.ui_state.section_is_open(idx, section_id) {
                        return TuiEffect::batch(vec![
                            TuiEffect::Handled,
                            TuiEffect::ResetScroll { key: idx as u64 },
                        ]);
                    }
                    return TuiEffect::Handled;
                }
                TuiEffect::None
            }
            ACTION_SKILL_TOGGLE => {
                if let Ok(index) = spot.payload.parse::<usize>() {
                    return TuiEffect::ToggleItem {
                        transcript_index: index,
                    };
                }
                TuiEffect::None
            }
            _ => TuiEffect::None,
        }
    }

    fn on_tui_event(&self, event: TuiLifecycleEvent<'_>, now_ms: i64) {
        match event {
            TuiLifecycleEvent::Agent(agent_event) => {
                if let Ok(mut rt) = self.ui_state.runtime.write() {
                    match agent_event {
                        AgentEvent::AgentStart | AgentEvent::TurnStart => {
                            rt.turn_store.begin(now_ms);
                        }
                        AgentEvent::MessageStart {
                            message: Message::Assistant(msg),
                        } => {
                            let key = format!(
                                "assistant:{}:{}:{}",
                                msg.timestamp_ms,
                                msg.provider.as_str(),
                                msg.model.as_str()
                            );
                            rt.turn_store.note_assistant_start(key, now_ms);
                        }
                        AgentEvent::MessageUpdate { update, .. } => {
                            if matches!(
                                update.as_ref(),
                                StreamEvent::TextDelta { .. } | StreamEvent::ThinkingDelta { .. }
                            ) {
                                rt.turn_store.note_first_token(now_ms);
                            }
                        }
                        AgentEvent::MessageEnd {
                            message: Message::Assistant(msg),
                        } => {
                            let key = format!(
                                "assistant:{}:{}:{}",
                                msg.timestamp_ms,
                                msg.provider.as_str(),
                                msg.model.as_str()
                            );
                            let stop_str = match msg.stop_reason {
                                StopReason::Error => Some("error".to_string()),
                                StopReason::Aborted => Some("aborted".to_string()),
                                StopReason::Length => Some("length".to_string()),
                                StopReason::ToolUse => Some("toolUse".to_string()),
                                StopReason::Stop => Some("stop".to_string()),
                                _ => None,
                            };
                            rt.turn_store.note_assistant_end(
                                key,
                                msg.duration_ms.map(|ms| ms as f64),
                                Some(msg.usage.output),
                                stop_str,
                            );
                        }
                        AgentEvent::ToolExecutionStart { tool_call_id, .. } => {
                            rt.turn_store.tool_start(tool_call_id.as_str(), now_ms);
                        }
                        AgentEvent::ToolExecutionEnd { tool_call_id, .. } => {
                            rt.turn_store.tool_end(tool_call_id.as_str(), now_ms);
                        }
                        _ => {}
                    }
                }
            }
            TuiLifecycleEvent::AgentSettled { aborted, entries } => {
                if let Ok(mut rt) = self.ui_state.runtime.write() {
                    rt.turn_store.settle(entries, aborted, now_ms);
                }
                self.ui_state.bump_revision();
            }
            TuiLifecycleEvent::EntryAppended { entry, .. } => {
                let restored = self
                    .ui_state
                    .runtime
                    .write()
                    .ok()
                    .is_some_and(|mut rt| rt.turn_store.restore_session_entry(entry));
                if restored {
                    self.ui_state.bump_revision();
                }
            }
            TuiLifecycleEvent::SessionLoaded {
                session_entries, ..
            } => {
                if let Ok(mut rt) = self.ui_state.runtime.write() {
                    rt.turn_store.clear();
                    for entry in session_entries {
                        rt.turn_store.restore_session_entry(entry);
                    }
                }
                self.ui_state.bump_revision();
            }
            TuiLifecycleEvent::UsageRecorded(_) => {}
            TuiLifecycleEvent::Reset(reason) => match reason {
                TuiResetReason::NewSession | TuiResetReason::Resume | TuiResetReason::Clear => {
                    self.ui_state.reset_view_state(true);
                }
                TuiResetReason::ToolsExpandToggled(expanded) => {
                    self.ui_state.set_tools_expanded(expanded);
                }
            },
        }
    }

    fn drain_effects(&self) -> Vec<TuiEffect> {
        self.ui_state.drain_effects()
    }
}

#[cfg(test)]
mod tests {
    use super::super::render::format_turn_metrics;
    use super::super::state::{SavedTurn, TurnLlmMetrics, union_ms};
    use super::*;

    #[test]
    fn union_ms_merges_overlapping_intervals() {
        assert_eq!(union_ms(&[]), 0);
        assert_eq!(union_ms(&[(100, 300), (200, 500), (600, 700)]), 500);
        assert_eq!(union_ms(&[(500, 700), (100, 600)]), 600);
    }

    #[test]
    fn format_turn_metrics_formats_ttft_and_tps() {
        assert_eq!(
            format_turn_metrics(TurnLlmMetrics {
                ttft_ms: Some(1_200.0),
                tps: Some(48.54),
            }),
            "TTFT 1.2s · 48.5 tok/s"
        );
        assert_eq!(
            format_turn_metrics(TurnLlmMetrics {
                ttft_ms: Some(420.0),
                tps: Some(125.4),
            }),
            "TTFT 420ms · 125 tok/s"
        );
        assert_eq!(format_turn_metrics(TurnLlmMetrics::default()), "");
    }

    #[test]
    fn saved_turn_roundtrips_camel_case_wire_format() {
        let saved = SavedTurn {
            keys: vec!["user:1::".into(), "assistant:2:openai:gpt-5".into()],
            started_at: 1_000,
            ended_at: 13_000,
            outcome: TurnOutcome::Completed,
            tool_ms: Some(4_500),
        };
        let json = serde_json::to_value(&saved).unwrap();
        assert_eq!(json["startedAt"], 1_000);
        assert_eq!(json["endedAt"], 13_000);
        assert_eq!(json["outcome"], "completed");
        assert_eq!(json["toolMs"], 4_500);
        let parsed: SavedTurn = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, saved);
    }
}
