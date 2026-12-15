//! Turn segmentation, delegate notice attribution, and fold-state derivation.

//! Whole-turn folding, `"pi-tidy:turn"` session persistence, LLM/tool timing & metrics,
//! final reply framing, anchored sub-agent delegate notices, and [`TidyTranscriptMiddleware`]
//! matching `Andy8647/pi-tidy` (`turns/turn-state.ts`, `turns/turn-view.ts`, `turns/delegate-notices.ts`).

use std::collections::{HashMap, HashSet};

use pi_plugin::ratatui::{
    TranscriptAssistantSegment, TranscriptEntry, TranscriptEntryKind, TranscriptToolState,
    TuiLayoutEnv,
};

use crate::config::{TidyCollapseTurns, TidyConfig};
use crate::extension_notice::DELEGATE_NOTICE_TYPE;
use crate::nested_calls::nested_call_ids;

use super::state::{TurnLlmMetrics, TurnOutcome, TurnStore, item_message_key, union_ms};

#[derive(Debug, Clone)]
pub(crate) struct DelegateRun {
    pub(crate) run_id: String,
    pub(crate) status: String,
    pub(crate) origin: Option<String>,
}

/// Parsed delegate notification record anchored to its launching tool call.
#[derive(Debug, Clone)]
pub(crate) struct AnchoredDelegateNotice {
    pub(crate) key: String,
    pub(crate) transcript_index: usize,
    pub(crate) timestamp_ms: i64,
    pub(crate) entry: serde_json::Value,
    pub(crate) fallback: String,
    pub(crate) runs: Vec<DelegateRun>,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DelegateCounts {
    pub(crate) completed: usize,
    pub(crate) failed: usize,
    pub(crate) other: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct DerivedTurn {
    pub(crate) key: String,
    pub(crate) ordinal: usize,
    pub(crate) root_index: Option<usize>,
    pub(crate) item_indices: Vec<usize>,
    pub(crate) first_assistant_index: Option<usize>,
    pub(crate) last_assistant_index: Option<usize>,
    pub(crate) latest_text_index: Option<usize>,
    pub(crate) final_reply_index: Option<usize>,
    pub(crate) tool_indices: Vec<usize>,
    pub(crate) tool_ids: Vec<String>,
    pub(crate) started_at_ms: Option<i64>,
    pub(crate) ended_at_ms: Option<i64>,
    pub(crate) outcome: TurnOutcome,
    pub(crate) tool_ms: Option<i64>,
    pub(crate) llm_ms: Option<i64>,
    pub(crate) llm_metrics: TurnLlmMetrics,
    pub(crate) has_process: bool,
    pub(crate) delegates: DelegateCounts,
}

#[derive(Debug, Default)]
pub(crate) struct DerivedTurns {
    pub(crate) turns: Vec<DerivedTurn>,
    pub(crate) turn_by_item: HashMap<usize, usize>,
    pub(crate) anchored_by_tool: HashMap<String, Vec<AnchoredDelegateNotice>>,
    pub(crate) claimed_notice_indices: HashSet<usize>,
    pub(crate) parent_of: HashMap<String, String>,
}

pub(super) fn assistant_has_text(entry: &TranscriptEntry) -> bool {
    let TranscriptEntryKind::Assistant { text, segments, .. } = &entry.kind else {
        return false;
    };
    !text.trim().is_empty()
        || segments
            .iter()
            .any(|seg| matches!(seg, TranscriptAssistantSegment::Text(t) if !t.trim().is_empty()))
}

pub(super) fn assistant_has_thinking(entry: &TranscriptEntry) -> bool {
    let TranscriptEntryKind::Assistant {
        thinking, segments, ..
    } = &entry.kind
    else {
        return false;
    };
    !thinking.trim().is_empty()
        || segments.iter().any(
            |seg| matches!(seg, TranscriptAssistantSegment::Thinking(t) if !t.trim().is_empty()),
        )
}

fn parse_delegate_notice(
    index: usize,
    entry: &serde_json::Value,
    fallback: &str,
    meta_ts: Option<i64>,
) -> Option<AnchoredDelegateNotice> {
    if entry.get("customType").and_then(serde_json::Value::as_str) != Some(DELEGATE_NOTICE_TYPE) {
        return None;
    }
    let details = entry.get("details")?.as_object()?;
    if details.get("version").and_then(serde_json::Value::as_u64) != Some(1) {
        return None;
    }
    let raw_runs = details.get("runs")?.as_array()?;
    let mut runs = Vec::with_capacity(raw_runs.len());
    for raw in raw_runs {
        let obj = raw.as_object()?;
        let run_id = obj
            .get("runId")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())?
            .to_string();
        let status = obj
            .get("status")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())?
            .to_string();
        let origin = obj
            .get("originToolCallId")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        runs.push(DelegateRun {
            run_id,
            status,
            origin,
        });
    }
    if runs.is_empty() {
        return None;
    }
    let timestamp_ms = meta_ts
        .or_else(|| entry.get("timestamp").and_then(serde_json::Value::as_i64))
        .unwrap_or(0);
    let ids = runs
        .iter()
        .map(|r| r.run_id.as_str())
        .collect::<Vec<_>>()
        .join(",");
    Some(AnchoredDelegateNotice {
        key: format!("{timestamp_ms}:{ids}"),
        transcript_index: index,
        timestamp_ms,
        entry: entry.clone(),
        fallback: fallback.to_string(),
        runs,
    })
}

pub(crate) fn derive_turns(
    turn_store: &TurnStore,
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    env: &TuiLayoutEnv<'_>,
) -> DerivedTurns {
    let mut result = DerivedTurns::default();
    if entries.is_empty() {
        return result;
    }

    for entry in entries {
        if let TranscriptEntryKind::Tool {
            id, render_result, ..
        } = &entry.kind
        {
            for nested_id in nested_call_ids(render_result.as_ref()) {
                result.parent_of.insert(nested_id, id.as_str().to_string());
            }
        }
    }

    struct RawTurn {
        root_index: Option<usize>,
        item_indices: Vec<usize>,
        has_assistant: bool,
    }
    let mut raw_turns: Vec<RawTurn> = Vec::new();
    for (idx, entry) in entries.iter().enumerate() {
        let is_paired_user = idx > 0
            && matches!(entry.kind, TranscriptEntryKind::User { .. })
            && matches!(
                entries[idx - 1].kind,
                TranscriptEntryKind::SkillInvocation { .. }
            )
            && entries[idx - 1].meta.skill_has_trailing_user;
        if is_paired_user {
            continue;
        }
        if matches!(
            entry.kind,
            TranscriptEntryKind::User { .. } | TranscriptEntryKind::SkillInvocation { .. }
        ) {
            let should_open_new = raw_turns
                .last()
                .is_none_or(|t| t.has_assistant || t.root_index.is_some());
            if should_open_new {
                raw_turns.push(RawTurn {
                    root_index: Some(idx),
                    item_indices: Vec::new(),
                    has_assistant: false,
                });
            } else if let Some(last) = raw_turns.last_mut() {
                last.root_index = Some(idx);
            }
            continue;
        }
        if matches!(
            entry.kind,
            TranscriptEntryKind::Shell { .. }
                | TranscriptEntryKind::CompactionSummary { .. }
                | TranscriptEntryKind::BranchSummary { .. }
        ) {
            continue;
        }
        if raw_turns.is_empty() {
            raw_turns.push(RawTurn {
                root_index: None,
                item_indices: Vec::new(),
                has_assistant: false,
            });
        }
        let turn = raw_turns.last_mut().unwrap();
        if matches!(entry.kind, TranscriptEntryKind::Assistant { .. }) {
            turn.has_assistant = true;
        }
        turn.item_indices.push(idx);
    }

    let now_ms = env.now_ms;
    let total_raw = raw_turns.len();
    let mut tool_to_turn: HashMap<String, usize> = HashMap::new();
    let mut ordinal_counter = 0usize;

    for (raw_idx, raw) in raw_turns.into_iter().enumerate() {
        if raw.item_indices.is_empty() {
            continue;
        }
        let mut first_assistant_index = None;
        let mut last_assistant_index = None;
        let mut latest_text_index = None;
        let mut tool_indices = Vec::new();
        let mut tool_ids = Vec::new();
        let mut text_assistant_count = 0usize;
        let mut any_thinking = false;
        let mut any_error_stop = false;
        let mut msg_keys: HashSet<String> = HashSet::new();
        let mut llm_intervals: Vec<(i64, i64)> = Vec::new();
        let mut tool_dur_fallback_ms = 0.0_f64;
        let mut has_tool_dur_fallback = false;
        let mut has_streaming = false;

        if let Some(root_idx) = raw.root_index
            && let Some(k) = item_message_key(&entries[root_idx])
        {
            msg_keys.insert(k);
        }

        for &idx in &raw.item_indices {
            let entry = &entries[idx];
            if let Some(k) = item_message_key(entry) {
                msg_keys.insert(k);
            }
            match &entry.kind {
                TranscriptEntryKind::Assistant {
                    streaming, error, ..
                } => {
                    if first_assistant_index.is_none() {
                        first_assistant_index = Some(idx);
                    }
                    last_assistant_index = Some(idx);
                    if *streaming {
                        has_streaming = true;
                    }
                    if assistant_has_text(entry) {
                        latest_text_index = Some(idx);
                        text_assistant_count += 1;
                    }
                    if assistant_has_thinking(entry) {
                        any_thinking = true;
                    }
                    if error.is_some()
                        || matches!(
                            entry.meta.stop_reason.as_deref(),
                            Some("error" | "aborted" | "length")
                        )
                    {
                        any_error_stop = true;
                    }
                    if let Some(ts) = entry.meta.timestamp_ms
                        && let Some(dur) = entry.meta.duration_ms
                    {
                        llm_intervals.push((ts, ts.saturating_add(dur as i64)));
                    }
                }
                TranscriptEntryKind::Tool {
                    id,
                    render_result,
                    state,
                    ..
                } => {
                    tool_indices.push(idx);
                    tool_ids.push(id.as_str().to_string());
                    if matches!(
                        state,
                        TranscriptToolState::Pending | TranscriptToolState::Running
                    ) {
                        has_streaming = true;
                    }
                    if let Some(ms) = render_result
                        .as_ref()
                        .and_then(|r| r.get("durationMs"))
                        .and_then(serde_json::Value::as_f64)
                        .filter(|v| v.is_finite() && *v >= 0.0)
                    {
                        tool_dur_fallback_ms += ms;
                        has_tool_dur_fallback = true;
                    }
                }
                _ => {}
            }
        }

        let is_last_turn = raw_idx + 1 == total_raw;
        let is_live_turn = is_last_turn
            && (env.is_running || has_streaming || turn_store.active_started_at_ms.is_some());

        let matched_saved = if !is_live_turn {
            turn_store
                .saved_turns
                .iter()
                .rev()
                .find(|saved| saved.keys.iter().any(|k| msg_keys.contains(k)))
        } else {
            None
        };

        let final_reply_index = last_assistant_index.filter(|&last_idx| {
            let entry = &entries[last_idx];
            if !assistant_has_text(entry) {
                return false;
            }
            if entry.meta.has_tool_calls {
                return false;
            }
            !tool_indices.iter().any(|&ti| ti > last_idx)
        });

        let last_stop =
            last_assistant_index.and_then(|idx| entries[idx].meta.stop_reason.as_deref());
        let last_has_err = last_assistant_index.is_some_and(|idx| {
            matches!(
                &entries[idx].kind,
                TranscriptEntryKind::Assistant { error: Some(_), .. }
            )
        });

        let outcome = if is_live_turn {
            TurnOutcome::Running
        } else if let Some(saved) = matched_saved {
            saved.outcome
        } else if last_stop == Some("error") || last_has_err {
            TurnOutcome::Error
        } else if last_stop == Some("aborted") {
            TurnOutcome::Interrupted
        } else if last_stop == Some("length") {
            TurnOutcome::Incomplete
        } else if final_reply_index.is_some() || !tool_indices.is_empty() {
            TurnOutcome::Completed
        } else {
            TurnOutcome::Unknown
        };

        let started_at_ms = if is_live_turn {
            turn_store.active_started_at_ms.or_else(|| {
                raw.root_index
                    .and_then(|ri| entries[ri].meta.timestamp_ms)
                    .or_else(|| first_assistant_index.and_then(|ai| entries[ai].meta.timestamp_ms))
            })
        } else {
            matched_saved.map(|s| s.started_at).or_else(|| {
                raw.root_index
                    .and_then(|ri| entries[ri].meta.timestamp_ms)
                    .or_else(|| first_assistant_index.and_then(|ai| entries[ai].meta.timestamp_ms))
            })
        };

        let ended_at_ms = if is_live_turn {
            None
        } else {
            matched_saved.map(|s| s.ended_at).or_else(|| {
                last_assistant_index.and_then(|ai| {
                    let m = &entries[ai].meta;
                    m.timestamp_ms
                        .map(|ts| ts.saturating_add(m.duration_ms.unwrap_or(0) as i64))
                })
            })
        };

        let tool_ms = if is_live_turn {
            let mut intervals = turn_store.active_tool_intervals.clone();
            for &start in turn_store.active_tool_starts.values() {
                intervals.push((start, now_ms));
            }
            if intervals.is_empty() && has_tool_dur_fallback {
                Some(tool_dur_fallback_ms.round() as i64)
            } else {
                Some(union_ms(&intervals))
            }
        } else if tool_indices.is_empty() {
            Some(0)
        } else {
            matched_saved
                .and_then(|s| s.tool_ms)
                .or_else(|| has_tool_dur_fallback.then(|| tool_dur_fallback_ms.round() as i64))
        };

        if is_live_turn && let Some(req_at) = turn_store.pending_request_at_ms {
            llm_intervals.push((req_at, now_ms));
        }
        let llm_ms = (!llm_intervals.is_empty()).then(|| union_ms(&llm_intervals));

        let mut ttft_sum = 0.0_f64;
        let mut ttft_cnt = 0usize;
        let mut out_sum = 0.0_f64;
        let mut dur_sum = 0.0_f64;
        for &idx in &raw.item_indices {
            let entry = &entries[idx];
            if let Some(step_key) = item_message_key(entry)
                && let Some(step) = turn_store.step_metrics.get(&step_key)
            {
                if step.stop_reason.as_deref() == Some("error") {
                    continue;
                }
                if let Some(ttft) = step.ttft_ms {
                    ttft_sum += ttft;
                    ttft_cnt += 1;
                }
                if let (Some(toks), Some(dur)) = (step.output_tokens, step.duration_ms)
                    && toks > 0
                    && dur > 0.0
                {
                    out_sum += toks as f64;
                    dur_sum += dur;
                }
            } else if matches!(entry.kind, TranscriptEntryKind::Assistant { .. })
                && entry.meta.stop_reason.as_deref() != Some("error")
                && let (Some(toks), Some(dur)) = (entry.meta.output_tokens, entry.meta.duration_ms)
                && toks > 0
                && dur > 0
            {
                out_sum += toks as f64;
                dur_sum += dur as f64;
            }
        }
        let llm_metrics = TurnLlmMetrics {
            ttft_ms: (ttft_cnt > 0).then(|| ttft_sum / ttft_cnt as f64),
            tps: (out_sum > 0.0 && dur_sum > 0.0).then(|| out_sum / (dur_sum / 1_000.0)),
        };

        let has_process = matches!(
            outcome,
            TurnOutcome::Error | TurnOutcome::Interrupted | TurnOutcome::Incomplete
        ) || !tool_indices.is_empty()
            || any_error_stop
            || any_thinking
            || text_assistant_count > 1;

        let turn_key = first_assistant_index
            .and_then(|ai| item_message_key(&entries[ai]))
            .or_else(|| raw.root_index.and_then(|ri| item_message_key(&entries[ri])))
            .unwrap_or_else(|| format!("turn:{}", raw.item_indices[0]));

        if has_process {
            ordinal_counter += 1;
        }
        let turn_slot = result.turns.len();
        for &idx in &raw.item_indices {
            result.turn_by_item.insert(idx, turn_slot);
        }
        for tid in &tool_ids {
            tool_to_turn.insert(tid.clone(), turn_slot);
        }
        result.turns.push(DerivedTurn {
            key: turn_key,
            ordinal: if has_process { ordinal_counter } else { 0 },
            root_index: raw.root_index,
            item_indices: raw.item_indices,
            first_assistant_index,
            last_assistant_index,
            latest_text_index,
            final_reply_index,
            tool_indices,
            tool_ids,
            started_at_ms,
            ended_at_ms,
            outcome,
            tool_ms,
            llm_ms,
            llm_metrics,
            has_process,
            delegates: DelegateCounts::default(),
        });
    }

    let anchor_enabled = cfg.collapse_turns != TidyCollapseTurns::Off;
    let mut parsed_notices = Vec::new();
    for (idx, entry) in entries.iter().enumerate() {
        if let TranscriptEntryKind::Custom {
            entry: raw_entry,
            fallback,
            is_message: true,
        } = &entry.kind
            && let Some(notice) =
                parse_delegate_notice(idx, raw_entry, fallback, entry.meta.timestamp_ms)
        {
            parsed_notices.push(notice);
        }
    }
    parsed_notices.sort_by_key(|n| (n.timestamp_ms, n.transcript_index));

    let mut latest_run_status: HashMap<usize, HashMap<String, String>> = HashMap::new();
    for notice in &parsed_notices {
        let mut resolved_origins: Vec<Option<String>> = Vec::with_capacity(notice.runs.len());
        for run in &notice.runs {
            let launcher = run.origin.as_deref().map(|orig| {
                result
                    .parent_of
                    .get(orig)
                    .cloned()
                    .unwrap_or_else(|| orig.to_string())
            });
            if let Some(ref tid) = launcher
                && let Some(&turn_slot) = tool_to_turn.get(tid)
            {
                latest_run_status
                    .entry(turn_slot)
                    .or_default()
                    .insert(run.run_id.clone(), run.status.clone());
            }
            resolved_origins.push(launcher);
        }

        if anchor_enabled && resolved_origins.iter().all(Option::is_some) {
            let mut turns_hit: HashSet<usize> = HashSet::new();
            for orig in resolved_origins.iter().flatten() {
                if let Some(&slot) = tool_to_turn.get(orig) {
                    turns_hit.insert(slot);
                } else {
                    turns_hit.clear();
                    break;
                }
            }
            if turns_hit.len() == 1 {
                let slot = *turns_hit.iter().next().unwrap();
                let turn_tool_ids = &result.turns[slot].tool_ids;
                let last_launcher = resolved_origins
                    .into_iter()
                    .flatten()
                    .max_by_key(|tid| turn_tool_ids.iter().position(|x| x == tid).unwrap_or(0));
                if let Some(target_tid) = last_launcher {
                    result
                        .claimed_notice_indices
                        .insert(notice.transcript_index);
                    result
                        .anchored_by_tool
                        .entry(target_tid)
                        .or_default()
                        .push(notice.clone());
                }
            }
        }
    }

    for (turn_slot, statuses) in latest_run_status {
        let mut counts = DelegateCounts::default();
        for status in statuses.values() {
            match status.as_str() {
                "completed" => counts.completed += 1,
                "failed" => counts.failed += 1,
                _ => counts.other += 1,
            }
        }
        if let Some(turn) = result.turns.get_mut(turn_slot) {
            turn.delegates = counts;
        }
    }

    result
}

pub(crate) fn is_turn_folded(turn_store: &TurnStore, cfg: &TidyConfig, turn: &DerivedTurn) -> bool {
    let mode = cfg.collapse_turns;
    if mode == TidyCollapseTurns::Off {
        return false;
    }
    if let Some(&open) = turn_store.open_overrides.get(&turn.key) {
        return !open;
    }
    mode == TidyCollapseTurns::Live || turn.outcome != TurnOutcome::Running
}

pub(super) fn failed_last_index(entries: &[TranscriptEntry], turn: &DerivedTurn) -> Option<usize> {
    let idx = turn.last_assistant_index?;
    let entry = entries.get(idx)?;
    let stop = entry.meta.stop_reason.as_deref();
    let has_err = matches!(
        entry.kind,
        TranscriptEntryKind::Assistant { error: Some(_), .. }
    );
    (has_err || matches!(stop, Some("error" | "aborted" | "length"))).then_some(idx)
}
