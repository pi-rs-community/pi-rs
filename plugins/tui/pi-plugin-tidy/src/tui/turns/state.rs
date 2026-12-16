//! Turn persistence records (`pi-tidy:turn`), LLM step metrics, and [`TurnStore`].

//! Whole-turn folding, `"pi-tidy:turn"` session persistence, LLM/tool timing & metrics,
//! final reply framing, anchored sub-agent delegate notices, and [`TidyTranscriptMiddleware`]
//! matching `Andy8647/pi-tidy` (`turns/turn-state.ts`, `turns/turn-view.ts`, `turns/delegate-notices.ts`).

use std::collections::{HashMap, HashSet};

use pi_plugin::ratatui::{TranscriptEntry, TranscriptEntryKind};
use pi_plugin::{SessionEntryKind, SessionEntryView};
use serde::{Deserialize, Serialize};

/// Wire-compatible custom session entry type matching TS `pi-tidy:turn`.
pub(crate) const TURN_ENTRY_TYPE: &str = "pi-tidy:turn";

/// Completion outcome for one agent turn (wire-compatible with TS `TurnOutcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum TurnOutcome {
    Running,
    Completed,
    Interrupted,
    Error,
    Incomplete,
    Unknown,
}

impl TurnOutcome {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Error => "error",
            Self::Incomplete => "incomplete",
            Self::Unknown => "unknown",
        }
    }
}

/// Wire-compatible custom entry payload written to session JSONL under `"pi-tidy:turn"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SavedTurn {
    pub(crate) keys: Vec<String>,
    pub(crate) started_at: i64,
    pub(crate) ended_at: i64,
    pub(crate) outcome: TurnOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tool_ms: Option<i64>,
}

/// Live per-step LLM timing and throughput sample (not persisted; live session display only).
#[derive(Debug, Clone, Default)]
pub(crate) struct TurnLlmStepMetrics {
    pub(crate) ttft_ms: Option<f64>,
    pub(crate) duration_ms: Option<f64>,
    pub(crate) output_tokens: Option<u64>,
    pub(crate) stop_reason: Option<String>,
}

/// Aggregated whole-turn metrics for `tidy.replyMetrics`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct TurnLlmMetrics {
    pub(crate) ttft_ms: Option<f64>,
    pub(crate) tps: Option<f64>,
}

/// Computes the union duration (ms) of possibly overlapping `[start, end]` intervals (TS `unionMs`).
pub(crate) fn union_ms(intervals: &[(i64, i64)]) -> i64 {
    if intervals.is_empty() {
        return 0;
    }
    let mut sorted = intervals.to_vec();
    sorted.sort_by_key(|&(start, _)| start);
    let mut end = i64::MIN;
    let mut total = 0i64;
    for (start, stop) in sorted {
        let clamped_start = start.max(end);
        if stop > clamped_start {
            total = total.saturating_add(stop - clamped_start);
        }
        if stop > end {
            end = stop;
        }
    }
    total
}

/// Session-scoped turn tracking store mounted inside [`TidyUiState`].
#[derive(Debug, Default)]
pub(crate) struct TurnStore {
    pub(crate) saved_turns: Vec<SavedTurn>,
    /// Index mapping each message key to the latest matching index in `saved_turns` (O(1) lookup).
    saved_turns_by_key: HashMap<String, usize>,
    pub(crate) pending_persist: Vec<SavedTurn>,
    pub(crate) active_started_at_ms: Option<i64>,
    pub(crate) active_tool_starts: HashMap<String, i64>,
    pub(crate) active_tool_intervals: Vec<(i64, i64)>,
    pub(crate) pending_request_at_ms: Option<i64>,
    pub(crate) pending_first_token_at_ms: Option<i64>,
    pub(crate) pending_step_key: Option<String>,
    /// Keyed by `item_message_key` (`assistant:{ts}:{provider}:{model}`).
    pub(crate) step_metrics: HashMap<String, TurnLlmStepMetrics>,
    pub(crate) open_overrides: HashMap<String, bool>,
    pub(crate) open_notices: HashSet<String>,
}

impl TurnStore {
    pub(crate) fn clear(&mut self) {
        self.saved_turns.clear();
        self.saved_turns_by_key.clear();
        self.pending_persist.clear();
        self.active_started_at_ms = None;
        self.active_tool_starts.clear();
        self.active_tool_intervals.clear();
        self.pending_request_at_ms = None;
        self.pending_first_token_at_ms = None;
        self.pending_step_key = None;
        self.step_metrics.clear();
        self.open_overrides.clear();
        self.open_notices.clear();
    }

    pub(crate) fn begin(&mut self, now_ms: i64) {
        if self.active_started_at_ms.is_some() {
            return;
        }
        self.active_started_at_ms = Some(now_ms);
        self.active_tool_starts.clear();
        self.active_tool_intervals.clear();
        self.pending_request_at_ms = None;
        self.pending_first_token_at_ms = None;
        self.pending_step_key = None;
    }

    pub(crate) fn note_assistant_start(&mut self, step_key: String, now_ms: i64) {
        self.begin(now_ms);
        if self.active_tool_starts.is_empty() {
            self.pending_request_at_ms = Some(now_ms);
            self.pending_first_token_at_ms = None;
            self.pending_step_key = Some(step_key);
        }
    }

    pub(crate) fn note_first_token(&mut self, now_ms: i64) {
        if self.active_started_at_ms.is_none() || !self.active_tool_starts.is_empty() {
            return;
        }
        if self.pending_step_key.is_some() && self.pending_first_token_at_ms.is_none() {
            self.pending_first_token_at_ms = Some(now_ms);
        }
    }

    pub(crate) fn note_assistant_end(
        &mut self,
        step_key: String,
        duration_ms: Option<f64>,
        output_tokens: Option<u64>,
        stop_reason: Option<String>,
    ) {
        let ttft_ms = if self.pending_step_key.as_deref() == Some(step_key.as_str())
            || self.pending_step_key.is_some()
        {
            self.pending_first_token_at_ms
                .zip(self.pending_request_at_ms)
                .map(|(first, req)| (first - req).max(0) as f64)
        } else {
            None
        };
        if ttft_ms.is_some() || duration_ms.is_some() || output_tokens.is_some() {
            self.step_metrics.insert(
                step_key,
                TurnLlmStepMetrics {
                    ttft_ms,
                    duration_ms: duration_ms.filter(|v| v.is_finite() && *v > 0.0),
                    output_tokens: output_tokens.filter(|&v| v > 0),
                    stop_reason,
                },
            );
        }
        self.pending_request_at_ms = None;
        self.pending_first_token_at_ms = None;
        self.pending_step_key = None;
    }

    pub(crate) fn tool_start(&mut self, id: &str, now_ms: i64) {
        self.begin(now_ms);
        self.active_tool_starts.insert(id.to_string(), now_ms);
    }

    pub(crate) fn tool_end(&mut self, id: &str, now_ms: i64) {
        if let Some(start) = self.active_tool_starts.remove(id) {
            self.active_tool_intervals.push((start, now_ms));
        }
    }

    fn push_saved_turn(&mut self, saved: SavedTurn) {
        let idx = self.saved_turns.len();
        for key in &saved.keys {
            self.saved_turns_by_key.insert(key.clone(), idx);
        }
        self.saved_turns.push(saved);
    }

    /// Finds the most recently saved turn matching any key in `msg_keys` in O(|msg_keys|).
    pub(crate) fn find_saved_turn(&self, msg_keys: &HashSet<String>) -> Option<&SavedTurn> {
        let best_idx = msg_keys
            .iter()
            .filter_map(|key| self.saved_turns_by_key.get(key).copied())
            .max()?;
        self.saved_turns.get(best_idx)
    }

    pub(crate) fn settle(
        &mut self,
        entries: &[TranscriptEntry],
        aborted: bool,
        now_ms: i64,
    ) -> Option<SavedTurn> {
        let started_at = self.active_started_at_ms.take()?;
        let mut intervals = std::mem::take(&mut self.active_tool_intervals);
        for (_, start) in self.active_tool_starts.drain() {
            intervals.push((start, now_ms));
        }
        let tool_ms = union_ms(&intervals);
        self.pending_request_at_ms = None;
        self.pending_first_token_at_ms = None;
        self.pending_step_key = None;

        let segment_start = find_trailing_turn_start(entries);
        let mut keys = Vec::new();
        let mut last_stop_reason: Option<&str> = None;
        let mut has_assistant = false;
        let mut earliest_ts = started_at;
        for entry in entries.iter().skip(segment_start) {
            if let Some(key) = item_message_key(entry) {
                if matches!(
                    entry.kind,
                    TranscriptEntryKind::User { .. } | TranscriptEntryKind::SkillInvocation { .. }
                ) && let Some(ts) = entry.meta.timestamp_ms
                {
                    earliest_ts = earliest_ts.min(ts);
                }
                keys.push(key);
            }
            if matches!(entry.kind, TranscriptEntryKind::Assistant { .. }) {
                has_assistant = true;
                if let Some(reason) = entry.meta.stop_reason.as_deref() {
                    last_stop_reason = Some(reason);
                }
            }
        }
        if !has_assistant && keys.is_empty() {
            return None;
        }
        let outcome = if aborted || last_stop_reason == Some("aborted") {
            TurnOutcome::Interrupted
        } else if last_stop_reason == Some("error") {
            TurnOutcome::Error
        } else if last_stop_reason == Some("length") {
            TurnOutcome::Incomplete
        } else {
            TurnOutcome::Completed
        };
        let saved = SavedTurn {
            keys,
            started_at: earliest_ts,
            ended_at: now_ms.max(earliest_ts),
            outcome,
            tool_ms: Some(tool_ms),
        };
        self.push_saved_turn(saved.clone());
        self.pending_persist.push(saved.clone());
        Some(saved)
    }

    pub(crate) fn restore_session_entry(&mut self, entry: &SessionEntryView) -> bool {
        if *entry.kind() != SessionEntryKind::Custom {
            return false;
        }
        let raw_str = entry.raw().get();
        if !raw_str.contains(TURN_ENTRY_TYPE) {
            return false;
        }
        let Ok(raw) = serde_json::from_str::<serde_json::Value>(raw_str) else {
            return false;
        };
        let custom_type = raw
            .get("customType")
            .or_else(|| raw.get("custom_type"))
            .and_then(serde_json::Value::as_str);
        if custom_type != Some(TURN_ENTRY_TYPE) {
            return false;
        }
        let Some(data) = raw.get("data") else {
            return false;
        };
        if let Ok(saved) = serde_json::from_value::<SavedTurn>(data.clone())
            && saved.ended_at >= saved.started_at
        {
            self.push_saved_turn(saved);
            return true;
        }
        false
    }

    pub(crate) fn toggle_turn(&mut self, turn_key: &str, currently_folded: bool) -> bool {
        let next_open = currently_folded;
        self.open_overrides.insert(turn_key.to_string(), next_open);
        next_open
    }

    pub(crate) fn toggle_notice(&mut self, notice_key: &str) -> bool {
        if self.open_notices.remove(notice_key) {
            false
        } else {
            self.open_notices.insert(notice_key.to_string());
            true
        }
    }

    pub(crate) fn drain_pending_persist(&mut self) -> Vec<SavedTurn> {
        std::mem::take(&mut self.pending_persist)
    }
}

pub(super) fn find_trailing_turn_start(entries: &[TranscriptEntry]) -> usize {
    for idx in (0..entries.len()).rev() {
        let is_paired_user = idx > 0
            && matches!(entries[idx].kind, TranscriptEntryKind::User { .. })
            && matches!(
                entries[idx - 1].kind,
                TranscriptEntryKind::SkillInvocation { .. }
            )
            && entries[idx - 1].meta.skill_has_trailing_user;
        if !is_paired_user
            && matches!(
                entries[idx].kind,
                TranscriptEntryKind::User { .. } | TranscriptEntryKind::SkillInvocation { .. }
            )
        {
            return idx;
        }
    }
    0
}

/// Wire-compatible message key matching TS `turn-state.ts::messageKey`.
pub(crate) fn item_message_key(entry: &TranscriptEntry) -> Option<String> {
    if let Some(ref k) = entry.meta.message_key {
        return Some(k.clone());
    }
    match &entry.kind {
        TranscriptEntryKind::Tool { id, .. } => Some(format!("tool:{}", id.as_str())),
        TranscriptEntryKind::User { .. } | TranscriptEntryKind::SkillInvocation { .. } => {
            let ts = entry.meta.timestamp_ms?;
            Some(format!("user:{ts}::"))
        }
        TranscriptEntryKind::Assistant { .. } => {
            let ts = entry.meta.timestamp_ms?;
            let provider = entry.meta.provider.as_deref().unwrap_or("");
            let model = entry.meta.model.as_deref().unwrap_or("");
            Some(format!("assistant:{ts}:{provider}:{model}"))
        }
        _ => None,
    }
}
