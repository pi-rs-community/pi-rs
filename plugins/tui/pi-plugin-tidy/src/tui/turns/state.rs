//! Durable run-backed turn state, live LLM step metrics, and [`TurnStore`].

use std::collections::{BTreeMap, HashMap, HashSet};

use pi_plugin::ratatui::{
    TranscriptEntry, TranscriptEntryKind, TranscriptRunOutcome, TranscriptRunSummary,
};

/// Completion outcome for one rendered agent turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TurnOutcome {
    Running,
    Completed,
    Interrupted,
    Error,
    Incomplete,
    Declined,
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
            Self::Declined => "declined",
            Self::Unknown => "unknown",
        }
    }
}

impl From<TranscriptRunOutcome> for TurnOutcome {
    fn from(outcome: TranscriptRunOutcome) -> Self {
        match outcome {
            TranscriptRunOutcome::Running => Self::Running,
            TranscriptRunOutcome::Completed => Self::Completed,
            TranscriptRunOutcome::Aborted => Self::Interrupted,
            TranscriptRunOutcome::Failed => Self::Error,
            TranscriptRunOutcome::Declined => Self::Declined,
        }
    }
}

/// Live per-step LLM timing and throughput sample (in-memory live session display).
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

/// Projects the measured execution, not the time spent waiting after the
/// durable intent (which can include downtime before recovery). Legacy batch
/// timestamps at/before that intent cannot represent completion.
pub(crate) fn tool_execution_interval(
    start: Option<i64>,
    end: Option<i64>,
    duration: Option<i64>,
) -> Option<(i64, i64)> {
    match (start, end, duration) {
        (Some(start), end, Some(duration)) if end.is_none_or(|end| end <= start) => {
            Some((start, start.saturating_add(duration)))
        }
        (_, Some(end), Some(duration)) => Some((end.saturating_sub(duration), end)),
        (Some(start), Some(end), None) if end >= start => Some((start, end)),
        _ => None,
    }
}

/// Computes the union duration (ms) of possibly overlapping `[start, end]` intervals.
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
    /// Durable conversation runs keyed by `run_id`.
    runs: HashMap<String, TranscriptRunSummary>,
    /// Reverse lookup mapping durable session `entry_id` -> `run_id`.
    run_id_by_entry: HashMap<String, String>,
    /// Durable tool start timestamps (`tool_call_id` -> start epoch ms).
    tool_start_times: HashMap<String, i64>,
    pub(crate) active_started_at_ms: Option<i64>,
    pub(crate) active_tool_starts: HashMap<String, i64>,
    pub(crate) active_tool_start_log: BTreeMap<String, i64>,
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
        self.runs.clear();
        self.run_id_by_entry.clear();
        self.tool_start_times.clear();
        self.active_started_at_ms = None;
        self.active_tool_starts.clear();
        self.active_tool_start_log.clear();
        self.active_tool_intervals.clear();
        self.pending_request_at_ms = None;
        self.pending_first_token_at_ms = None;
        self.pending_step_key = None;
        self.step_metrics.clear();
        self.open_overrides.clear();
        self.open_notices.clear();
    }

    /// Replaces the durable run projection index (used on session load and tree navigation).
    pub(crate) fn replace_runs(&mut self, runs: &[TranscriptRunSummary]) {
        self.runs.clear();
        self.run_id_by_entry.clear();
        self.tool_start_times.clear();
        for run in runs {
            self.upsert_run(run);
        }
    }

    /// Inserts or updates a single durable run projection and updates entry/tool lookup indices.
    pub(crate) fn upsert_run(&mut self, run: &TranscriptRunSummary) {
        for entry_id in &run.entry_ids {
            if !entry_id.is_empty() {
                self.run_id_by_entry
                    .insert(entry_id.clone(), run.run_id.clone());
            }
        }
        for (call_id, &started_at) in &run.tool_start_times {
            self.tool_start_times.insert(call_id.clone(), started_at);
        }
        self.runs.insert(run.run_id.clone(), run.clone());
    }

    pub(crate) fn run(&self, run_id: &str) -> Option<&TranscriptRunSummary> {
        self.runs.get(run_id)
    }

    pub(crate) fn run_id_for_entry(&self, entry_id: &str) -> Option<&str> {
        self.run_id_by_entry.get(entry_id).map(String::as_str)
    }

    pub(crate) fn tool_start_time(&self, tool_call_id: &str) -> Option<i64> {
        self.tool_start_times.get(tool_call_id).copied()
    }

    pub(crate) fn begin(&mut self, now_ms: i64) {
        if self.active_started_at_ms.is_some() {
            return;
        }
        self.active_started_at_ms = Some(now_ms);
        self.active_tool_starts.clear();
        self.active_tool_start_log.clear();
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
        self.active_tool_start_log
            .entry(id.to_string())
            .or_insert(now_ms);
    }

    pub(crate) fn tool_end(&mut self, id: &str, now_ms: i64, duration_ms: Option<u64>) {
        if let Some(start) = self.active_tool_starts.remove(id) {
            let duration = duration_ms.map(|ms| i64::try_from(ms).unwrap_or(i64::MAX));
            // Live start and end are observed by the UI, not execution clocks.
            // Anchor a measured duration at the observed end when available.
            let start = duration.is_none().then_some(start);
            if let Some(interval) = tool_execution_interval(start, Some(now_ms), duration) {
                self.active_tool_intervals.push(interval);
            }
        }
    }

    pub(crate) fn settle(
        &mut self,
        aborted: bool,
        run_id: Option<&str>,
        run: Option<&TranscriptRunSummary>,
        entries: &[TranscriptEntry],
        now_ms: i64,
    ) {
        let started_at = self.active_started_at_ms.take();
        self.active_tool_starts.clear();
        self.active_tool_intervals.clear();
        let tool_start_log = std::mem::take(&mut self.active_tool_start_log);
        self.pending_request_at_ms = None;
        self.pending_first_token_at_ms = None;
        self.pending_step_key = None;

        if let Some(summary) = run {
            self.upsert_run(summary);
            return;
        }

        if let Some(rid) = run_id {
            let entry_ids: Vec<String> = entries
                .iter()
                .filter(|e| e.meta.run_id.as_deref() == Some(rid))
                .filter_map(|e| e.meta.entry_id.clone())
                .collect();
            let earliest_entry_ts = entries
                .iter()
                .filter(|e| e.meta.run_id.as_deref() == Some(rid))
                .filter_map(|e| e.meta.timestamp_ms)
                .min();
            let started_at_ms = match (started_at, earliest_entry_ts) {
                (Some(a), Some(b)) => a.min(b),
                (Some(a), None) => a,
                (None, Some(b)) => b,
                (None, None) => now_ms,
            };
            let outcome = if aborted {
                TranscriptRunOutcome::Aborted
            } else {
                TranscriptRunOutcome::Completed
            };
            self.upsert_run(&TranscriptRunSummary {
                run_id: rid.to_string(),
                started_at_ms,
                finished_at_ms: Some(now_ms.max(started_at_ms)),
                outcome,
                entry_ids,
                tool_start_times: tool_start_log,
            });
        }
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
}

/// Stable per-message lookup key for live step metrics and fallback turn identity.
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
