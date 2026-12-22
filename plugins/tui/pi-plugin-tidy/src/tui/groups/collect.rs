//! Tool & thinking classification, group collection, argument parsing, and result summaries.

//! Three-level collapsible tool and thinking groups matching `Andy8647/pi-tidy`
//! (`tools/tool-groups.ts`, `tools/tool-lines.ts`, `tools/tool-group-view.ts`).
//!
//! Levels:
//! - **Level 0 (folded)**: `▸ N calls · <icon> bash×3  <icon> read×1 · 󰧑 M thoughts · K failed · 1.2s`
//!   (reveals a live row under `│` only for calls/jobs running ≥ 1000ms or actively streaming thinking)
//! - **Level 1 (open)**: `▾ N calls · ...` with aligned `│` rows for every tool call and carrier
//!   thinking run (`groupOpen`, `toolRowLines`, `highlightBash`, silent-failure dimming, nested calls,
//!   background jobs).
//! - **Level 2 (expanded item)**: keeps the row with a `├─` tick on the rail and hangs the tool's
//!   unframed body (or expanded thinking markdown) indented under its argument column.

use std::collections::HashMap;
use std::time::Instant;

use pi_core::ToolCallId;
use pi_plugin::ratatui::style::Style;
use pi_plugin::ratatui::{
    ThemeToken, TranscriptAssistantSegment, TranscriptEntry, TranscriptEntryKind,
    TranscriptToolState, TuiLayoutEnv, TuiTheme,
};
use pi_plugin::{ActivityLookup, ActivitySnapshot, ActivityStatus};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::config::TidyConfig;
use crate::nested_calls::{NestedRun, nested_run_of};

use super::super::state::TidyUiState;

use super::{
    ASCII_SPINNER_FRAMES, RUNNING_ROW_DELAY_MS, SPINNER_FRAMES, THOUGHT_LIVE_MS, THOUGHT_TICK_MS,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AssistantRole {
    Boundary,
    Carrier,
    Plain,
}

/// Classifies an assistant message matching TS `classifyAssistant`.
pub(crate) fn classify_assistant(
    entry: &TranscriptEntry,
    next_entry: Option<&TranscriptEntry>,
    group_has_members: bool,
) -> AssistantRole {
    let TranscriptEntryKind::Assistant {
        text,
        segments,
        streaming,
        error,
        ..
    } = &entry.kind
    else {
        return AssistantRole::Plain;
    };
    let has_text = !text.trim().is_empty()
        || segments
            .iter()
            .any(|seg| matches!(seg, TranscriptAssistantSegment::Text(t) if !t.trim().is_empty()));
    if has_text {
        return AssistantRole::Boundary;
    }
    if error.is_some() || entry.meta.stop_reason.as_deref() == Some("length") {
        return AssistantRole::Plain;
    }
    let has_tool_call = entry.meta.has_tool_calls
        || matches!(
            next_entry.map(|e| &e.kind),
            Some(TranscriptEntryKind::Tool { .. })
        );
    if has_tool_call || (*streaming && group_has_members) {
        return AssistantRole::Carrier;
    }
    AssistantRole::Plain
}

/// Merges consecutive thinking segments of an assistant item into logical runs (TS `thinkingRuns`).
pub(crate) fn thinking_runs(entry: &TranscriptEntry) -> Vec<String> {
    let TranscriptEntryKind::Assistant {
        thinking, segments, ..
    } = &entry.kind
    else {
        return Vec::new();
    };
    if segments.is_empty() {
        let trimmed = thinking.trim();
        return if trimmed.is_empty() {
            Vec::new()
        } else {
            vec![trimmed.to_string()]
        };
    }
    let mut runs = Vec::new();
    let mut current: Vec<&str> = Vec::new();
    for seg in segments {
        match seg {
            TranscriptAssistantSegment::Thinking(raw) => {
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    current.push(trimmed);
                }
            }
            TranscriptAssistantSegment::Text(_) => {
                if !current.is_empty() {
                    runs.push(current.join("\n\n"));
                    current.clear();
                }
            }
        }
    }
    if !current.is_empty() {
        runs.push(current.join("\n\n"));
    }
    runs
}

/// Canonical kind name for summary counts (`mcp__<server>__*` -> `<server>`).
pub(crate) fn tool_kind_name(name: &str) -> &str {
    if let Some(rest) = name.strip_prefix("mcp__") {
        rest.split("__")
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("mcp")
    } else {
        name
    }
}

/// Returns true when a tool stays pinned outside group folding (`alwaysShowTools` or JS extension override).
pub(crate) fn is_pinned_tool(cfg: &TidyConfig, entry: &TranscriptEntry) -> bool {
    let TranscriptEntryKind::Tool {
        name,
        has_extension_override,
        ..
    } = &entry.kind
    else {
        return false;
    };
    if *has_extension_override {
        return true;
    }
    cfg.always_show_tools.iter().any(|keep| keep == name)
}

/// Returns true when a custom message is a background-job notification that should be hidden
/// when `tidy.hide_job_notifications` is active.
pub(crate) fn is_hidden_job_notification(cfg: &TidyConfig, entry: &TranscriptEntry) -> bool {
    if !cfg.background_jobs || !cfg.hide_job_notifications {
        return false;
    }
    match &entry.kind {
        TranscriptEntryKind::Custom {
            entry: raw,
            fallback,
            is_message: true,
        } => {
            let custom_type = raw
                .get("customType")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            custom_type == "process-notification"
                || custom_type == "background-job"
                || fallback.trim_start().starts_with("[process] ")
        }
        _ => false,
    }
}

/// Entry inside a contiguous tool/thinking group in exact transcript order.
#[derive(Debug, Clone)]
pub(crate) enum GroupEntry {
    Carrier { index: usize, runs: Vec<String> },
    Tool { index: usize },
}

/// One contiguous 3-level group between boundaries.
#[derive(Debug, Clone)]
pub(crate) struct ToolGroup {
    pub(crate) key: String,
    pub(crate) entries: Vec<GroupEntry>,
    pub(crate) tool_indices: Vec<usize>,
    pub(crate) member_indices: Vec<usize>,
}

/// Aggregated metrics for a group's Level-0 / Level-1 header line.
#[derive(Debug, Clone, Default)]
pub(crate) struct GroupSummary {
    pub(crate) count: usize,
    pub(crate) breakdown: Vec<(String, usize)>,
    pub(crate) nested: HashMap<String, Vec<(String, usize)>>,
    pub(crate) thoughts: usize,
    pub(crate) thinking: bool,
    pub(crate) duration_ms: f64,
    pub(crate) running: Option<String>,
    pub(crate) failed: usize,
    pub(crate) nested_failed: usize,
    pub(crate) jobs_running: usize,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct GroupAlign {
    pub(crate) name: usize,
    pub(crate) note: usize,
    pub(crate) duration: usize,
}

fn sorted_counts(counts: HashMap<String, usize>) -> Vec<(String, usize)> {
    let mut entries: Vec<(String, usize)> = counts.into_iter().collect();
    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    entries
}

pub(super) fn plural(n: usize, one: &str, many: &str) -> String {
    if n == 1 {
        format!("{n} {one}")
    } else {
        format!("{n} {many}")
    }
}

/// Formats tool/group durations matching TS `tool-lines.ts::formatDuration` (`0.1s`, `1.2s`, `1m05s`).
pub(crate) fn format_group_duration(ms: f64) -> String {
    if !ms.is_finite() || ms < 0.0 {
        return String::new();
    }
    if ms < 60_000.0 {
        let tenths = (ms / 100.0).round() / 10.0;
        format!("{tenths:.1}s")
    } else {
        let total_secs = (ms / 1_000.0).round() as u64;
        format!("{}m{:02}s", total_secs / 60, total_secs % 60)
    }
}

pub(super) fn format_elapsed_whole(ms: u64) -> String {
    let secs = (ms + 500) / 1_000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3_600 {
        format!("{}m{:02}s", secs / 60, secs % 60)
    } else {
        format!("{}h{:02}m", secs / 3_600, (secs % 3_600) / 60)
    }
}

pub(super) fn extract_result_text(
    output: Option<&str>,
    render_result: Option<&serde_json::Value>,
) -> String {
    if let Some(content) = render_result
        .and_then(|v| v.get("content"))
        .and_then(serde_json::Value::as_array)
    {
        let mut parts = Vec::new();
        for block in content {
            if block.get("type").and_then(serde_json::Value::as_str) == Some("text")
                && let Some(text) = block.get("text").and_then(serde_json::Value::as_str)
            {
                parts.push(text);
            }
        }
        if !parts.is_empty() {
            return parts.join("\n");
        }
    }
    output.unwrap_or("").to_string()
}

pub(super) fn has_image_content(render_result: Option<&serde_json::Value>) -> bool {
    render_result
        .and_then(|v| v.get("content"))
        .and_then(serde_json::Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|b| b.get("type").and_then(serde_json::Value::as_str) == Some("image"))
        })
}

fn real_lines(text: &str) -> Vec<&str> {
    text.split('\n')
        .filter(|line| {
            let t = line.trim();
            !t.is_empty()
                && t != "(no output)"
                && !line.starts_with("[Showing ")
                && !line.starts_with("Command exited with code")
                && !line.starts_with("Command terminated")
        })
        .collect()
}

pub(super) fn output_line_count(text: &str, render_result: Option<&serde_json::Value>) -> usize {
    if let Some(trunc) = render_result
        .and_then(|v| v.get("details"))
        .and_then(|d| d.get("truncation"))
        && trunc.get("truncated").and_then(serde_json::Value::as_bool) == Some(true)
        && let Some(total) = trunc.get("totalLines").and_then(serde_json::Value::as_u64)
    {
        return total as usize;
    }
    real_lines(text).len()
}

/// Returns true when a tool failed with no real stdout/stderr text (TS `isSilentFailure`).
pub(crate) fn is_silent_failure(
    state: &TranscriptToolState,
    output: Option<&str>,
    render_result: Option<&serde_json::Value>,
) -> bool {
    let is_error = matches!(state, TranscriptToolState::Failed(_))
        || render_result
            .and_then(|r| r.get("isError"))
            .and_then(serde_json::Value::as_bool)
            == Some(true);
    if !is_error {
        return false;
    }
    let text = extract_result_text(output, render_result);
    real_lines(&text).is_empty()
}

/// Compact result summary for built-in tools (TS `summarizeResult`).
pub(crate) fn summarize_result(
    tool_name: &str,
    state: &TranscriptToolState,
    output: Option<&str>,
    render_result: Option<&serde_json::Value>,
) -> String {
    if matches!(
        state,
        TranscriptToolState::Pending | TranscriptToolState::Running
    ) {
        return String::new();
    }
    let is_error = matches!(state, TranscriptToolState::Failed(_))
        || render_result
            .and_then(|r| r.get("isError"))
            .and_then(serde_json::Value::as_bool)
            == Some(true);
    if tool_name == "read" && !is_error && has_image_content(render_result) {
        return "image".to_string();
    }
    let text = extract_result_text(output, render_result);
    match tool_name {
        "bash" => {
            if is_error {
                let source = if let TranscriptToolState::Failed(msg) = state {
                    format!("{text}\n{msg}")
                } else {
                    text
                };
                if let Some(code) = extract_exit_code(&source) {
                    return format!("exit {code}");
                }
                return String::new();
            }
            let lines = output_line_count(&text, render_result);
            if lines > 0 {
                plural(lines, "line", "lines")
            } else {
                "no output".to_string()
            }
        }
        "read" => {
            if is_error {
                String::new()
            } else {
                plural(output_line_count(&text, render_result), "line", "lines")
            }
        }
        "grep" => {
            if is_error {
                String::new()
            } else if text.trim() == "No matches found" {
                "no matches".to_string()
            } else {
                plural(output_line_count(&text, render_result), "match", "matches")
            }
        }
        "find" => {
            if is_error {
                String::new()
            } else if text.trim().starts_with("No files found") {
                "no files".to_string()
            } else {
                plural(output_line_count(&text, render_result), "file", "files")
            }
        }
        "ls" => {
            if is_error {
                String::new()
            } else if text.trim() == "(empty directory)" {
                "empty".to_string()
            } else {
                plural(output_line_count(&text, render_result), "entry", "entries")
            }
        }
        _ => String::new(),
    }
}

fn extract_exit_code(text: &str) -> Option<&str> {
    for needle in ["Command exited with code ", "exit status ", "exit code "] {
        if let Some(pos) = text.find(needle) {
            let rest = &text[pos + needle.len()..];
            let digits_end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            if digits_end > 0 {
                return Some(&rest[..digits_end]);
            }
        }
    }
    None
}

/// Shortens leading `cd <long/path> && cmd` -> `cd …/<last> && cmd` (TS `shortenCd`).
pub(crate) fn shorten_cd(line: &str) -> String {
    let Some(rest) = line.strip_prefix("cd") else {
        return line.to_string();
    };
    let trimmed = rest.trim_start_matches([' ', '\t']);
    if trimmed.len() == rest.len() {
        return line.to_string();
    }
    let (path, after_path) = if let Some(inner) = trimmed.strip_prefix('"') {
        let Some(end) = inner.find('"') else {
            return line.to_string();
        };
        let p = &inner[..end];
        if p.contains('$') || p.contains('`') {
            return line.to_string();
        }
        (p, &inner[end + 1..])
    } else if let Some(inner) = trimmed.strip_prefix('\'') {
        let Some(end) = inner.find('\'') else {
            return line.to_string();
        };
        (&inner[..end], &inner[end + 1..])
    } else {
        let end = trimmed
            .find(|c: char| {
                c.is_whitespace()
                    || matches!(c, ';' | '&' | '|' | '\'' | '"' | '`' | '$' | '(' | ')')
            })
            .unwrap_or(trimmed.len());
        if end == 0 {
            return line.to_string();
        }
        (&trimmed[..end], &trimmed[end..])
    };

    let after_ws = after_path.trim_start_matches([' ', '\t']);
    let sep_len = if after_ws.starts_with("&&") {
        2
    } else if after_ws.starts_with(';') {
        1
    } else {
        return line.to_string();
    };
    let ws_before_sep = after_path.len() - after_ws.len();
    let after_sep = &after_ws[sep_len..];
    let tail = after_sep.trim_start_matches([' ', '\t']);
    if tail.is_empty() {
        return line.to_string();
    }
    let sep = &after_path[..ws_before_sep + sep_len + (after_sep.len() - tail.len())];
    let stripped = path.trim_end_matches('/');
    let Some(last) = stripped.rsplit('/').next() else {
        return line.to_string();
    };
    if last.is_empty() || last == "." || last == ".." {
        return line.to_string();
    }
    let short = format!("…/{last}");
    if short.chars().count() >= path.chars().count() {
        return line.to_string();
    }
    format!("cd {short}{sep}{tail}")
}

pub(super) struct ArgParts {
    pub(super) text: String,
    pub(super) suffix: String,
    pub(super) rest: Vec<String>,
}

fn one_line_parts(value: &str) -> ArgParts {
    let mut lines = value.split('\n');
    let first = lines.next().unwrap_or("").trim().to_string();
    let rest: Vec<String> = lines.map(ToString::to_string).collect();
    let suffix = if rest.is_empty() {
        String::new()
    } else {
        format!(" (+{} lines)", rest.len())
    };
    ArgParts {
        text: first,
        suffix,
        rest,
    }
}

pub(super) fn arg_parts(
    args: Option<&serde_json::Value>,
    fallback_detail: Option<&str>,
) -> ArgParts {
    if let Some(obj) = args.and_then(serde_json::Value::as_object) {
        if let Some(cmd) = obj
            .get("command")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let mut parts = one_line_parts(cmd);
            parts.text = shorten_cd(&parts.text);
            return parts;
        }
        for key in ["path", "file_path", "filePath", "pattern", "url", "query"] {
            if let Some(val) = obj
                .get(key)
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return one_line_parts(val);
            }
        }
        for val in obj.values() {
            if let Some(s) = val.as_str().filter(|s| !s.is_empty()) {
                return one_line_parts(s);
            }
        }
    }
    if let Some(detail) = fallback_detail.filter(|s| !s.trim().is_empty()) {
        return one_line_parts(detail);
    }
    ArgParts {
        text: String::new(),
        suffix: String::new(),
        rest: Vec::new(),
    }
}

pub(super) struct NestedSummary {
    pub(super) kinds: String,
    pub(super) breakdown: Vec<(String, usize)>,
    pub(super) failed: usize,
}

pub(super) fn summarize_nested_run(run: &NestedRun) -> NestedSummary {
    if run.calls.is_empty() {
        return NestedSummary {
            kinds: String::new(),
            breakdown: Vec::new(),
            failed: 0,
        };
    }
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut failed = 0usize;
    for call in &run.calls {
        let kind = tool_kind_name(&call.name).to_string();
        *counts.entry(kind).or_insert(0) += 1;
        if call.status.failed() {
            failed += 1;
        }
    }
    let breakdown = sorted_counts(counts);
    let kinds = breakdown
        .iter()
        .map(|(name, count)| format!("{name}×{count}"))
        .collect::<Vec<_>>()
        .join(" ");
    NestedSummary {
        kinds,
        breakdown,
        failed,
    }
}

/// Squeezes thinking text to one preview row, using a word-boundary sliding tail window when `tail == true`.
pub(crate) fn preview_text(text: &str, max_width: usize, tail: bool, ascii: bool) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if max_width <= 1 || flat.is_empty() {
        return String::new();
    }
    let ellipsis = if ascii { "..." } else { "…" };
    let ellipsis_w = UnicodeWidthStr::width(ellipsis);
    if !tail {
        return clip_plain(&flat, max_width, ellipsis);
    }
    if UnicodeWidthStr::width(flat.as_str()) <= max_width {
        return flat;
    }
    let budget = max_width.saturating_sub(ellipsis_w);
    if budget == 0 {
        return String::new();
    }
    let chars: Vec<(usize, char)> = flat.char_indices().collect();
    let mut used = 0usize;
    let mut start_idx = chars.len();
    for (pos, &(_, ch)) in chars.iter().enumerate().rev() {
        let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + cw > budget {
            break;
        }
        used += cw;
        start_idx = pos;
    }
    let start_byte = chars.get(start_idx).map_or(flat.len(), |&(b, _)| b);
    let mut slice = &flat[start_byte..];
    if start_byte > 0
        && let Some(space) = slice.find(' ')
        && space + 1 < slice.len()
    {
        slice = &slice[space + 1..];
    }
    format!("{ellipsis}{}", clip_plain(slice, budget, ""))
}

pub(super) fn clip_plain(text: &str, max_width: usize, ellipsis: &str) -> String {
    if max_width == 0 {
        return String::new();
    }
    if UnicodeWidthStr::width(text) <= max_width {
        return text.to_string();
    }
    let ew = UnicodeWidthStr::width(ellipsis);
    if max_width <= ew {
        return ellipsis.chars().take(max_width).collect();
    }
    let budget = max_width - ew;
    let mut used = 0usize;
    let mut out = String::new();
    for ch in text.chars() {
        let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + cw > budget {
            break;
        }
        used += cw;
        out.push(ch);
    }
    out.push_str(ellipsis);
    out
}

pub(super) fn split_at_cells(text: &str, cells: usize) -> Option<(String, String, usize)> {
    let clipped = clip_plain(text, cells, "");
    if clipped.is_empty() || !text.starts_with(&clipped) {
        return None;
    }
    if let Some(space) = clipped.rfind(' ')
        && space > clipped.len() / 2
    {
        return Some((
            clipped[..space].to_string(),
            text[space + 1..].to_string(),
            1,
        ));
    }
    Some((clipped.clone(), text[clipped.len()..].to_string(), 0))
}

pub(super) struct OverflowRow {
    pub(super) first: String,
    pub(super) second: String,
    pub(super) gap: usize,
    pub(super) more: String,
    pub(super) joined: bool,
}

pub(super) fn second_row(
    text: &str,
    rest: &[String],
    budget: usize,
    room: usize,
    ascii: bool,
) -> Option<OverflowRow> {
    let ellipsis = if ascii { "..." } else { "…" };
    let clip = |val: &str, more: &str| {
        let cap = room.saturating_sub(UnicodeWidthStr::width(more));
        clip_plain(val, cap, ellipsis)
    };
    if UnicodeWidthStr::width(text) > budget {
        let (first, second, gap) = split_at_cells(text, budget)?;
        let more = if rest.is_empty() {
            String::new()
        } else {
            format!(" (+{} lines)", rest.len())
        };
        return Some(OverflowRow {
            first,
            second: clip(&second, &more),
            gap,
            more,
            joined: true,
        });
    }
    let next = rest.iter().position(|line| !line.trim().is_empty())?;
    let remaining = rest.len().saturating_sub(next + 1);
    let more = if remaining == 0 {
        String::new()
    } else {
        format!(" (+{remaining} lines)")
    };
    Some(OverflowRow {
        first: text.to_string(),
        second: clip(rest[next].trim(), &more),
        gap: 0,
        more,
        joined: false,
    })
}

pub(crate) fn tool_color_style(cfg: &TidyConfig, tool_name: &str, theme: &dyn TuiTheme) -> Style {
    let kind = tool_kind_name(tool_name);
    let key = cfg
        .tool_colors
        .get(tool_name)
        .or_else(|| cfg.tool_colors.get(kind))
        .or_else(|| {
            tool_name
                .starts_with("mcp__")
                .then(|| cfg.tool_colors.get("mcp"))
                .flatten()
        })
        .map(String::as_str)
        .unwrap_or("accent");
    theme.resolve_color_or(key, ThemeToken::Accent)
}

pub(super) fn thinking_color_style(cfg: &TidyConfig, theme: &dyn TuiTheme) -> Style {
    theme.resolve_color_or(&cfg.thinking_color, ThemeToken::Warning)
}

pub(super) fn spinner_glyph(animation_frame: usize, ascii: bool) -> &'static str {
    let frames = if ascii {
        &ASCII_SPINNER_FRAMES
    } else {
        &SPINNER_FRAMES
    };
    frames[animation_frame % frames.len()]
}

pub(super) fn tool_duration_ms(entry: &TranscriptEntry) -> Option<f64> {
    let TranscriptEntryKind::Tool {
        state,
        started_elapsed_ms,
        render_result,
        ..
    } = &entry.kind
    else {
        return None;
    };
    if matches!(
        state,
        TranscriptToolState::Pending | TranscriptToolState::Running
    ) {
        return None;
    }
    render_result
        .as_ref()
        .and_then(|r| r.get("durationMs"))
        .and_then(serde_json::Value::as_f64)
        .filter(|v| v.is_finite() && *v >= 0.0)
        .or_else(|| entry.meta.duration_ms.map(|ms| ms as f64))
        .or_else(|| {
            entry
                .meta
                .tool_started_at_ms
                .zip(entry.meta.timestamp_ms)
                .and_then(|(s, e)| (e >= s).then_some((e - s) as f64))
        })
        .or_else(|| started_elapsed_ms.map(|ms| ms as f64))
}

pub(super) fn tool_running_age_ms(entry: &TranscriptEntry, now_ms: i64) -> Option<u64> {
    let TranscriptEntryKind::Tool {
        state,
        started_elapsed_ms,
        ..
    } = &entry.kind
    else {
        return None;
    };
    if !matches!(
        state,
        TranscriptToolState::Pending | TranscriptToolState::Running
    ) {
        return None;
    }
    Some(
        started_elapsed_ms
            .or_else(|| {
                entry
                    .meta
                    .tool_started_at_ms
                    .map(|start| now_ms.saturating_sub(start).max(0) as u64)
            })
            .unwrap_or(RUNNING_ROW_DELAY_MS),
    )
}

pub(crate) fn thought_is_live(
    ui_state: &TidyUiState,
    entries: &[TranscriptEntry],
    index: usize,
    env: &TuiLayoutEnv<'_>,
    now: Instant,
) -> bool {
    if !env.is_running {
        return false;
    }
    let Some(TranscriptEntry {
        kind: TranscriptEntryKind::Assistant {
            streaming: true, ..
        },
        ..
    }) = entries.get(index)
    else {
        return false;
    };
    ui_state.runtime.read().ok().is_some_and(|rt| {
        rt.thought_growth.get(&index).is_some_and(|&(_, at)| {
            now.saturating_duration_since(at).as_millis() < u128::from(THOUGHT_LIVE_MS)
        })
    })
}

pub(super) fn activity_for_tool<'a>(
    cfg: &TidyConfig,
    env: &'a TuiLayoutEnv<'_>,
    id: &ToolCallId,
) -> Option<&'a ActivitySnapshot> {
    if !cfg.background_jobs {
        return None;
    }
    ActivityLookup::by_tool_call(env.activities, id)
}

pub(super) fn describe_activity(activity: &ActivitySnapshot, now_ms: u64) -> String {
    let took = activity.started_at_ms.map(|start| {
        let end = if activity.status.is_in_flight() {
            now_ms
        } else {
            activity.updated_at_ms.unwrap_or(now_ms)
        };
        format_elapsed_whole(end.saturating_sub(start))
    });
    let mut parts = Vec::new();
    match activity.status {
        ActivityStatus::Queued => parts.push("queued".to_string()),
        ActivityStatus::Starting
        | ActivityStatus::Running
        | ActivityStatus::Suspending
        | ActivityStatus::Interrupting => {
            if let Some(ref t) = took {
                let verb = if activity.status == ActivityStatus::Suspending {
                    "suspending"
                } else {
                    "running"
                };
                parts.push(format!("{verb} {t}"));
            } else if activity.status == ActivityStatus::Suspending {
                parts.push("suspending".to_string());
            } else {
                parts.push("running".to_string());
            }
        }
        ActivityStatus::Suspended => {
            if let Some(ref t) = took {
                parts.push(format!("paused {t}"));
            } else {
                parts.push("paused".to_string());
            }
        }
        ActivityStatus::Completed => parts.push("exited 0".to_string()),
        ActivityStatus::Failed => parts.push("failed".to_string()),
        ActivityStatus::Interrupted => parts.push("killed".to_string()),
        ActivityStatus::TimedOut => parts.push("timed out".to_string()),
    }
    if !activity.status.is_in_flight()
        && let Some(t) = took
    {
        parts.push(t);
    }
    parts.join(" · ")
}

/// Computes the aggregate [`GroupSummary`] and optional next repaint delay (ms) for one tool/thinking group.
pub(crate) fn build_group_summary(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    group: &ToolGroup,
    env: &TuiLayoutEnv<'_>,
    now: Instant,
) -> (GroupSummary, Option<u64>) {
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut nested_map: HashMap<String, HashMap<String, usize>> = HashMap::new();
    let mut tool_intervals: Vec<(i64, i64)> = Vec::new();
    let mut duration_fallback_ms = 0.0_f64;
    let mut running: Option<String> = None;
    let mut failed = 0usize;
    let mut nested_failed = 0usize;
    let mut jobs_running = 0usize;
    let mut thoughts = 0usize;
    let mut thinking = false;
    let mut next_repaint: Option<u64> = None;
    let mut note_repaint = |ms: u64| {
        let clamped = ms.max(16);
        next_repaint = Some(next_repaint.map_or(clamped, |cur| cur.min(clamped)));
    };
    let now_epoch_ms = env.now_ms.max(0) as u64;

    for entry in &group.entries {
        match entry {
            GroupEntry::Carrier { index, runs } => {
                thoughts += runs.len();
                if !runs.is_empty() && thought_is_live(ui_state, entries, *index, env, now) {
                    thinking = true;
                    note_repaint(THOUGHT_TICK_MS);
                }
            }
            GroupEntry::Tool { index } => {
                let Some(entry) = entries.get(*index) else {
                    continue;
                };
                let TranscriptEntryKind::Tool {
                    id,
                    name,
                    render_result,
                    state,
                    ..
                } = &entry.kind
                else {
                    continue;
                };
                let is_partial = matches!(
                    state,
                    TranscriptToolState::Pending | TranscriptToolState::Running
                );
                let is_err = !is_partial
                    && (matches!(state, TranscriptToolState::Failed(_))
                        || render_result
                            .as_ref()
                            .and_then(|r| r.get("isError"))
                            .and_then(serde_json::Value::as_bool)
                            == Some(true));
                let act = activity_for_tool(cfg, env, id);
                let act_failed = act.is_some_and(|a| {
                    matches!(a.status, ActivityStatus::Failed | ActivityStatus::TimedOut)
                });
                if is_err || act_failed {
                    failed += 1;
                }
                if let Some(a) = act
                    && a.status.is_in_flight()
                {
                    let elapsed = a
                        .started_at_ms
                        .map_or(RUNNING_ROW_DELAY_MS, |s| now_epoch_ms.saturating_sub(s));
                    if elapsed < RUNNING_ROW_DELAY_MS {
                        note_repaint(RUNNING_ROW_DELAY_MS - elapsed);
                    } else {
                        jobs_running += 1;
                    }
                }
                let kind = tool_kind_name(name).to_string();
                *counts.entry(kind.clone()).or_insert(0) += 1;

                if !is_partial && let Some(run) = nested_run_of(render_result.as_ref()) {
                    let ns = summarize_nested_run(&run);
                    nested_failed += ns.failed;
                    if !ns.breakdown.is_empty() {
                        let owner = nested_map.entry(kind).or_default();
                        for (n_name, n_count) in ns.breakdown {
                            *owner.entry(n_name).or_insert(0) += n_count;
                        }
                    }
                }

                if !is_partial {
                    let start_ms = entry.meta.tool_started_at_ms;
                    let end_ms = entry.meta.timestamp_ms.or_else(|| {
                        render_result
                            .as_ref()
                            .and_then(|r| r.get("timestamp"))
                            .and_then(serde_json::Value::as_i64)
                            .filter(|&ts| ts > 0)
                    });
                    let dur_ms = tool_duration_ms(entry);
                    if let Some(interval) = super::super::turns::tool_execution_interval(
                        start_ms,
                        end_ms,
                        dur_ms.map(|d| d.round() as i64),
                    ) {
                        tool_intervals.push(interval);
                    } else if let Some(d) = dur_ms {
                        duration_fallback_ms += d;
                    }
                }
                if let Some(age) = tool_running_age_ms(entry, env.now_ms) {
                    if age >= RUNNING_ROW_DELAY_MS {
                        if running.is_none() {
                            running = Some(name.clone());
                        }
                    } else {
                        note_repaint(RUNNING_ROW_DELAY_MS - age);
                    }
                }
            }
        }
    }

    let duration_ms = if !tool_intervals.is_empty() {
        super::super::turns::union_ms(&tool_intervals) as f64 + duration_fallback_ms
    } else {
        duration_fallback_ms
    };

    let breakdown = sorted_counts(counts);
    let nested = nested_map
        .into_iter()
        .map(|(owner, map)| (owner, sorted_counts(map)))
        .collect();

    (
        GroupSummary {
            count: group.tool_indices.len(),
            breakdown,
            nested,
            thoughts,
            thinking,
            duration_ms,
            running,
            failed,
            nested_failed,
            jobs_running,
        },
        next_repaint,
    )
}

pub(crate) fn collect_tool_group(
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    start: usize,
) -> (Option<ToolGroup>, usize) {
    let mut group_entries = Vec::new();
    let mut tool_indices = Vec::new();
    let mut member_indices = Vec::new();
    let mut group_run_id: Option<&str> = None;
    let mut cursor = start;

    while cursor < entries.len() {
        let entry = &entries[cursor];
        if let Some(next_rid) = entry.meta.run_id.as_deref()
            && let Some(current_rid) = group_run_id
            && current_rid != next_rid
        {
            break;
        }
        if is_hidden_job_notification(cfg, entry)
            || matches!(
                entry.kind,
                TranscriptEntryKind::Custom {
                    is_message: false,
                    ..
                }
            )
        {
            member_indices.push(cursor);
            cursor += 1;
            continue;
        }
        match &entry.kind {
            TranscriptEntryKind::Tool { .. } if !is_pinned_tool(cfg, entry) => {
                if group_run_id.is_none() {
                    group_run_id = entry.meta.run_id.as_deref();
                }
                tool_indices.push(cursor);
                member_indices.push(cursor);
                group_entries.push(GroupEntry::Tool { index: cursor });
                cursor += 1;
            }
            TranscriptEntryKind::Assistant { .. } => {
                let role =
                    classify_assistant(entry, entries.get(cursor + 1), !tool_indices.is_empty());
                if role == AssistantRole::Carrier {
                    if group_run_id.is_none() {
                        group_run_id = entry.meta.run_id.as_deref();
                    }
                    let runs = thinking_runs(entry);
                    member_indices.push(cursor);
                    group_entries.push(GroupEntry::Carrier {
                        index: cursor,
                        runs,
                    });
                    cursor += 1;
                } else {
                    break;
                }
            }
            _ => break,
        }
    }

    if tool_indices.is_empty() {
        return (None, start);
    }
    let first_tool_idx = tool_indices[0];
    let key = match &entries[first_tool_idx].kind {
        TranscriptEntryKind::Tool { id, .. } => id.as_str().to_string(),
        _ => format!("group:{first_tool_idx}"),
    };
    (
        Some(ToolGroup {
            key,
            entries: group_entries,
            tool_indices,
            member_indices,
        }),
        cursor,
    )
}

pub(crate) fn next_group_is_open(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    start: usize,
) -> bool {
    let (group, _) = collect_tool_group(cfg, entries, start);
    group.is_some_and(|g| ui_state.group_is_open(&g.key, cfg.group_open))
}
