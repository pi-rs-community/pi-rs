//! Aligned multi-row group headers, bash syntax rows, thought rows, and collapsible group blocks.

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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use pi_plugin::ratatui::style::{Modifier, Style};
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{
    AttachmentTransform, MarkdownOpts, RenderedBlock, ThemeToken, TranscriptEntry,
    TranscriptEntryKind, TranscriptToolState, TuiHost, TuiHoverBand, TuiLayoutEnv, TuiSpot,
    TuiTheme,
};
use pi_plugin::{ActivityStatus, PresentationIconSet};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::bash_highlight::highlight_bash_spans;
use crate::config::{TidyConfig, TidyStyle};
use crate::icons::{THOUGHT_ICON, tool_kind_icon};
use crate::nested_calls::nested_run_of;

use super::super::chrome::{
    ACTION_GROUP_HEADER, ACTION_GROUP_THOUGHT_ROW, ACTION_GROUP_TOOL_ROW, TidyFrameOptions,
    clip_spans_to_width, line_width, make_spot, render_tidy_frame_lines, spans_width,
    tidy_frame_chrome_width, tidy_inner_pad_x, trim_blank_line_edges_with_offset,
};
use super::super::state::TidyUiState;
use super::super::turns::{AnchoredDelegateNotice, render_anchored_notice_rows};

use super::collect::*;
use super::{
    GUTTER_CELLS, MIN_ARG_CELLS, NAME_COLUMN_MAX, NAME_COLUMN_MIN, RUNNING_ROW_DELAY_MS,
    THOUGHT_PREVIEW_CELLS,
};

fn compute_group_align(entries: &[TranscriptEntry], group: &ToolGroup) -> GroupAlign {
    let mut name = NAME_COLUMN_MIN;
    let mut note = 0usize;
    let mut duration = 0usize;
    for &idx in &group.tool_indices {
        let Some(TranscriptEntry {
            kind:
                TranscriptEntryKind::Tool {
                    name: tool_name,
                    output,
                    render_result,
                    state,
                    started_elapsed_ms,
                    ..
                },
            ..
        }) = entries.get(idx)
        else {
            continue;
        };
        name = name.max(UnicodeWidthStr::width(tool_name.as_str()));
        let mut n = summarize_result(tool_name, state, output.as_deref(), render_result.as_ref());
        if n.is_empty()
            && !matches!(
                state,
                TranscriptToolState::Pending | TranscriptToolState::Running
            )
            && let Some(run) = nested_run_of(render_result.as_ref())
        {
            let ns = summarize_nested_run(&run);
            if ns.failed > 0 {
                n = format!("{} failed", ns.failed);
            }
        }
        note = note.max(UnicodeWidthStr::width(n.as_str()));
        if let Some(ms) = tool_duration_ms(state, *started_elapsed_ms, render_result.as_ref())
            && ms > 0.0
        {
            duration = duration.max(UnicodeWidthStr::width(format_group_duration(ms).as_str()));
        }
    }
    name = name.min(NAME_COLUMN_MAX);
    GroupAlign {
        name,
        note,
        duration,
    }
}

fn command_column(tool_name: &str, icons: bool, align: GroupAlign) -> usize {
    let icon_w = if icons {
        UnicodeWidthStr::width(tool_kind_icon(tool_name)) + 1
    } else {
        0
    };
    let name_w = UnicodeWidthStr::width(tool_name);
    let pad = align.name.saturating_sub(name_w);
    1 + icon_w + name_w + 1 + 1 + (pad + 1) + 1
}

fn thought_gap(label_width: usize, icons: bool, align: Option<GroupAlign>) -> usize {
    let Some(a) = align else {
        return 2;
    };
    let target = (if icons { 2 } else { 0 }) + a.name + 4;
    target.saturating_sub(label_width).max(2)
}

fn thought_column(icons: bool, align: Option<GroupAlign>, spinner: Option<&str>) -> usize {
    let glyph = spinner.or_else(|| icons.then_some(THOUGHT_ICON));
    let label_text = match glyph {
        Some(g) => format!("{g} thinking"),
        None => "thinking".to_string(),
    };
    let lw = UnicodeWidthStr::width(label_text.as_str());
    1 + lw + thought_gap(lw, icons, align)
}

#[allow(clippy::too_many_arguments)]
fn format_group_header_line(
    cfg: &TidyConfig,
    group_key: &str,
    summary: &GroupSummary,
    open: bool,
    pad: usize,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    theme: &dyn TuiTheme,
    icons: bool,
    ascii: bool,
) -> (Line<'static>, TuiSpot) {
    let glyph = if open {
        if ascii { "v" } else { "▾" }
    } else if ascii {
        ">"
    } else {
        "▸"
    };
    let sep_text = if ascii { " | " } else { " · " };
    let muted = theme.fg(ThemeToken::Muted);
    let calls = plural(summary.count, "call", "calls");

    let mut parts: Vec<Vec<Span<'static>>> = Vec::new();
    if open {
        parts.push(vec![
            Span::styled(format!("{glyph} "), theme.fg(ThemeToken::Accent)),
            Span::styled(calls, theme.fg(ThemeToken::ToolTitle)),
        ]);
    } else {
        parts.push(vec![Span::styled(format!("{glyph} {calls}"), muted)]);
    }

    if !summary.breakdown.is_empty() {
        let mut bd_spans = Vec::new();
        for (idx, (name, count)) in summary.breakdown.iter().enumerate() {
            if idx > 0 {
                bd_spans.push(Span::styled("  ", muted));
            }
            if icons {
                bd_spans.push(Span::styled(
                    format!("{} ", tool_kind_icon(name)),
                    tool_color_style(cfg, name, theme),
                ));
            }
            let nested_suffix = if !open
                && let Some(own) = summary.nested.get(name)
                && !own.is_empty()
            {
                let inner = own
                    .iter()
                    .map(|(k, c)| format!("{k}×{c}"))
                    .collect::<Vec<_>>()
                    .join(" ");
                format!(" ({inner})")
            } else {
                String::new()
            };
            bd_spans.push(Span::styled(
                format!("{name}×{count}{nested_suffix}"),
                muted,
            ));
        }
        parts.push(bd_spans);
    }

    if summary.failed > 0 {
        let style = if open {
            muted
        } else {
            theme.fg(ThemeToken::Error)
        };
        parts.push(vec![Span::styled(
            format!("{} failed", summary.failed),
            style,
        )]);
    }
    if summary.nested_failed > 0 {
        let style = if open {
            muted
        } else {
            theme.fg(ThemeToken::Error)
        };
        parts.push(vec![Span::styled(
            format!("{} nested failed", summary.nested_failed),
            style,
        )]);
    }

    if summary.thinking || summary.thoughts > 0 {
        let spin = spinner_glyph(env.animation_frame, ascii);
        let t_glyph = if summary.thinking {
            Some(spin)
        } else if icons {
            Some(THOUGHT_ICON)
        } else {
            None
        };
        let label = match t_glyph {
            Some(g) => format!(
                "{g} {}",
                if summary.thinking {
                    "thinking".to_string()
                } else {
                    plural(summary.thoughts, "thought", "thoughts")
                }
            ),
            None => {
                if summary.thinking {
                    "thinking".to_string()
                } else {
                    plural(summary.thoughts, "thought", "thoughts")
                }
            }
        };
        let insert_at = parts.len().saturating_sub(usize::from(summary.failed > 0));
        parts.insert(
            insert_at,
            vec![Span::styled(label, thinking_color_style(cfg, theme))],
        );
    }

    if summary.jobs_running > 0 {
        let spin = spinner_glyph(env.animation_frame, ascii);
        parts.push(vec![Span::styled(
            format!("{spin} {} running", summary.jobs_running),
            theme.fg(ThemeToken::Accent),
        )]);
    }

    if let Some(ref running) = summary.running {
        parts.push(vec![Span::styled(
            format!("running {running}"),
            theme.fg(ThemeToken::Warning),
        )]);
    } else if cfg.show_duration && summary.duration_ms > 0.0 {
        let dur = format_group_duration(summary.duration_ms);
        if !dur.is_empty() {
            parts.push(vec![Span::styled(dur, muted)]);
        }
    }

    let mut row = Vec::new();
    if pad > 0 {
        row.push(Span::raw(" ".repeat(pad)));
    }
    row.push(Span::raw(" "));
    for (idx, part) in parts.into_iter().enumerate() {
        if idx > 0 {
            row.push(Span::styled(sep_text, muted));
        }
        row.extend(part);
    }
    let line = Line::from(clip_spans_to_width(row, width, ascii));
    let spot = make_spot(
        0,
        pad,
        width.max(pad + 1),
        ACTION_GROUP_HEADER,
        group_key.to_string(),
        TuiHoverBand::FullLine,
    );
    (line, spot)
}

fn highlight_bash_ratatui(cmd: &str, theme: &dyn TuiTheme) -> Vec<Span<'static>> {
    highlight_bash_spans(cmd)
        .into_iter()
        .map(|span| {
            let mut style = span
                .style
                .fg
                .as_ref()
                .and_then(|c| theme.resolve_style_color(c))
                .map(|fg| Style::default().fg(fg))
                .unwrap_or_else(|| theme.fg(ThemeToken::ToolOutput));
            if span.style.modifiers.bold {
                style = style.add_modifier(Modifier::BOLD);
            }
            Span::styled(span.text, style)
        })
        .collect()
}

fn slice_spans_by_col(
    spans: &[Span<'static>],
    col_start: usize,
    col_len: usize,
) -> Vec<Span<'static>> {
    if col_len == 0 {
        return Vec::new();
    }
    let col_end = col_start + col_len;
    let mut cur = 0usize;
    let mut out = Vec::new();
    for span in spans {
        let mut buf = String::new();
        for ch in span.content.chars() {
            let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
            let next = cur + cw;
            if next > col_start && cur < col_end {
                buf.push(ch);
            }
            cur = next;
            if cur >= col_end {
                break;
            }
        }
        if !buf.is_empty() {
            out.push(Span::styled(buf, span.style));
        }
        if cur >= col_end {
            break;
        }
    }
    out
}

fn paint_bash_joined(
    first: &str,
    second: &str,
    gap: usize,
    theme: &dyn TuiTheme,
) -> (Vec<Span<'static>>, Vec<Span<'static>>) {
    let joined = format!("{first}{}{second}", " ".repeat(gap));
    let spans = highlight_bash_ratatui(&joined, theme);
    let first_w = UnicodeWidthStr::width(first);
    let second_w = UnicodeWidthStr::width(second);
    (
        slice_spans_by_col(&spans, 0, first_w),
        slice_spans_by_col(&spans, first_w + gap, second_w),
    )
}

#[allow(clippy::too_many_arguments)]
fn build_tool_row_lines(
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    index: usize,
    align: GroupAlign,
    is_expanded_l2: bool,
    pad: usize,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    theme: &dyn TuiTheme,
    icons: bool,
    ascii: bool,
) -> Vec<Line<'static>> {
    let Some(TranscriptEntry {
        kind:
            TranscriptEntryKind::Tool {
                id,
                name,
                detail,
                input,
                output,
                render_result,
                state,
                started_elapsed_ms,
                ..
            },
        ..
    }) = entries.get(index)
    else {
        return Vec::new();
    };

    let pad_str = " ".repeat(pad);
    let gutter_style = theme.fg(ThemeToken::BorderMuted);
    let gutter_normal = if ascii { " |" } else { " │" };
    let gutter_tick = if ascii { " |-" } else { " ├─" };
    let row_width = width.saturating_sub(pad + GUTTER_CELLS).max(4);
    let prefix_line = |row_spans: Vec<Span<'static>>, is_first: bool| -> Line<'static> {
        let mut full = Vec::with_capacity(row_spans.len() + 3);
        if !pad_str.is_empty() {
            full.push(Span::raw(pad_str.clone()));
        }
        if is_first && is_expanded_l2 {
            full.push(Span::styled(gutter_tick, gutter_style));
            let mut iter = row_spans.into_iter();
            if let Some(first) = iter.next() {
                if let Some(rest) = first.content.strip_prefix(' ') {
                    if !rest.is_empty() {
                        full.push(Span::styled(rest.to_string(), first.style));
                    }
                } else {
                    full.push(first);
                }
            }
            full.extend(iter);
        } else {
            full.push(Span::styled(gutter_normal, gutter_style));
            full.extend(row_spans);
        }
        Line::from(clip_spans_to_width(full, width, ascii))
    };

    if let Some(activity) = activity_for_tool(cfg, env, id) {
        let spin = spinner_glyph(env.animation_frame, ascii);
        let (status_glyph, status_style) = match activity.status {
            ActivityStatus::Queued
            | ActivityStatus::Starting
            | ActivityStatus::Running
            | ActivityStatus::Suspending
            | ActivityStatus::Interrupting => (spin, theme.fg(ThemeToken::Accent)),
            ActivityStatus::Suspended => (
                if ascii { "||" } else { "‖" },
                theme.fg(ThemeToken::Warning),
            ),
            ActivityStatus::Completed => {
                (if ascii { "+" } else { "✓" }, theme.fg(ThemeToken::Success))
            }
            ActivityStatus::Failed | ActivityStatus::TimedOut => {
                (if ascii { "x" } else { "✗" }, theme.fg(ThemeToken::Error))
            }
            ActivityStatus::Interrupted => {
                (if ascii { "-" } else { "⊘" }, theme.fg(ThemeToken::Muted))
            }
        };
        let icon = if icons {
            format!("{} ", tool_kind_icon(name))
        } else {
            String::new()
        };
        let name_pad = align
            .name
            .saturating_sub(UnicodeWidthStr::width(name.as_str()));
        let job_name = activity
            .status_bar_label
            .as_deref()
            .unwrap_or(activity.kind.as_str())
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let desc = describe_activity(activity, env.now_ms.max(0) as u64);
        let desc_style = match activity.status {
            ActivityStatus::Failed | ActivityStatus::TimedOut => theme.fg(ThemeToken::Error),
            ActivityStatus::Running
            | ActivityStatus::Starting
            | ActivityStatus::Suspending
            | ActivityStatus::Suspended
            | ActivityStatus::Queued => theme.fg(ThemeToken::Warning),
            _ => theme.fg(ThemeToken::Muted),
        };
        let row_spans = vec![
            Span::raw(" "),
            Span::styled(format!("{icon}{name}"), tool_color_style(cfg, name, theme)),
            Span::raw(" "),
            Span::styled(status_glyph, status_style),
            Span::raw(" ".repeat(name_pad + 1)),
            Span::styled(format!(" {job_name}"), theme.fg(ThemeToken::ToolOutput)),
            Span::raw("  "),
            Span::styled(desc, desc_style),
        ];
        return vec![prefix_line(row_spans, true)];
    }

    let is_partial = matches!(
        state,
        TranscriptToolState::Pending | TranscriptToolState::Running
    );
    let is_error = !is_partial
        && (matches!(state, TranscriptToolState::Failed(_))
            || render_result
                .as_ref()
                .and_then(|r| r.get("isError"))
                .and_then(serde_json::Value::as_bool)
                == Some(true));
    let silent = is_silent_failure(state, output.as_deref(), render_result.as_ref());
    let dim_style = theme.fg(ThemeToken::Dim);
    let muted_style = theme.fg(ThemeToken::Muted);
    let body_text_style = if silent {
        dim_style
    } else {
        theme.fg(ThemeToken::ToolOutput)
    };
    let meta_style = if silent { dim_style } else { muted_style };

    let (status_glyph, status_style) = if is_partial {
        (if ascii { "." } else { "⋯" }, muted_style)
    } else if is_error {
        (if ascii { "x" } else { "✗" }, theme.fg(ThemeToken::Error))
    } else {
        (if ascii { "+" } else { "✓" }, theme.fg(ThemeToken::Success))
    };

    let icon = if icons {
        format!("{} ", tool_kind_icon(name))
    } else {
        String::new()
    };
    let name_style = if silent {
        dim_style
    } else {
        tool_color_style(cfg, name, theme)
    };
    let name_pad = align
        .name
        .saturating_sub(UnicodeWidthStr::width(name.as_str()));
    let head_spans = vec![
        Span::raw(" "),
        Span::styled(format!("{icon}{name}"), name_style),
        Span::raw(" "),
        Span::styled(status_glyph, status_style),
        Span::raw(" ".repeat(name_pad + 1)),
    ];
    let head_w = spans_width(&head_spans);

    let parsed_args = input
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    let nested = (!is_partial)
        .then(|| nested_run_of(render_result.as_ref()))
        .flatten()
        .map(|run| summarize_nested_run(&run));
    let parts = if let Some(ref ns) = nested
        && !ns.kinds.is_empty()
    {
        ArgParts {
            text: ns.kinds.clone(),
            suffix: String::new(),
            rest: Vec::new(),
        }
    } else {
        arg_parts(parsed_args.as_ref(), detail.as_deref())
    };

    let note = summarize_result(name, state, output.as_deref(), render_result.as_ref());
    let failed_note = nested
        .as_ref()
        .filter(|ns| ns.failed > 0)
        .map(|ns| format!("{} failed", ns.failed))
        .unwrap_or_default();
    let duration = if cfg.show_duration
        && let Some(ms) = tool_duration_ms(state, *started_elapsed_ms, render_result.as_ref())
        && ms > 0.0
    {
        format_group_duration(ms)
    } else {
        String::new()
    };

    let shown_note = if !note.is_empty() {
        note.as_str()
    } else {
        failed_note.as_str()
    };
    let note_pad = align
        .note
        .saturating_sub(UnicodeWidthStr::width(shown_note));
    let dur_pad = align
        .duration
        .saturating_sub(UnicodeWidthStr::width(duration.as_str()));

    let mut tail_spans: Vec<Span<'static>> = Vec::new();
    if !note.is_empty() || !failed_note.is_empty() {
        if note_pad > 0 {
            tail_spans.push(Span::raw(" ".repeat(note_pad)));
        }
        if !note.is_empty() {
            tail_spans.push(Span::styled(note.clone(), meta_style));
        }
        if !note.is_empty() && !failed_note.is_empty() {
            tail_spans.push(Span::styled(if ascii { " | " } else { " · " }, muted_style));
        }
        if !failed_note.is_empty() {
            tail_spans.push(Span::styled(failed_note, theme.fg(ThemeToken::Error)));
        }
    }
    if !duration.is_empty() {
        if !tail_spans.is_empty() {
            tail_spans.push(Span::styled(if ascii { " | " } else { " · " }, muted_style));
        }
        if dur_pad > 0 {
            tail_spans.push(Span::raw(" ".repeat(dur_pad)));
        }
        tail_spans.push(Span::styled(duration, meta_style));
    }

    let has_tail = !tail_spans.is_empty();
    let tail_with_lead_w = if has_tail {
        2 + spans_width(&tail_spans)
    } else {
        0
    };

    let fixed = head_w + 1;
    let keep_tail = has_tail && row_width >= fixed + tail_with_lead_w + MIN_ARG_CELLS;
    let mut budget = row_width.saturating_sub(fixed + if keep_tail { tail_with_lead_w } else { 0 });
    let mut shown_suffix = parts.suffix.clone();
    let suffix_w = UnicodeWidthStr::width(shown_suffix.as_str());
    if budget.saturating_sub(suffix_w) < MIN_ARG_CELLS {
        shown_suffix.clear();
    } else {
        budget = budget.saturating_sub(suffix_w);
    }

    let highlight = cfg.highlight_bash && !silent && name == "bash";
    let paint_arg = |val: &str, more: &str| -> Vec<Span<'static>> {
        if highlight {
            let mut out = highlight_bash_ratatui(val, theme);
            if !more.is_empty() {
                out.push(Span::styled(more.to_string(), muted_style));
            }
            out
        } else {
            vec![Span::styled(format!("{val}{more}"), body_text_style)]
        }
    };

    let room = row_width.saturating_sub(head_w + 1);
    let overflow =
        if cfg.tool_row_lines == 2 && !parts.text.is_empty() && budget > 1 && room >= MIN_ARG_CELLS
        {
            second_row(&parts.text, &parts.rest, budget, room, ascii)
        } else {
            None
        };

    let (detail_spans, below_spans) = if let Some(ov) = overflow {
        let (first_spans, second_spans) = if highlight && ov.joined {
            paint_bash_joined(&ov.first, &ov.second, ov.gap, theme)
        } else {
            (paint_arg(&ov.first, ""), paint_arg(&ov.second, ""))
        };
        let mut d = vec![Span::raw(" ")];
        d.extend(first_spans);
        let mut b = vec![Span::raw(" ".repeat(head_w + 1))];
        b.extend(second_spans);
        if !ov.more.is_empty() {
            b.push(Span::styled(ov.more, muted_style));
        }
        (d, Some(b))
    } else if !parts.text.is_empty() && budget > 1 {
        let ellipsis = if ascii { "..." } else { "…" };
        let clipped = clip_plain(&parts.text, budget, ellipsis);
        let mut d = vec![Span::raw(" ")];
        d.extend(paint_arg(&clipped, &shown_suffix));
        (d, None)
    } else {
        (Vec::new(), None)
    };

    let mut row1 = head_spans;
    row1.extend(detail_spans);
    if keep_tail {
        let used = spans_width(&row1) + tail_with_lead_w;
        let gap = row_width.saturating_sub(used);
        row1.push(Span::raw(" ".repeat(gap + 2)));
        row1.extend(tail_spans);
    }

    let mut out = vec![prefix_line(row1, true)];
    if let Some(row2) = below_spans {
        out.push(prefix_line(row2, false));
    }
    out
}

fn format_thought_row_spans(
    cfg: &TidyConfig,
    preview: &str,
    align: Option<GroupAlign>,
    quiet: bool,
    spinner: Option<&str>,
    theme: &dyn TuiTheme,
    icons: bool,
) -> Vec<Span<'static>> {
    let glyph = spinner.or_else(|| icons.then_some(THOUGHT_ICON));
    let label_text = match glyph {
        Some(g) => format!("{g} thinking"),
        None => "thinking".to_string(),
    };
    let label_w = UnicodeWidthStr::width(label_text.as_str());
    let gap = thought_gap(label_w, icons, align);
    let label_style = thinking_color_style(cfg, theme).add_modifier(Modifier::ITALIC);
    let body_style = theme
        .fg(if quiet {
            ThemeToken::Dim
        } else {
            ThemeToken::ThinkingText
        })
        .add_modifier(Modifier::ITALIC);
    let mut spans = vec![
        Span::raw(" "),
        Span::styled(label_text, label_style),
        Span::raw(" ".repeat(gap)),
    ];
    if !preview.is_empty() {
        spans.push(Span::styled(preview.to_string(), body_style));
    }
    spans
}

/// Renders one standalone thinking segment on a boundary assistant message.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_standalone_thinking_segment(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    transcript_index: usize,
    segment_index: usize,
    thinking_text: &str,
    streaming: bool,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> (
    Vec<Line<'static>>,
    Vec<TuiSpot>,
    Option<Arc<dyn Any + Send + Sync>>,
) {
    let theme = host.theme();
    let pad = 0usize;
    let inner_pad_x = tidy_inner_pad_x(env);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let expanded = ui_state.thought_expanded(transcript_index, segment_index);
    let live =
        streaming && thought_is_live(ui_state, entries, transcript_index, env, Instant::now());
    let spinner = live.then(|| spinner_glyph(env.animation_frame, ascii));
    let payload = format!("\n{transcript_index}\n{segment_index}");

    if expanded {
        let chrome_w = tidy_frame_chrome_width(inner_pad_x);
        let inner_w = width.saturating_sub(chrome_w).max(8);
        let thinking_style = theme
            .fg(ThemeToken::ThinkingText)
            .add_modifier(Modifier::ITALIC);
        let rendered = host.render_markdown(
            thinking_text,
            MarkdownOpts {
                width: Some(inner_w),
                padding_x: 0,
                padding_y: 0,
                code_block_indent: env.code_block_indent,
                default_style: Some(thinking_style),
                hyperlinks: env.hyperlinks,
                streaming,
                allow_mermaid: false,
                show_images: false,
                chip_prefix: None,
                run_middleware: false,
            },
        );
        let (body, leading_blank) = trim_blank_line_edges_with_offset(rendered.lines);
        let body_len = body.len();
        let border_style = thinking_color_style(cfg, theme);
        let glyph = spinner.or_else(|| icons.then_some(THOUGHT_ICON));
        let label = match glyph {
            Some(g) => format!("{g} thinking"),
            None => "thinking".to_string(),
        };
        let mut opts = TidyFrameOptions::new(TidyStyle::Frame, width.max(6), pad, border_style);
        opts.inner_pad_x = inner_pad_x;
        opts.title_spans = vec![Span::styled(
            label,
            border_style.add_modifier(Modifier::ITALIC),
        )];
        opts.icons = icons;
        opts.ascii = ascii;
        let (lines, mut spots) = render_tidy_frame_lines(body, &opts, theme);
        let attachments = host.transform_attachments(
            rendered.host_attachments,
            opts.attachment_transform(leading_blank, Some(body_len)),
        );
        spots.push(make_spot(
            0,
            pad,
            width.saturating_sub(pad).max(pad + 1),
            ACTION_GROUP_THOUGHT_ROW,
            payload,
            TuiHoverBand::FullLine,
        ));
        return (lines, spots, attachments);
    }

    let label_cells = if icons || spinner.is_some() { 12 } else { 10 };
    let avail = width.saturating_sub(pad.saturating_mul(2) + label_cells + 1);
    let budget = if live {
        avail
    } else {
        avail.min(THOUGHT_PREVIEW_CELLS)
    };
    let preview = preview_text(thinking_text, budget, live, ascii);
    let mut row = Vec::new();
    if pad > 0 {
        row.push(Span::raw(" ".repeat(pad)));
    }
    row.extend(format_thought_row_spans(
        cfg, &preview, None, false, spinner, theme, icons,
    ));
    let line = Line::from(clip_spans_to_width(row, width, ascii));
    let spot = make_spot(
        0,
        pad,
        width.saturating_sub(pad).max(pad + 1),
        ACTION_GROUP_THOUGHT_ROW,
        payload,
        TuiHoverBand::FullLine,
    );
    (vec![line], vec![spot], None)
}

/// Renders one complete 3-level [`ToolGroup`] into a [`RenderedBlock`] plus optional repaint delay.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_tool_group_block(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    group: &ToolGroup,
    anchored_by_tool: &HashMap<String, Vec<AnchoredDelegateNotice>>,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> (RenderedBlock, Option<u64>) {
    let now = Instant::now();
    let theme = host.theme();
    let pad = 0usize;
    let width_usize = width.max(1);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let open = ui_state.group_is_open(&group.key, cfg.group_open);
    let (summary, next_repaint) = build_group_summary(ui_state, cfg, entries, group, env, now);
    let align = compute_group_align(entries, group);

    let mut lines: Vec<Line<'static>> = Vec::new();
    let mut spots: Vec<TuiSpot> = Vec::new();
    let mut scroll_regions: Vec<pi_plugin::ratatui::TuiScrollRegion> = Vec::new();
    let mut attachment_parts: Vec<Arc<dyn Any + Send + Sync>> = Vec::new();

    let (header_line, header_spot) = format_group_header_line(
        cfg,
        &group.key,
        &summary,
        open,
        pad,
        width_usize,
        env,
        theme,
        icons,
        ascii,
    );
    lines.push(header_line);
    spots.push(header_spot);

    let pad_str = " ".repeat(pad);
    let gutter_style = theme.fg(ThemeToken::BorderMuted);
    let gutter_normal = if ascii { " |" } else { " │" };
    let gutter_tick = if ascii { " |-" } else { " ├─" };

    let metrics_w = 2 + if align.note > 0 { align.note + 3 } else { 0 } + align.duration;
    let thought_context =
        pad + GUTTER_CELLS + 1 + if icons { 2 } else { 0 } + align.name + 4 + metrics_w;
    let thought_budget = width_usize.saturating_sub(thought_context).max(8);

    for entry in &group.entries {
        match entry {
            GroupEntry::Carrier { index, runs } => {
                if runs.is_empty() {
                    continue;
                }
                let live = thought_is_live(ui_state, entries, *index, env, now);
                if !open && !live {
                    continue;
                }
                for (seg_idx, run_text) in runs.iter().enumerate() {
                    let payload = format!("{}\n{}\n{}", group.key, index, seg_idx);
                    let expanded = open && ui_state.thought_expanded(*index, seg_idx);
                    if expanded {
                        let col = thought_column(icons, Some(align), None);
                        let body_w = width_usize.saturating_sub(pad + GUTTER_CELLS + col).max(8);
                        let thinking_style = theme
                            .fg(ThemeToken::ThinkingText)
                            .add_modifier(Modifier::ITALIC);
                        let rendered = host.render_markdown(
                            run_text,
                            MarkdownOpts {
                                width: Some(body_w),
                                padding_x: 0,
                                padding_y: 0,
                                code_block_indent: env.code_block_indent,
                                default_style: Some(thinking_style),
                                hyperlinks: env.hyperlinks,
                                streaming: live,
                                allow_mermaid: false,
                                show_images: false,
                                chip_prefix: None,
                                run_middleware: false,
                            },
                        );
                        let (body_lines, leading_blank) =
                            trim_blank_line_edges_with_offset(rendered.lines);
                        let body_len = body_lines.len();
                        let label_spans = format_thought_row_spans(
                            cfg,
                            "",
                            Some(align),
                            false,
                            None,
                            theme,
                            icons,
                        );
                        let mut first_row = Vec::new();
                        if !pad_str.is_empty() {
                            first_row.push(Span::raw(pad_str.clone()));
                        }
                        first_row.push(Span::styled(gutter_tick, gutter_style));
                        let mut iter = label_spans.into_iter();
                        if let Some(first_sp) = iter.next()
                            && first_sp.content != " "
                        {
                            first_row.push(first_sp);
                        }
                        first_row.extend(iter);
                        let mut body_iter = body_lines.into_iter();
                        if let Some(first_body) = body_iter.next() {
                            first_row.extend(first_body.spans);
                        }
                        let row_idx = lines.len();
                        let col_shift = pad + GUTTER_CELLS + col;
                        if let Some(att) = host.transform_attachments(
                            rendered.host_attachments,
                            AttachmentTransform {
                                skip_rows: leading_blank,
                                max_rows: Some(body_len),
                                max_cols: Some(width_usize.saturating_sub(col_shift)),
                                row_offset: row_idx,
                                col_offset: col_shift,
                            },
                        ) {
                            attachment_parts.push(att);
                        }
                        lines.push(Line::from(clip_spans_to_width(
                            first_row,
                            width_usize,
                            ascii,
                        )));
                        spots.push(make_spot(
                            row_idx,
                            pad,
                            width_usize.max(pad + 1),
                            ACTION_GROUP_THOUGHT_ROW,
                            payload,
                            TuiHoverBand::FullLine,
                        ));
                        let body_pad = " ".repeat(col);
                        for extra in body_iter {
                            let mut row = Vec::with_capacity(extra.spans.len() + 3);
                            if !pad_str.is_empty() {
                                row.push(Span::raw(pad_str.clone()));
                            }
                            row.push(Span::styled(gutter_normal, gutter_style));
                            row.push(Span::raw(body_pad.clone()));
                            row.extend(extra.spans);
                            lines.push(Line::from(clip_spans_to_width(row, width_usize, ascii)));
                        }
                    } else {
                        let preview = preview_text(run_text, thought_budget, live, ascii);
                        let row_spans = format_thought_row_spans(
                            cfg,
                            &preview,
                            Some(align),
                            !live,
                            None,
                            theme,
                            icons,
                        );
                        let mut full = Vec::with_capacity(row_spans.len() + 2);
                        if !pad_str.is_empty() {
                            full.push(Span::raw(pad_str.clone()));
                        }
                        full.push(Span::styled(gutter_normal, gutter_style));
                        full.extend(row_spans);
                        let row_idx = lines.len();
                        lines.push(Line::from(clip_spans_to_width(full, width_usize, ascii)));
                        spots.push(make_spot(
                            row_idx,
                            pad,
                            width_usize.max(pad + 1),
                            ACTION_GROUP_THOUGHT_ROW,
                            payload,
                            TuiHoverBand::FullLine,
                        ));
                    }
                }
            }
            GroupEntry::Tool { index } => {
                let Some(TranscriptEntry {
                    kind:
                        TranscriptEntryKind::Tool {
                            id,
                            name,
                            state,
                            started_elapsed_ms,
                            ..
                        },
                    ..
                }) = entries.get(*index)
                else {
                    continue;
                };
                if !open {
                    let running_long_enough = tool_running_age_ms(state, *started_elapsed_ms)
                        .is_some_and(|age| age >= RUNNING_ROW_DELAY_MS);
                    let job_long_enough = activity_for_tool(cfg, env, id).is_some_and(|a| {
                        a.status.is_in_flight()
                            && a.started_at_ms.is_none_or(|s| {
                                let now_ms = env.now_ms.max(0) as u64;
                                now_ms.saturating_sub(s) >= RUNNING_ROW_DELAY_MS
                            })
                    });
                    if !running_long_enough && !job_long_enough {
                        if let Some(notices) = anchored_by_tool.get(id.as_str()) {
                            let prefix = format!("{pad_str}{gutter_normal} ");
                            let base_line = lines.len();
                            let (n_lines, n_spots, n_attachments) = render_anchored_notice_rows(
                                ui_state,
                                cfg,
                                notices,
                                true,
                                &prefix,
                                pad,
                                width_usize,
                                env,
                                host,
                            );
                            if let Some(att) = host.transform_attachments(
                                n_attachments,
                                AttachmentTransform {
                                    row_offset: base_line,
                                    ..AttachmentTransform::default()
                                },
                            ) {
                                attachment_parts.push(att);
                            }
                            for mut s in n_spots {
                                s.line += base_line;
                                spots.push(s);
                            }
                            lines.extend(n_lines);
                        }
                        continue;
                    }
                }

                let payload = format!("{}\n{}", group.key, index);
                let expanded_l2 = open && ui_state.group_tool_expanded(*index);
                let row_start = lines.len();
                let tool_rows = build_tool_row_lines(
                    cfg,
                    entries,
                    *index,
                    align,
                    expanded_l2,
                    pad,
                    width_usize,
                    env,
                    theme,
                    icons,
                    ascii,
                );
                let row_count = tool_rows.len();
                lines.extend(tool_rows);
                for offset in 0..row_count {
                    spots.push(make_spot(
                        row_start + offset,
                        pad,
                        width_usize.max(pad + 1),
                        ACTION_GROUP_TOOL_ROW,
                        payload.clone(),
                        TuiHoverBand::FullLine,
                    ));
                }

                if expanded_l2 {
                    let body_col = command_column(name, icons, align);
                    let col_shift = pad + GUTTER_CELLS + body_col;
                    let body_width = width_usize.saturating_sub(col_shift).max(1);
                    if let Some(mut rendered) =
                        host.render_tool_body(*index, body_width, true, true)
                    {
                        let mut clip_meta = None;
                        if let Some(max_rows) = env.expanded_tool_max_lines
                            && rendered.lines.len() > max_rows
                        {
                            let clipped = host.clip_scrollable_view(
                                *index as u64,
                                rendered,
                                body_width,
                                max_rows,
                            );
                            rendered = clipped.view;
                            clip_meta = clipped.meta;
                        }
                        let body_pad = " ".repeat(body_col);
                        let body_base_line = lines.len();
                        if let Some(att) = host.transform_attachments(
                            rendered.host_attachments,
                            AttachmentTransform {
                                max_cols: Some(width_usize.saturating_sub(col_shift)),
                                row_offset: body_base_line,
                                col_offset: col_shift,
                                ..AttachmentTransform::default()
                            },
                        ) {
                            attachment_parts.push(att);
                        }
                        for mut spot in rendered.spots {
                            spot.line += body_base_line;
                            spot.col_start += col_shift;
                            spot.col_end += col_shift;
                            spots.push(spot);
                        }
                        for region in rendered.scroll_regions {
                            let mut shifted = region.shifted(body_base_line, col_shift);
                            shifted.col_end = shifted.col_end.min(width_usize);
                            if shifted.col_end > shifted.col_start {
                                scroll_regions.push(shifted);
                            }
                        }
                        for body_line in rendered.lines {
                            let mut row = Vec::with_capacity(body_line.spans.len() + 3);
                            if !pad_str.is_empty() {
                                row.push(Span::raw(pad_str.clone()));
                            }
                            row.push(Span::styled(gutter_normal, gutter_style));
                            row.push(Span::raw(body_pad.clone()));
                            row.extend(body_line.spans);
                            if line_width(&Line::from(row.clone())) > width_usize {
                                lines.push(Line::from(clip_spans_to_width(
                                    row,
                                    width_usize,
                                    ascii,
                                )));
                            } else {
                                lines.push(Line::from(row));
                            }
                        }
                        if let Some(meta) = clip_meta {
                            let start = meta.offset.saturating_add(1).min(meta.total_lines);
                            let end = meta
                                .offset
                                .saturating_add(meta.visible_lines)
                                .min(meta.total_lines);
                            let indicator = if ascii {
                                format!("^v {start}-{end} / {}", meta.total_lines)
                            } else {
                                format!("↕ {start}–{end} / {}", meta.total_lines)
                            };
                            let mut footer = Vec::with_capacity(4);
                            if !pad_str.is_empty() {
                                footer.push(Span::raw(pad_str.clone()));
                            }
                            footer.push(Span::styled(gutter_normal, gutter_style));
                            footer.push(Span::raw(body_pad));
                            footer.push(Span::styled(indicator, theme.fg(ThemeToken::Dim)));
                            if line_width(&Line::from(footer.clone())) > width_usize {
                                lines.push(Line::from(clip_spans_to_width(
                                    footer,
                                    width_usize,
                                    ascii,
                                )));
                            } else {
                                lines.push(Line::from(footer));
                            }
                        }
                    }
                }

                if let Some(notices) = anchored_by_tool.get(id.as_str()) {
                    let body_col = command_column(name, icons, align);
                    let prefix = format!("{pad_str}{gutter_normal}{}", " ".repeat(body_col));
                    let base_line = lines.len();
                    let (n_lines, n_spots, n_attachments) = render_anchored_notice_rows(
                        ui_state,
                        cfg,
                        notices,
                        !open,
                        &prefix,
                        pad,
                        width_usize,
                        env,
                        host,
                    );
                    if let Some(att) = host.transform_attachments(
                        n_attachments,
                        AttachmentTransform {
                            row_offset: base_line,
                            ..AttachmentTransform::default()
                        },
                    ) {
                        attachment_parts.push(att);
                    }
                    for mut s in n_spots {
                        s.line += base_line;
                        spots.push(s);
                    }
                    lines.extend(n_lines);
                }
            }
        }
    }

    (
        RenderedBlock {
            transcript_index: group.tool_indices.first().copied(),
            extension_index: None,
            group_key: Some(group.key.clone()),
            lines: Arc::new(lines),
            spots: Arc::new(spots),
            scroll_regions: Arc::new(scroll_regions),
            background_spans: Arc::new(Vec::new()),
            is_prompt_boundary: false,
            working: false,
            gap_before: None,
            host_attachments: host.merge_attachments(attachment_parts),
        },
        next_repaint,
    )
}

/// Scans `entries` starting at `start` to collect a contiguous [`ToolGroup`].
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shortens_cd_prefix_and_preserves_dot_paths() {
        assert_eq!(
            shorten_cd("cd ~/Projects/fork/pi/pi-tidy && rg x"),
            "cd …/pi-tidy && rg x"
        );
        assert_eq!(shorten_cd("cd \"/tmp/long/dir\"; ls"), "cd …/dir; ls");
        assert_eq!(shorten_cd("cd .. && ls"), "cd .. && ls");
        assert_eq!(shorten_cd("cd /tmp && ls"), "cd /tmp && ls");
        assert_eq!(shorten_cd("echo hi"), "echo hi");
    }

    #[test]
    fn summarizes_builtin_tool_results_and_silent_failures() {
        assert_eq!(
            summarize_result(
                "bash",
                &TranscriptToolState::Succeeded,
                Some("a\nb\n"),
                None
            ),
            "2 lines"
        );
        assert_eq!(
            summarize_result(
                "bash",
                &TranscriptToolState::Succeeded,
                Some("(no output)"),
                None
            ),
            "no output"
        );
        assert_eq!(
            summarize_result(
                "bash",
                &TranscriptToolState::Failed("Command exited with code 2".into()),
                Some(""),
                None
            ),
            "exit 2"
        );
        assert!(is_silent_failure(
            &TranscriptToolState::Failed("exit 1".into()),
            Some("Command exited with code 1"),
            None
        ));
        assert!(!is_silent_failure(
            &TranscriptToolState::Failed("exit 1".into()),
            Some("permission denied\nCommand exited with code 1"),
            None
        ));
        assert_eq!(
            summarize_result(
                "grep",
                &TranscriptToolState::Succeeded,
                Some("No matches found"),
                None
            ),
            "no matches"
        );
        assert_eq!(
            summarize_result(
                "ls",
                &TranscriptToolState::Succeeded,
                Some("(empty directory)"),
                None
            ),
            "empty"
        );
    }

    #[test]
    fn preview_text_tail_snaps_to_word_boundary() {
        let p = preview_text("alpha beta gamma delta epsilon", 16, true, false);
        assert!(p.starts_with('…'), "{p}");
        assert!(p.contains("epsilon"), "{p}");
        assert!(UnicodeWidthStr::width(p.as_str()) <= 16, "{p}");
    }
}
