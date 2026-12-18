//! Picker row builders and detail-view line formatters for [`super::PillPopoverOverlay`].

use pi_plugin::ActivityStatus;
use pi_plugin::ratatui::chrome::truncate_width;
use pi_plugin::ratatui::style::Modifier;
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{ThemeToken, TuiHost};
use unicode_width::UnicodeWidthStr;

use pi_tui_support::format::format_elapsed_secs as format_elapsed;

use crate::config::StarlineSegment;
use crate::context_breakdown::{
    ContextBucketId, ContextPartId, ContextSpaceId, GRID_COLUMNS, GRID_ROWS,
    StarlineContextBreakdown, format_breakdown_note, format_share_percent,
};
use crate::probes::GitProbeSnapshot;
use crate::runtime_state::StarlineSessionSnapshot;
use crate::tui::footer::format_compact_tokens;

use super::super::state::{ActivityRow, StarlineUiState};
use super::one_line_preview;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PopoverAction {
    NoOp,
    RunCommand(String),
    RunCommands(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PickerRow {
    pub(super) text: String,
    pub(super) secondary: Option<String>,
    pub(super) action: Option<PopoverAction>,
    pub(super) current: bool,
    pub(super) is_command_hint: bool,
}

pub(super) fn build_picker_rows(
    ui_state: &StarlineUiState,
    segment: StarlineSegment,
) -> Vec<PickerRow> {
    let runtime = ui_state.runtime();
    match segment {
        StarlineSegment::Model => {
            let picker = runtime.model_choices();
            let mut rows = Vec::new();
            if picker.choices.is_empty() {
                rows.push(PickerRow {
                    text: "No models available.".to_string(),
                    secondary: None,
                    action: None,
                    current: false,
                    is_command_hint: false,
                });
            } else {
                for choice in picker.choices {
                    let mut secondary = format!("· {}", choice.provider);
                    if let Some(level) = choice.thinking_level {
                        secondary.push_str(&format!(" ({})", level.as_str()));
                    }
                    let action = if choice.current {
                        PopoverAction::NoOp
                    } else if let Some(level) = choice.thinking_level {
                        PopoverAction::RunCommands(vec![
                            format!("/model {}/{}", choice.provider, choice.id),
                            format!("/thinking {}", level.as_str()),
                        ])
                    } else {
                        PopoverAction::RunCommand(format!(
                            "/model {}/{}",
                            choice.provider, choice.id
                        ))
                    };
                    rows.push(PickerRow {
                        text: choice.id,
                        secondary: Some(secondary),
                        action: Some(action),
                        current: choice.current,
                        is_command_hint: false,
                    });
                }
            }
            let more_label = if picker.more > 0 {
                format!("+{} more — open /model", picker.more)
            } else {
                "Open full /model selector".to_string()
            };
            rows.push(PickerRow {
                text: more_label,
                secondary: None,
                action: Some(PopoverAction::RunCommand("/model".to_string())),
                current: false,
                is_command_hint: true,
            });
            rows
        }
        StarlineSegment::Thinking => {
            let picker = runtime.thinking_choices();
            if !picker.reasoning_supported || picker.levels.is_empty() {
                return vec![PickerRow {
                    text: "This model does not support thinking levels.".to_string(),
                    secondary: None,
                    action: None,
                    current: false,
                    is_command_hint: false,
                }];
            }
            picker
                .levels
                .into_iter()
                .map(|level| {
                    let is_cur = picker.current == Some(level);
                    let action = if is_cur {
                        PopoverAction::NoOp
                    } else {
                        PopoverAction::RunCommand(format!("/thinking {}", level.as_str()))
                    };
                    PickerRow {
                        text: level.as_str().to_string(),
                        secondary: None,
                        action: Some(action),
                        current: is_cur,
                        is_command_hint: false,
                    }
                })
                .collect()
        }
        _ => Vec::new(),
    }
}

pub(super) fn initial_picker_selection(rows: &[PickerRow]) -> Option<usize> {
    rows.iter()
        .position(|r| r.current && r.action.is_some())
        .or_else(|| rows.iter().position(|r| r.action.is_some()))
}

pub(super) fn build_picker_lines(
    rows: &[PickerRow],
    selected: Option<usize>,
    use_nerd: bool,
    host: &dyn TuiHost,
) -> Vec<(Line<'static>, bool)> {
    let theme = host.theme();
    let text_style = theme.fg(ThemeToken::Text);
    let muted = theme.fg(ThemeToken::Muted);
    let dim = theme.fg(ThemeToken::Dim);
    let accent = theme.fg(ThemeToken::Accent).add_modifier(Modifier::BOLD);
    let success = theme.fg(ThemeToken::Success);

    rows.iter()
        .enumerate()
        .map(|(row_idx, row)| {
            let is_selected = row.action.is_some() && selected == Some(row_idx);
            if row.action.is_none() {
                return (
                    Line::from(Span::styled(format!(" {}", row.text), muted)),
                    false,
                );
            }
            if row.is_command_hint {
                let prefix = if use_nerd { " ▸ " } else { " > " };
                let line = Line::from(vec![
                    Span::styled(prefix, accent),
                    Span::styled(row.text.clone(), if is_selected { accent } else { muted }),
                ]);
                return (line, is_selected);
            }
            let bullet = if row.current {
                if use_nerd { " ● " } else { " * " }
            } else if use_nerd {
                " ○ "
            } else {
                "   "
            };
            let bullet_style = if is_selected {
                accent
            } else if row.current {
                success
            } else {
                muted
            };
            let label_style = if is_selected {
                accent
            } else if row.current {
                text_style.add_modifier(Modifier::BOLD)
            } else {
                text_style
            };
            let mut spans = vec![
                Span::styled(bullet, bullet_style),
                Span::styled(row.text.clone(), label_style),
            ];
            if let Some(sec) = &row.secondary {
                spans.push(Span::styled(
                    format!(" {sec}"),
                    if is_selected { text_style } else { dim },
                ));
            }
            (Line::from(spans), is_selected)
        })
        .collect()
}

fn context_bucket_theme_token(id: ContextBucketId) -> ThemeToken {
    match id {
        ContextBucketId::Part(ContextPartId::System) => ThemeToken::Dim,
        ContextBucketId::Part(ContextPartId::Tools) => ThemeToken::Muted,
        ContextBucketId::Part(ContextPartId::Mcp) => ThemeToken::MdLink,
        ContextBucketId::Part(ContextPartId::Memory) => ThemeToken::Error,
        ContextBucketId::Part(ContextPartId::Skills) => ThemeToken::Warning,
        ContextBucketId::Part(ContextPartId::Messages) => ThemeToken::Accent,
        ContextBucketId::Space(ContextSpaceId::Buffer) => ThemeToken::Dim,
        ContextBucketId::Space(ContextSpaceId::Free) => ThemeToken::BorderMuted,
    }
}

pub(super) fn build_context_grid_lines(
    breakdown: &StarlineContextBreakdown,
    snap: &StarlineSessionSnapshot,
    host: &dyn TuiHost,
    use_nerd: bool,
    inner_w: usize,
) -> Vec<Line<'static>> {
    let theme = host.theme();
    let text = theme.fg(ThemeToken::Text);
    let muted = theme.fg(ThemeToken::Muted);
    let dim = theme.fg(ThemeToken::Dim);

    let cells = breakdown.build_grid();
    let entries = breakdown.non_zero_entries();

    let grid_visual_w = GRID_COLUMNS * 2;
    let gap = if inner_w >= 58 { "   " } else { "  " };
    let right_budget = inner_w.saturating_sub(1 + grid_visual_w + gap.len());
    let has_window = breakdown.context_window.is_some_and(|w| w > 0);
    // Reserve: icon(1) + sp(1) + sp(1) + tokens(6) + optional(sp(1) + pct(5))
    let fixed_cols = if has_window { 15 } else { 9 };
    let max_label = entries
        .iter()
        .map(|entry| UnicodeWidthStr::width(entry.id.label()))
        .max()
        .unwrap_or(8);
    let label_w = max_label.clamp(8, right_budget.saturating_sub(fixed_cols).max(8));

    let row_count = GRID_ROWS.max(entries.len());
    let mut lines = Vec::with_capacity(row_count + 4);

    for row_idx in 0..row_count {
        let mut spans: Vec<Span<'static>> = Vec::with_capacity(GRID_COLUMNS + 6);
        spans.push(Span::raw(" "));
        if row_idx < GRID_ROWS {
            let start = row_idx * GRID_COLUMNS;
            for cell in &cells[start..start + GRID_COLUMNS] {
                spans.push(Span::styled(
                    format!("{} ", cell.icon(use_nerd)),
                    theme.fg(context_bucket_theme_token(*cell)),
                ));
            }
        } else {
            spans.push(Span::raw(" ".repeat(grid_visual_w)));
        }
        if let Some(entry) = entries.get(row_idx) {
            spans.push(Span::raw(gap));
            let icon = entry.id.icon(use_nerd);
            let label = pad_display_right(&truncate_width(entry.id.label(), label_w), label_w);
            let tokens = format!("{:>6}", format_compact_tokens(entry.tokens));
            let pct = format_share_percent(entry.tokens, breakdown.context_window);
            spans.push(Span::styled(
                format!("{icon} "),
                theme.fg(context_bucket_theme_token(entry.id)),
            ));
            spans.push(Span::styled(label, muted));
            spans.push(Span::styled(format!(" {tokens}"), text));
            if !pct.is_empty() {
                spans.push(Span::styled(format!(" {pct:>5}"), dim));
            }
        }
        lines.push(Line::from(spans));
    }

    // Blank separator + summary notes matching pi-starline's context-breakdown.ts
    lines.push(Line::default());
    let note = format_breakdown_note(breakdown, format_compact_tokens);
    lines.push(Line::from(Span::styled(format!(" {note}"), text)));

    if snap.usage.total_tokens > 0
        || snap.usage.cost.total > 0.0
        || snap.latest_cache_hit_rate.is_some()
    {
        let cache_part = snap
            .latest_cache_hit_rate
            .map(|r| format!(" · cache {r:.0}%"))
            .unwrap_or_default();
        lines.push(Line::from(Span::styled(
            format!(
                " Session: ↑{} ↓{} · ${:.3}{cache_part}",
                format_compact_tokens(snap.usage.input),
                format_compact_tokens(snap.usage.output),
                snap.usage.cost.total
            ),
            dim,
        )));
    }
    if breakdown.undeclared_mcp_tools > 0 {
        let n = breakdown.undeclared_mcp_tools;
        lines.push(Line::from(Span::styled(
            format!(
                " {n} MCP tool{} deferred (not loaded in schema)",
                if n == 1 { "" } else { "s" }
            ),
            dim,
        )));
    }

    lines
}

pub(super) fn build_git_lines(
    git: Option<&GitProbeSnapshot>,
    host: &dyn TuiHost,
) -> Vec<Line<'static>> {
    let theme = host.theme();
    let text = theme.fg(ThemeToken::Text);
    let muted = theme.fg(ThemeToken::Muted);
    let dim = theme.fg(ThemeToken::Dim);
    let accent = theme.fg(ThemeToken::Accent).add_modifier(Modifier::BOLD);
    let success = theme.fg(ThemeToken::Success);
    let warning = theme.fg(ThemeToken::Warning);
    let error = theme.fg(ThemeToken::Error);

    let Some(git) = git else {
        return vec![Line::from(Span::styled(
            "Background git status probe idle or unavailable.",
            dim,
        ))];
    };

    let mut lines = Vec::with_capacity(git.changed_files.len() + 2);
    let branch = git.branch.as_deref().unwrap_or("HEAD");
    let mut header = vec![Span::styled(format!("Branch: {branch}"), accent)];
    if git.ahead > 0 {
        header.push(Span::styled(format!(" ↑{}", git.ahead), success));
    }
    if git.behind > 0 {
        header.push(Span::styled(format!(" ↓{}", git.behind), warning));
    }
    if git.stashes > 0 {
        header.push(Span::styled(format!(" stash:{}", git.stashes), muted));
    }
    lines.push(Line::from(header));

    if git.is_clean() {
        lines.push(Line::from(Span::styled("Working tree clean", success)));
    } else {
        lines.push(Line::from(Span::styled(
            format!(
                "staged {} · modified {} · untracked {}{}",
                git.staged,
                git.modified,
                git.untracked,
                if git.conflicted > 0 {
                    format!(" · conflicts {}", git.conflicted)
                } else {
                    String::new()
                }
            ),
            muted,
        )));
        for change in &git.changed_files {
            let badge_style = if change.status == "??" {
                muted
            } else if change.status.contains('U') {
                error
            } else if !change.status.starts_with('.') {
                success
            } else {
                warning
            };
            lines.push(Line::from(vec![
                Span::styled(format!(" {} ", change.status), badge_style),
                Span::styled(change.path.clone(), text),
            ]));
        }
    }

    lines
}

pub(super) fn build_queue_lines(
    queued_steering: &[String],
    queued_follow_up: &[String],
    host: &dyn TuiHost,
) -> Vec<Line<'static>> {
    let theme = host.theme();
    let text = theme.fg(ThemeToken::Text);
    let muted = theme.fg(ThemeToken::Muted);
    let accent = theme.fg(ThemeToken::Accent).add_modifier(Modifier::BOLD);
    let warning = theme.fg(ThemeToken::Warning);

    if queued_steering.is_empty() && queued_follow_up.is_empty() {
        return vec![Line::from(Span::styled(
            "No steering or follow-up messages queued",
            muted,
        ))];
    }

    let mut lines = Vec::new();
    if !queued_steering.is_empty() {
        lines.push(Line::from(Span::styled(
            format!("Steering ({}):", queued_steering.len()),
            accent,
        )));
        for (idx, msg) in queued_steering.iter().enumerate() {
            lines.push(Line::from(Span::styled(
                format!("  {}. {}", idx + 1, one_line_preview(msg, 46)),
                text,
            )));
        }
    }
    if !queued_follow_up.is_empty() {
        lines.push(Line::from(Span::styled(
            format!("Follow-up ({}):", queued_follow_up.len()),
            warning,
        )));
        for (idx, msg) in queued_follow_up.iter().enumerate() {
            lines.push(Line::from(Span::styled(
                format!("  {}. {}", idx + 1, one_line_preview(msg, 46)),
                text,
            )));
        }
    }
    lines
}

pub(super) fn build_activity_list_lines(
    rows: &[ActivityRow],
    selected: Option<usize>,
    host: &dyn TuiHost,
) -> Vec<(Line<'static>, bool)> {
    let theme = host.theme();
    let text = theme.fg(ThemeToken::Text);
    let muted = theme.fg(ThemeToken::Muted);
    let dim = theme.fg(ThemeToken::Dim);
    let accent = theme.fg(ThemeToken::Accent).add_modifier(Modifier::BOLD);
    let success = theme.fg(ThemeToken::Success);
    let warning = theme.fg(ThemeToken::Warning);
    let error = theme.fg(ThemeToken::Error);

    if rows.is_empty() {
        return vec![(
            Line::from(Span::styled("No active or recent activities", muted)),
            false,
        )];
    }

    let clamped_selected = selected.map(|i| i.min(rows.len().saturating_sub(1)));
    rows.iter()
        .enumerate()
        .map(|(idx, row)| {
            let is_selected = clamped_selected == Some(idx);
            let (icon, style) = match row.status {
                ActivityStatus::Running
                | ActivityStatus::Starting
                | ActivityStatus::Suspending
                | ActivityStatus::Interrupting => ("●", accent),
                ActivityStatus::Suspended => ("‖", warning),
                ActivityStatus::Queued => ("○", muted),
                ActivityStatus::Completed => ("✓", success),
                ActivityStatus::Failed | ActivityStatus::TimedOut => ("✗", error),
                ActivityStatus::Interrupted => ("!", warning),
            };
            let elapsed = row
                .elapsed_secs
                .map(|s| format!(" {}", format_elapsed(s)))
                .unwrap_or_default();
            let marker = if is_selected { "▸ " } else { "  " };
            (
                Line::from(vec![
                    Span::styled(marker, if is_selected { accent } else { dim }),
                    Span::styled(format!("{icon} "), style),
                    Span::styled(row.label.clone(), text),
                    Span::styled(format!(" [{}]{elapsed}", row.kind), dim),
                ]),
                is_selected,
            )
        })
        .collect()
}

pub(super) fn build_activity_preview_lines(
    row: &ActivityRow,
    host: &dyn TuiHost,
    inner_w: usize,
) -> Vec<Line<'static>> {
    let theme = host.theme();
    let muted = theme.fg(ThemeToken::Muted);
    let dim = theme.fg(ThemeToken::Dim);
    let warning = theme.fg(ThemeToken::Warning);

    let mut details = Vec::new();
    let preview_w = inner_w.saturating_sub(4).max(16);
    if let Some(reason) = row.suspend_reason.as_deref() {
        details.push(Line::from(Span::styled(
            format!("  paused: {}", one_line_preview(reason, preview_w)),
            warning,
        )));
    }
    if let Some(path) = row.output_path.as_deref() {
        details.push(Line::from(Span::styled(
            format!("  log: {}", truncate_width(path, preview_w)),
            dim,
        )));
    }
    if let Some(tail) = row.preview_tail.as_deref() {
        let tail_lines: Vec<&str> = tail
            .lines()
            .map(str::trim_end)
            .filter(|line| !line.is_empty())
            .collect();
        let start = tail_lines.len().saturating_sub(2);
        for line in &tail_lines[start..] {
            details.push(Line::from(Span::styled(
                format!("  {}", truncate_width(line, preview_w)),
                muted,
            )));
        }
    }
    if details.is_empty() {
        return Vec::new();
    }
    let rule_w = inner_w.saturating_sub(2).max(1);
    let mut lines = Vec::with_capacity(details.len() + 1);
    lines.push(Line::from(Span::styled(
        format!(" {}", "─".repeat(rule_w)),
        dim,
    )));
    lines.extend(details);
    lines
}

pub(super) fn build_tps_lines(
    snap: &StarlineSessionSnapshot,
    host: &dyn TuiHost,
) -> Vec<Line<'static>> {
    let theme = host.theme();
    let text = theme.fg(ThemeToken::Text);
    let muted = theme.fg(ThemeToken::Muted);
    let dim = theme.fg(ThemeToken::Dim);
    let accent = theme.fg(ThemeToken::Accent).add_modifier(Modifier::BOLD);
    let success = theme.fg(ThemeToken::Success);

    let last = snap.last_tps;
    let avg = snap.average_tps();
    let last_dur = snap.last_turn_duration_ms;
    let samples = &snap.tps_samples;

    if samples.is_empty() && last.is_none() {
        return vec![Line::from(Span::styled(
            "No completed assistant turns measured yet",
            muted,
        ))];
    }

    let mut lines = Vec::with_capacity(samples.len().min(8) + 1);
    let mut summary = Vec::new();
    if let Some(v) = last {
        summary.push(format!("last {v:.1} tok/s"));
    }
    if let Some(v) = avg {
        summary.push(format!("avg {v:.1} tok/s"));
    }
    if let Some(ms) = last_dur {
        summary.push(format!("{:.1}s", ms as f64 / 1000.0));
    }
    lines.push(Line::from(Span::styled(summary.join(" · "), accent)));

    if !samples.is_empty() {
        let max_tps = samples.iter().map(|s| s.tps).fold(1.0_f64, f64::max);
        for (idx, sample) in samples.iter().rev().take(8).enumerate() {
            let bar_len = ((sample.tps / max_tps) * 14.0).round() as usize;
            let bar = "▇".repeat(bar_len.clamp(1, 14));
            let ctx = sample
                .context_pct
                .map(|p| format!(" @{p:.0}%"))
                .unwrap_or_default();
            lines.push(Line::from(vec![
                Span::styled(format!(" #{:<2} ", samples.len() - idx), dim),
                Span::styled(format!("{bar:<14}"), success),
                Span::styled(
                    format!(
                        " {:>5.1} t/s ({} tok){ctx}",
                        sample.tps, sample.output_tokens
                    ),
                    text,
                ),
            ]));
        }
    }
    lines
}

fn pad_display_right(text: &str, width: usize) -> String {
    let vis = UnicodeWidthStr::width(text);
    if vis >= width {
        text.to_string()
    } else {
        format!("{text}{}", " ".repeat(width - vis))
    }
}
