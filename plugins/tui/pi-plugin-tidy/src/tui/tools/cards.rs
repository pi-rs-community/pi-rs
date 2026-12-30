//! [`TidyToolWidgetRenderer`] and specialized tool bodies (`bash`, `edit`, `write`, `read`).

//! Direct Ratatui tool, custom-message, user-message, shell, summary, skill, and error renderers
//! for [`crate::TidyPlugin`] (`features = ["ratatui"]`).
//!
//! Replaces the old TUI-chrome-only `Presentation` IR variants (`Framed`, `Ruled`, `Latex`,
//! `Rule`, `Collapsible`) with direct `ratatui_core::text::{Line, Span}` rendering and typed
//! [`TuiSpot`] hit-targets.

use std::sync::Arc;
use std::time::Instant;

use pi_plugin::PresentationIconSet;
use pi_tui_sdk::style::{Modifier, Style};
use pi_tui_sdk::text::{Line, Span};
use pi_tui_sdk::{
    AttachmentTransform, DiffRenderRequest, MarkdownOpts, NextToolWidget, RenderedView,
    SharedToolArgs, ThemeToken, ToolWidgetRenderer, TranscriptEntry, TranscriptEntryKind,
    TranscriptToolState, TuiHost, TuiHoverBand, TuiLayoutEnv, TuiSpot, TuiTheme,
};
use serde_json::Value;

use crate::colors::{tool_border_color, tool_identity_color};
use crate::config::TidyConfig;
use crate::diff_context::trim_diff_context;
use crate::icons::{
    file_icon, is_latex_path, is_markdown_path, is_path_arg_tool, shorten_display_path,
    shorten_path, tool_kind_icon,
};
use crate::nested_calls::{NestedCall, NestedRun, NestedStatus, nested_run_of};
use crate::shell_highlight::{
    COLLAPSED_COMMAND_CHARS, collapse_bash_command, highlight_shell_lines, highlight_shell_spans,
};

use super::super::chrome::{
    ACTION_NESTED_FOLD_ROW, TidyFrameOptions, clip_spans_to_width, make_spot,
    render_tidy_frame_lines, tidy_frame_chrome_width, tidy_inner_pad_x,
    trim_blank_line_edges_with_offset, wrap_plain_lines,
};
use super::super::state::TidyUiState;

/// Direct Ratatui [`ToolWidgetRenderer`] wrapping built-in, MCP, nested-call, and third-party
/// tools in transparent horizontal-rule (`rail`) or rounded (`frame`) tidy surfaces.
pub(crate) struct TidyToolWidgetRenderer {
    ui_state: Arc<TidyUiState>,
}

impl TidyToolWidgetRenderer {
    pub(crate) fn new(ui_state: Arc<TidyUiState>) -> Self {
        Self { ui_state }
    }
}

impl ToolWidgetRenderer for TidyToolWidgetRenderer {
    fn revision(&self) -> u64 {
        self.ui_state.tool_widget_revision()
    }

    fn matches(&self, _tool_name: &str) -> bool {
        true
    }

    fn render_tool(
        &self,
        entry: &TranscriptEntry,
        width: usize,
        expanded: bool,
        unframed: bool,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        next: NextToolWidget<'_>,
    ) -> Option<RenderedView> {
        let cfg = self.ui_state.config();
        if !cfg.enabled {
            return next(entry, width, expanded, unframed, env, host);
        }
        let TranscriptEntryKind::Tool {
            name,
            detail,
            input,
            output,
            render_result,
            state,
            started_elapsed_ms,
            preview_diff,
            has_extension_override,
            ..
        } = &entry.kind
        else {
            return next(entry, width, expanded, unframed, env, host);
        };

        let theme = host.theme();
        let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
        let icons = cfg.icons && !ascii;
        let pad = 0usize;
        let inner_pad_x = tidy_inner_pad_x(env);
        let available = width.max(6);
        let chrome_w = tidy_frame_chrome_width(inner_pad_x);
        let content_w = if unframed {
            width.max(1)
        } else {
            available.saturating_sub(chrome_w).max(1)
        };

        let empty_args = Value::Object(serde_json::Map::new());
        let parsed_args = input.as_ref().map_or(&empty_args, SharedToolArgs::value);
        let is_partial = matches!(
            state,
            TranscriptToolState::Pending | TranscriptToolState::Running
        );
        let is_error = matches!(state, TranscriptToolState::Failed(_))
            || render_result
                .as_deref()
                .and_then(|r| r.get("isError"))
                .and_then(Value::as_bool)
                == Some(true);
        let error_message = match state {
            TranscriptToolState::Failed(msg) => Some(msg.as_str()),
            _ => None,
        };
        let duration_ms = render_result
            .as_deref()
            .and_then(|r| r.get("durationMs"))
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .or_else(|| entry.meta.duration_ms.map(|ms| ms as f64))
            .or_else(|| {
                entry
                    .meta
                    .tool_started_at_ms
                    .zip(entry.meta.timestamp_ms)
                    .and_then(|(s, e)| (e >= s).then_some((e - s) as f64))
            })
            .or_else(|| started_elapsed_ms.map(|ms| ms as f64));
        let result_text = extract_result_text(output.as_deref(), render_result.as_deref());

        // 1. Nested program tools (`codemode`, `fabric_exec`, etc.)
        if !*has_extension_override
            && let Some(run) = nested_run_of(render_result.as_deref())
            && (!run.calls.is_empty() || run.omitted > 0)
        {
            return Some(self.render_nested_tool_view(
                entry.index,
                name,
                parsed_args,
                &run,
                &result_text,
                is_partial,
                is_error,
                duration_ms,
                &cfg,
                expanded,
                unframed,
                pad,
                available,
                content_w,
                icons,
                ascii,
                env,
                host,
            ));
        }

        // 2. Wrap tool-owned presenters (`next`) inside tidy chrome; apply tidy body
        // enhancements only by payload capability (diff, shell command, markdown/latex file)
        // when no extension override owns the tool presentation.
        let enhanced_body = if *has_extension_override {
            None
        } else {
            render_tidy_payload_enhancement(
                name,
                parsed_args,
                detail.as_deref(),
                render_result.as_deref(),
                preview_diff.as_deref(),
                &result_text,
                is_error,
                error_message,
                expanded,
                &cfg,
                content_w,
                ascii,
                env,
                host,
            )
        };
        let mut body_view = enhanced_body
            .or_else(|| next(entry, content_w, expanded, true, env, host))
            .unwrap_or_else(|| {
                fallback_tool_body(
                    name,
                    parsed_args,
                    detail.as_deref(),
                    &result_text,
                    is_error,
                    error_message,
                    expanded,
                    content_w,
                    theme,
                )
            });

        let original_len = body_view.lines.len();
        let (trimmed_lines, leading_blank) = trim_blank_line_edges_with_offset(body_view.lines);
        let body_len = trimmed_lines.len();
        body_view.lines = trimmed_lines;
        if leading_blank > 0 {
            for spot in &mut body_view.spots {
                spot.line = spot.line.saturating_sub(leading_blank);
            }
        }
        if body_view.lines.is_empty() {
            body_view.lines.push(Line::default());
        }

        if leading_blank > 0 || body_len < original_len {
            body_view.host_attachments = host.transform_attachments(
                body_view.host_attachments,
                AttachmentTransform {
                    skip_rows: leading_blank,
                    max_rows: Some(body_len),
                    ..AttachmentTransform::default()
                },
            );
        }

        if unframed {
            return Some(body_view);
        }

        let mut scroll_meta = None;
        if expanded
            && let Some(max_rows) = env.expanded_tool_max_lines
            && body_view.lines.len() > max_rows
        {
            let clipped =
                host.clip_scrollable_view(entry.index as u64, body_view, content_w, max_rows);
            body_view = clipped.view;
            scroll_meta = clipped.meta;
        }

        let border_color = tool_border_color(&cfg, name, is_partial, is_error);
        let border_style = theme
            .resolve_style_color(&border_color)
            .map(|c| Style::default().fg(c))
            .unwrap_or_else(|| theme.fg(ThemeToken::Border));
        let cwd = env.cwd();
        let (title_spans, copy_text) = build_tool_title_spans(
            name,
            parsed_args,
            is_partial,
            duration_ms,
            &cfg,
            border_style,
            icons,
            ascii,
            cwd.as_deref().unwrap_or(""),
            theme,
        );
        let chip_id = format!("tool:{}", entry.index);
        let copied_id = self
            .ui_state
            .active_copied_chip(Instant::now())
            .map(|(id, _)| id);
        let chip_copied = copied_id.as_deref() == Some(chip_id.as_str());

        let mut opts = TidyFrameOptions::new(cfg.style, available, pad, border_style);
        opts.inner_pad_x = inner_pad_x;
        opts.title_spans = title_spans;
        if let Some(meta) = scroll_meta {
            opts.bottom_label = Some(vec![Span::styled(
                meta.range_label(ascii),
                theme.fg(ThemeToken::Dim),
            )]);
        }
        opts.copy_chip = copy_text.map(|payload| (chip_id, payload));
        opts.icons = icons;
        opts.ascii = ascii;
        opts.chip_copied = chip_copied;

        let kept_body_len = body_view.lines.len();
        let (lines, mut spots) = render_tidy_frame_lines(body_view.lines, &opts, theme);
        let row_shift = opts.body_row_offset();
        let col_shift = opts.body_col_offset();
        for mut spot in body_view.spots {
            spot.line += row_shift;
            spot.col_start += col_shift;
            spot.col_end += col_shift;
            spots.push(spot);
        }
        let scroll_regions = body_view
            .scroll_regions
            .into_iter()
            .map(|region| region.shifted(row_shift, col_shift))
            .collect();
        let host_attachments = host.transform_attachments(
            body_view.host_attachments,
            opts.attachment_transform(0, Some(kept_body_len)),
        );
        Some(RenderedView {
            lines,
            spots,
            scroll_regions,
            background_spans: Vec::new(),
            host_attachments,
        })
    }
}

impl TidyToolWidgetRenderer {
    #[allow(clippy::too_many_arguments)]
    fn render_nested_tool_view(
        &self,
        transcript_index: usize,
        tool_name: &str,
        args: &Value,
        run: &NestedRun,
        result_text: &str,
        is_partial: bool,
        is_error: bool,
        duration_ms: Option<f64>,
        cfg: &TidyConfig,
        expanded: bool,
        unframed: bool,
        pad: usize,
        available: usize,
        content_w: usize,
        icons: bool,
        ascii: bool,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
    ) -> RenderedView {
        let theme = host.theme();
        let border_color = tool_border_color(cfg, tool_name, is_partial, is_error);
        let border_style = theme
            .resolve_style_color(&border_color)
            .map(|c| Style::default().fg(c))
            .unwrap_or_else(|| theme.fg(ThemeToken::Border));
        let rule_ch = if ascii { "-" } else { "─" };
        let rule_style = theme.fg(ThemeToken::BorderMuted);

        let mut body_lines: Vec<Line<'static>> = Vec::new();
        let mut body_spots: Vec<TuiSpot> = Vec::new();

        // 1. Collapsible `script` section
        let script_source = args
            .get("code")
            .or_else(|| args.get("script"))
            .and_then(Value::as_str)
            .map(|s| s.trim_end())
            .filter(|s| !s.is_empty());
        if let Some(code) = script_source {
            let line_count = code.lines().count().max(1);
            let open = self.ui_state.section_is_open(transcript_index, "script");
            let payload = format!("{transcript_index}\nscript");
            let arrow = fold_arrow(open, ascii);
            let row_idx = body_lines.len();
            let line = Line::from(vec![
                Span::styled(format!("{arrow} "), theme.fg(ThemeToken::Accent)),
                Span::styled("script", theme.fg(ThemeToken::Muted)),
                Span::styled(
                    format!(
                        " {} {}",
                        if ascii { "|" } else { "·" },
                        plural(line_count, "line")
                    ),
                    theme.fg(ThemeToken::Dim),
                ),
            ]);
            body_lines.push(line);
            body_spots.push(make_spot(
                row_idx,
                0,
                content_w.max(1),
                ACTION_NESTED_FOLD_ROW,
                payload,
                TuiHoverBand::FullLine,
            ));
            if open {
                for mut code_line in host.highlight_code("javascript", code) {
                    code_line.spans.insert(0, Span::raw("  "));
                    body_lines.push(code_line);
                }
            }
            body_lines.push(Line::from(Span::styled(
                rule_ch.repeat(content_w),
                rule_style,
            )));
        }

        // 2. Aligned nested call rows + errors + diffs + truncated output
        let name_width = run
            .calls
            .iter()
            .map(|c| c.name.len())
            .max()
            .unwrap_or(0)
            .min(14);
        let output_keep = cfg.bash_result_lines.max(1);
        for call in &run.calls {
            let (glyph, glyph_token) = match call.status {
                NestedStatus::Running => (if ascii { "..." } else { "…" }, ThemeToken::Warning),
                NestedStatus::Error => (if ascii { "x" } else { "✗" }, ThemeToken::Error),
                NestedStatus::Cancelled => (if ascii { "-" } else { "⊘" }, ThemeToken::Muted),
                NestedStatus::Ok => (if ascii { "+" } else { "✓" }, ThemeToken::Success),
            };
            let tool_color = tool_identity_color(cfg, &call.name);
            let tool_style = theme
                .resolve_style_color(&tool_color)
                .map(|c| Style::default().fg(c))
                .unwrap_or_else(|| theme.fg(ThemeToken::Accent));
            let name_pad = " ".repeat(name_width.saturating_sub(call.name.len()));
            let mut row = vec![Span::styled(format!("{glyph} "), theme.fg(glyph_token))];
            if icons {
                row.push(Span::styled(
                    format!("{} {}{name_pad}", tool_kind_icon(&call.name), call.name),
                    tool_style,
                ));
            } else {
                row.push(Span::styled(format!("{}{name_pad}", call.name), tool_style));
            }
            let args_str = summarize_nested_args(call);
            if !args_str.is_empty() {
                row.push(Span::raw(" "));
                row.push(Span::styled(args_str, theme.fg(ThemeToken::Muted)));
            }
            if let Some(dur) = format_nested_duration(call.duration_ms) {
                row.push(Span::raw("  "));
                row.push(Span::styled(dur, theme.fg(ThemeToken::Dim)));
            }
            if let Some(cost) = call.cost {
                row.push(Span::styled(
                    format!("  ${cost:.4}"),
                    theme.fg(ThemeToken::Dim),
                ));
            }
            body_lines.push(Line::from(clip_spans_to_width(row, content_w, ascii)));

            if call.status.failed()
                && let Some(err) = &call.error
            {
                for line in err.lines() {
                    body_lines.push(Line::from(vec![
                        Span::raw("    "),
                        Span::styled(line.to_string(), theme.fg(ThemeToken::Error)),
                    ]));
                }
            }
            if let Some(diff) = &call.diff {
                let trimmed = trim_diff_context(diff, cfg.diff_context);
                let file_path = call
                    .args
                    .as_ref()
                    .and_then(Value::as_object)
                    .and_then(|o| o.get("path").or_else(|| o.get("file_path")))
                    .and_then(Value::as_str);
                if let Some(diff_lines) = host.render_diff(DiffRenderRequest {
                    diff: &trimmed,
                    file_path,
                    width: content_w,
                    split: cfg.split_diff,
                    split_min_width: cfg.split_diff_min_width,
                    max_lines: Some(cfg.diff_lines.max(1)),
                    context_lines: Some(cfg.diff_context),
                    show_expand_hint: false,
                }) {
                    body_lines.extend(diff_lines);
                }
            }
            if call.status != NestedStatus::Error
                && !matches!(call.name.as_str(), "edit" | "hashline_edit" | "write")
                && let Some(out) = &call.output
            {
                let lines: Vec<&str> = out.trim_end().split('\n').collect();
                for line in lines.iter().take(output_keep) {
                    body_lines.push(Line::from(vec![
                        Span::raw("  "),
                        Span::styled((*line).to_string(), theme.fg(ThemeToken::ToolOutput)),
                    ]));
                }
                if lines.len() > output_keep {
                    body_lines.push(Line::from(vec![
                        Span::raw("  "),
                        Span::styled(
                            format!(
                                "{} {}",
                                if ascii { "..." } else { "…" },
                                plural(lines.len() - output_keep, "more line")
                            ),
                            theme.fg(ThemeToken::Dim),
                        ),
                    ]));
                }
            }
        }

        if run.omitted > 0 {
            body_lines.push(Line::from(Span::styled(
                format!(
                    "  {} {} omitted",
                    if ascii { "..." } else { "…" },
                    plural(run.omitted, "call")
                ),
                theme.fg(ThemeToken::Dim),
            )));
        }

        // 3. Collapsible `output` section
        let trimmed_result = result_text.trim();
        if !trimmed_result.is_empty() {
            let out_lines = trimmed_result.lines().count().max(1);
            body_lines.push(Line::from(Span::styled(
                rule_ch.repeat(content_w),
                rule_style,
            )));
            let open = self.ui_state.section_is_open(transcript_index, "output");
            let payload = format!("{transcript_index}\noutput");
            let arrow = fold_arrow(open, ascii);
            let row_idx = body_lines.len();
            let line = Line::from(vec![
                Span::styled(format!("{arrow} "), theme.fg(ThemeToken::Accent)),
                Span::styled("output", theme.fg(ThemeToken::Muted)),
                Span::styled(
                    format!(
                        " {} {}",
                        if ascii { "|" } else { "·" },
                        plural(out_lines, "line")
                    ),
                    theme.fg(ThemeToken::Dim),
                ),
            ]);
            body_lines.push(line);
            body_spots.push(make_spot(
                row_idx,
                0,
                content_w.max(1),
                ACTION_NESTED_FOLD_ROW,
                payload,
                TuiHoverBand::FullLine,
            ));
            if open {
                for mut wrapped in wrap_plain_lines(
                    trimmed_result,
                    theme.fg(ThemeToken::ToolOutput),
                    content_w.saturating_sub(2).max(1),
                ) {
                    wrapped.spans.insert(0, Span::raw("  "));
                    body_lines.push(wrapped);
                }
            }
        }

        if unframed {
            return RenderedView {
                lines: body_lines,
                spots: body_spots,
                scroll_regions: Vec::new(),
                background_spans: Vec::new(),
                host_attachments: None,
            };
        }

        let total_calls = run.calls.len() + run.omitted;
        let sep = if ascii { " | " } else { " · " };
        let mut title_spans = Vec::new();
        if icons {
            title_spans.push(Span::styled(
                format!("{} ", tool_kind_icon(tool_name)),
                border_style,
            ));
        }
        title_spans.push(Span::styled(tool_name.to_string(), border_style));
        title_spans.push(Span::styled(
            format!("{sep}{}", plural(total_calls, "call")),
            theme.fg(ThemeToken::Muted),
        ));
        if cfg.show_duration
            && let Some(dur) = format_nested_duration(duration_ms)
        {
            title_spans.push(Span::styled(
                format!("{sep}{dur}"),
                theme.fg(ThemeToken::Dim),
            ));
        }

        let mut body_view = RenderedView {
            lines: body_lines,
            spots: body_spots,
            scroll_regions: Vec::new(),
            background_spans: Vec::new(),
            host_attachments: None,
        };
        let mut scroll_meta = None;
        let has_expanded_content = expanded
            || self.ui_state.section_is_open(transcript_index, "script")
            || self.ui_state.section_is_open(transcript_index, "output");
        if has_expanded_content
            && let Some(max_rows) = env.expanded_tool_max_lines
            && body_view.lines.len() > max_rows
        {
            let clipped =
                host.clip_scrollable_view(transcript_index as u64, body_view, content_w, max_rows);
            body_view = clipped.view;
            scroll_meta = clipped.meta;
        }

        let mut opts = TidyFrameOptions::new(cfg.style, available, pad, border_style);
        opts.inner_pad_x = tidy_inner_pad_x(env);
        opts.title_spans = title_spans;
        if let Some(meta) = scroll_meta {
            opts.bottom_label = Some(vec![Span::styled(
                meta.range_label(ascii),
                theme.fg(ThemeToken::Dim),
            )]);
        }
        opts.icons = icons;
        opts.ascii = ascii;
        let (lines, mut spots) = render_tidy_frame_lines(body_view.lines, &opts, theme);
        let row_shift = opts.body_row_offset();
        let col_shift = opts.body_col_offset();
        for mut spot in body_view.spots {
            spot.line += row_shift;
            spot.col_start += col_shift;
            spot.col_end += col_shift;
            spots.push(spot);
        }
        let scroll_regions = body_view
            .scroll_regions
            .into_iter()
            .map(|region| region.shifted(row_shift, col_shift))
            .collect();
        RenderedView {
            lines,
            spots,
            scroll_regions,
            background_spans: Vec::new(),
            host_attachments: None,
        }
    }
}

/// Direct Ratatui [`MessageWidgetRenderer`] wrapping custom messages and delegate/subagent
pub(super) fn fold_arrow(open: bool, ascii: bool) -> &'static str {
    if open {
        if ascii { "v" } else { "▾" }
    } else if ascii {
        ">"
    } else {
        "▸"
    }
}

pub(super) fn plural(n: usize, one: &str) -> String {
    if n == 1 {
        format!("1 {one}")
    } else {
        format!("{n} {one}s")
    }
}

use pi_tui_kit::format::format_compact_duration;

fn format_nested_duration(ms: Option<f64>) -> Option<String> {
    let ms = ms.filter(|v| v.is_finite() && *v >= 0.0)?;
    if ms < 1_000.0 {
        Some(format!("{}ms", ms.round() as u64))
    } else {
        Some(format!("{:.1}s", ms / 1_000.0))
    }
}

fn tool_path_arg(args: &Value) -> Option<&str> {
    args.get("file_path")
        .or_else(|| args.get("filePath"))
        .or_else(|| args.get("path"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
}

#[allow(clippy::too_many_arguments)]
fn build_tool_title_spans(
    tool_name: &str,
    args: &Value,
    is_partial: bool,
    duration_ms: Option<f64>,
    cfg: &TidyConfig,
    border_style: Style,
    icons: bool,
    ascii: bool,
    cwd: &str,
    theme: &dyn TuiTheme,
) -> (Vec<Span<'static>>, Option<String>) {
    let sep = if ascii { " | " } else { " · " };
    let mut spans = Vec::new();
    let mut copy_text = None;

    if is_path_arg_tool(tool_name)
        && let Some(raw_path) = tool_path_arg(args)
    {
        let display_path = shorten_display_path(raw_path, cwd);
        copy_text = Some(raw_path.to_string());
        if icons {
            spans.push(Span::styled(
                format!("{} ", tool_kind_icon(tool_name)),
                border_style,
            ));
            if let Some(entry) = file_icon(raw_path) {
                spans.push(Span::styled(
                    format!("{} ", entry.glyph),
                    Style::default().fg(theme.rgb(entry.rgb.0, entry.rgb.1, entry.rgb.2)),
                ));
            }
        }
        spans.push(Span::styled(tool_name.to_string(), border_style));
        spans.push(Span::raw(" "));
        spans.push(Span::styled(display_path, theme.fg(ThemeToken::Text)));
    } else {
        if icons {
            spans.push(Span::styled(
                format!("{} ", tool_kind_icon(tool_name)),
                border_style,
            ));
        }
        spans.push(Span::styled(tool_name.to_string(), border_style));
    }

    if cfg.show_duration
        && let Some(ms) = duration_ms
        && let Some(formatted) = format_compact_duration(ms)
    {
        let badge = if is_partial {
            format!("running {formatted}")
        } else {
            formatted
        };
        spans.push(Span::styled(
            format!("{sep}{badge}"),
            theme.fg(ThemeToken::Dim),
        ));
    } else if is_partial {
        spans.push(Span::styled(
            format!("{sep}running"),
            theme.fg(ThemeToken::Dim),
        ));
    }

    (spans, copy_text)
}

fn extract_result_text(output: Option<&str>, render_result: Option<&Value>) -> String {
    if let Some(blocks) = render_result
        .and_then(|res| res.get("content"))
        .and_then(Value::as_array)
    {
        let mut texts = Vec::new();
        for block in blocks {
            if block.get("type").and_then(Value::as_str) == Some("text")
                && let Some(text) = block.get("text").and_then(Value::as_str)
            {
                texts.push(text.replace('\r', ""));
            }
        }
        if !texts.is_empty() {
            return texts.join("\n");
        }
    }
    output.map(|s| s.replace('\r', "")).unwrap_or_default()
}

#[allow(clippy::too_many_arguments)]
fn render_tidy_payload_enhancement(
    tool_name: &str,
    args: &Value,
    detail: Option<&str>,
    render_result: Option<&Value>,
    preview_diff: Option<&str>,
    result_text: &str,
    is_error: bool,
    error_message: Option<&str>,
    expanded: bool,
    cfg: &TidyConfig,
    width: usize,
    ascii: bool,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> Option<RenderedView> {
    // 1. Any tool yielding a unified/numbered diff (edit, hashline_edit, or custom diff tools).
    if let Some(diff_view) = render_tidy_edit_body(
        tool_name,
        args,
        render_result,
        preview_diff,
        result_text,
        is_error,
        error_message,
        expanded,
        cfg,
        width,
        env,
        host,
    ) {
        return Some(diff_view);
    }

    // 2. Shell command execution payload (`args.command` on bash/powershell).
    if args
        .get("command")
        .and_then(Value::as_str)
        .is_some_and(|cmd| !cmd.trim().is_empty())
        && matches!(tool_name, "bash" | "powershell")
    {
        return Some(render_tidy_bash_body(
            tool_name,
            args,
            result_text,
            is_error,
            error_message,
            expanded,
            cfg,
            width,
            ascii,
            env,
            host.theme(),
        ));
    }

    // 3. File-content write payload (`args.content` + path).
    if args.get("content").and_then(Value::as_str).is_some() && tool_path_arg(args).is_some() {
        return render_tidy_write_body(
            args,
            detail,
            result_text,
            is_error,
            error_message,
            expanded,
            cfg,
            width,
            env,
            host,
        );
    }

    // 4. Expanded Markdown / LaTeX file read rendering.
    if expanded && tool_path_arg(args).or(detail).is_some() {
        return render_tidy_read_body(
            args,
            detail,
            result_text,
            is_error,
            expanded,
            cfg,
            width,
            env,
            host,
        );
    }

    None
}

#[allow(clippy::too_many_arguments)]
fn render_tidy_bash_body(
    tool_name: &str,
    args: &Value,
    result_text: &str,
    is_error: bool,
    error_message: Option<&str>,
    expanded: bool,
    cfg: &TidyConfig,
    width: usize,
    ascii: bool,
    env: &TuiLayoutEnv<'_>,
    theme: &dyn TuiTheme,
) -> RenderedView {
    let mut lines: Vec<Line<'static>> = Vec::new();
    let prompt = if tool_name == "powershell" {
        "PS> "
    } else {
        "$ "
    };
    let prompt_style = theme.fg(ThemeToken::ToolTitle).add_modifier(Modifier::BOLD);
    let timeout_suffix = args
        .get("timeout")
        .and_then(Value::as_u64)
        .map(|t| format!(" (timeout {t}s)"));

    if let Some(command) = args
        .get("command")
        .and_then(Value::as_str)
        .map(|s| s.replace('\r', ""))
        .filter(|s| !s.trim().is_empty())
    {
        if cfg.highlight_bash {
            if expanded {
                let mut cmd_lines = highlight_shell_lines(&command, theme);
                let first = if cmd_lines.is_empty() {
                    Vec::new()
                } else {
                    cmd_lines.remove(0)
                };
                let mut head = vec![Span::styled(prompt.to_string(), prompt_style)];
                head.extend(first);
                if let Some(ref t) = timeout_suffix {
                    head.push(Span::styled(t.clone(), theme.fg(ThemeToken::Muted)));
                }
                lines.push(Line::from(head));
                for extra in cmd_lines {
                    lines.push(Line::from(extra));
                }
            } else {
                let collapsed = collapse_bash_command(&command, COLLAPSED_COMMAND_CHARS);
                let mut head = vec![Span::styled(prompt.to_string(), prompt_style)];
                head.extend(highlight_shell_spans(&collapsed.head, theme));
                if collapsed.hidden_lines > 0 || collapsed.truncated_chars {
                    let mut parts = Vec::new();
                    if collapsed.hidden_lines > 0 {
                        parts.push(format!("+{} more lines", collapsed.hidden_lines));
                    }
                    if collapsed.truncated_chars {
                        parts.push("truncated".to_string());
                    }
                    head.push(Span::styled(
                        format!(" ({}, {})", parts.join(", "), env.expand_hint),
                        theme.fg(ThemeToken::Muted),
                    ));
                }
                if let Some(ref t) = timeout_suffix {
                    head.push(Span::styled(t.clone(), theme.fg(ThemeToken::Muted)));
                }
                lines.push(Line::from(head));
            }
        } else {
            let mut head = vec![
                Span::styled(prompt.to_string(), prompt_style),
                Span::styled(
                    command.lines().next().unwrap_or("").to_string(),
                    theme.fg(ThemeToken::Text),
                ),
            ];
            if let Some(ref t) = timeout_suffix {
                head.push(Span::styled(t.clone(), theme.fg(ThemeToken::Muted)));
            }
            lines.push(Line::from(head));
        }
    }

    let trimmed = result_text.trim();
    if !trimmed.is_empty() {
        let out_style = if is_error {
            theme.fg(ThemeToken::Error)
        } else {
            theme.fg(ThemeToken::ToolOutput)
        };
        let all_lines: Vec<&str> = trimmed.lines().collect();
        if !expanded && !is_error {
            if cfg.bash_result_lines == 0 {
                let ell = if ascii { "..." } else { "…" };
                lines.push(Line::from(Span::styled(
                    format!(
                        "{ell} ({} line{}, {} to expand)",
                        all_lines.len(),
                        if all_lines.len() == 1 { "" } else { "s" },
                        env.expand_hint
                    ),
                    theme.fg(ThemeToken::Dim),
                )));
            } else {
                let keep = cfg.bash_result_lines;
                if all_lines.len() > keep {
                    let skipped = all_lines.len() - keep;
                    lines.push(Line::from(Span::styled(
                        format!(
                            "{} ({skipped} earlier line{}, {} to expand)",
                            if ascii { "..." } else { "…" },
                            if skipped == 1 { "" } else { "s" },
                            env.expand_hint
                        ),
                        theme.fg(ThemeToken::Dim),
                    )));
                    for raw in &all_lines[skipped..] {
                        lines.extend(wrap_plain_lines(raw, out_style, width));
                    }
                } else {
                    for raw in &all_lines {
                        lines.extend(wrap_plain_lines(raw, out_style, width));
                    }
                }
            }
        } else {
            for raw in &all_lines {
                lines.extend(wrap_plain_lines(raw, out_style, width));
            }
        }
    } else if is_error && let Some(err) = error_message.filter(|s| !s.trim().is_empty()) {
        lines.extend(wrap_plain_lines(
            err.trim(),
            theme.fg(ThemeToken::Error),
            width,
        ));
    }

    RenderedView::from_lines(lines)
}

#[allow(clippy::too_many_arguments)]
fn render_tidy_edit_body(
    _tool_name: &str,
    args: &Value,
    render_result: Option<&Value>,
    preview_diff: Option<&str>,
    result_text: &str,
    is_error: bool,
    error_message: Option<&str>,
    expanded: bool,
    cfg: &TidyConfig,
    width: usize,
    _env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> Option<RenderedView> {
    let raw_diff = render_result
        .and_then(|r| r.get("details"))
        .and_then(|d| d.get("diff"))
        .and_then(Value::as_str)
        .or(preview_diff);
    let diff = raw_diff?;
    let trimmed = if cfg.diff_context < 4 {
        trim_diff_context(diff, cfg.diff_context)
    } else {
        diff.to_string()
    };
    let file_path = tool_path_arg(args);
    let mut lines = host.render_diff(DiffRenderRequest {
        diff: &trimmed,
        file_path,
        width,
        split: cfg.split_diff,
        split_min_width: cfg.split_diff_min_width,
        max_lines: (!expanded).then_some(cfg.diff_lines),
        context_lines: Some(cfg.diff_context),
        show_expand_hint: !expanded,
    })?;
    if is_error {
        let msg = error_message
            .filter(|s| !s.trim().is_empty())
            .or_else(|| (!result_text.trim().is_empty()).then_some(result_text.trim()));
        if let Some(m) = msg {
            lines.extend(wrap_plain_lines(
                m,
                host.theme().fg(ThemeToken::Error),
                width,
            ));
        }
    }
    Some(RenderedView::from_lines(lines))
}

#[allow(clippy::too_many_arguments)]
fn render_tidy_write_body(
    args: &Value,
    fallback_detail: Option<&str>,
    result_text: &str,
    is_error: bool,
    error_message: Option<&str>,
    expanded: bool,
    cfg: &TidyConfig,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> Option<RenderedView> {
    let path = tool_path_arg(args).or(fallback_detail).unwrap_or_default();
    let content = args
        .get("content")
        .and_then(Value::as_str)
        .map(|s| s.replace('\r', ""))
        .unwrap_or_default();
    let theme = host.theme();
    let limit = cfg.write_lines;
    let total = content.lines().count();

    if !expanded && limit == 0 {
        let mut lines = Vec::new();
        if total > 0 {
            lines.push(Line::from(Span::styled(
                format!("... ({total} lines hidden, {} to expand)", env.expand_hint),
                theme.fg(ThemeToken::Dim),
            )));
        }
        if is_error
            && let Some(err) = error_message
                .filter(|s| !s.trim().is_empty())
                .or_else(|| (!result_text.trim().is_empty()).then_some(result_text.trim()))
        {
            lines.extend(wrap_plain_lines(err, theme.fg(ThemeToken::Error), width));
        }
        return Some(RenderedView::from_lines(lines));
    }

    if content.trim().is_empty() {
        return None;
    }

    let mut md_attachments = None;
    let mut md_leading_blank = 0usize;
    let mut lines: Vec<Line<'static>> = if cfg.render_markdown && is_markdown_path(path) {
        let md = host.render_markdown(
            &content,
            MarkdownOpts {
                width: Some(width),
                padding_x: 0,
                padding_y: 0,
                code_block_indent: env.code_block_indent,
                default_style: None,
                hyperlinks: env.hyperlinks,
                streaming: false,
                allow_mermaid: true,
                show_images: env.show_images,
                chip_prefix: None,
                run_middleware: true,
            },
        );
        let (trimmed, leading) = trim_blank_line_edges_with_offset(md.lines);
        md_leading_blank = leading;
        md_attachments = md.host_attachments;
        trimmed
    } else if cfg.render_latex && is_latex_path(path) {
        host.render_latex(&content, true, width)
    } else {
        let ext = path
            .rsplit(['/', '\\'])
            .next()
            .and_then(|n| n.rsplit_once('.'))
            .map_or("", |(_, e)| e);
        host.highlight_code(ext, &content)
    };

    let mut kept_md_rows = lines.len();
    if !expanded && lines.len() > limit {
        let hidden = lines.len() - limit;
        lines.truncate(limit);
        kept_md_rows = limit;
        lines.push(Line::from(Span::styled(
            format!(
                "... ({hidden} more lines, {total} total, {} to expand)",
                env.expand_hint
            ),
            theme.fg(ThemeToken::Dim),
        )));
    }
    if is_error
        && let Some(err) = error_message
            .filter(|s| !s.trim().is_empty())
            .or_else(|| (!result_text.trim().is_empty()).then_some(result_text.trim()))
    {
        lines.extend(wrap_plain_lines(err, theme.fg(ThemeToken::Error), width));
    }
    let host_attachments = host.transform_attachments(
        md_attachments,
        AttachmentTransform {
            skip_rows: md_leading_blank,
            max_rows: Some(kept_md_rows),
            ..AttachmentTransform::default()
        },
    );
    Some(RenderedView {
        lines,
        spots: Vec::new(),
        scroll_regions: Vec::new(),
        background_spans: Vec::new(),
        host_attachments,
    })
}

#[allow(clippy::too_many_arguments)]
fn render_tidy_read_body(
    args: &Value,
    fallback_detail: Option<&str>,
    result_text: &str,
    is_error: bool,
    expanded: bool,
    cfg: &TidyConfig,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> Option<RenderedView> {
    if !expanded || is_error {
        return None;
    }
    let path = tool_path_arg(args).or(fallback_detail).unwrap_or_default();
    let is_md = cfg.render_markdown && is_markdown_path(path);
    let is_tex = cfg.render_latex && is_latex_path(path);
    if !is_md && !is_tex {
        return None;
    }
    let trimmed = result_text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (body_text, notice) = split_read_continuation(trimmed);
    let mut view = if is_md {
        let md = host.render_markdown(
            body_text,
            MarkdownOpts {
                width: Some(width),
                padding_x: 0,
                padding_y: 0,
                code_block_indent: env.code_block_indent,
                default_style: None,
                hyperlinks: env.hyperlinks,
                streaming: false,
                allow_mermaid: true,
                show_images: env.show_images,
                chip_prefix: None,
                run_middleware: true,
            },
        );
        let (trimmed, leading_blank) = trim_blank_line_edges_with_offset(md.lines);
        let kept_md_rows = trimmed.len();
        let host_attachments = host.transform_attachments(
            md.host_attachments,
            AttachmentTransform {
                skip_rows: leading_blank,
                max_rows: Some(kept_md_rows),
                ..AttachmentTransform::default()
            },
        );
        RenderedView {
            lines: trimmed,
            spots: md.spots,
            scroll_regions: Vec::new(),
            background_spans: Vec::new(),
            host_attachments,
        }
    } else {
        RenderedView::from_lines(host.render_latex(body_text, true, width))
    };
    if let Some(notice_text) = notice {
        view.lines.push(Line::from(Span::styled(
            notice_text.to_string(),
            host.theme().fg(ThemeToken::Warning),
        )));
    }
    Some(view)
}

fn split_read_continuation(text: &str) -> (&str, Option<&str>) {
    if let Some(idx) = text
        .rfind("\n\n[Showing lines ")
        .or_else(|| text.rfind("\n\n[Output truncated"))
    {
        (&text[..idx], Some(text[idx + 2..].trim()))
    } else {
        (text, None)
    }
}

#[allow(clippy::too_many_arguments)]
fn fallback_tool_body(
    tool_name: &str,
    args: &Value,
    fallback_detail: Option<&str>,
    result_text: &str,
    is_error: bool,
    error_message: Option<&str>,
    expanded: bool,
    width: usize,
    theme: &dyn TuiTheme,
) -> RenderedView {
    let mut lines = Vec::new();
    let mut head = vec![Span::styled(
        tool_name.to_string(),
        theme.fg(ThemeToken::ToolTitle).add_modifier(Modifier::BOLD),
    )];
    if let Some(summary) = compact_args_summary(args, fallback_detail) {
        head.push(Span::raw(" "));
        head.push(Span::styled(summary, theme.fg(ThemeToken::Muted)));
    }
    lines.push(Line::from(head));

    let trimmed = result_text.trim();
    if !trimmed.is_empty() {
        let style = if is_error {
            theme.fg(ThemeToken::Error)
        } else {
            theme.fg(ThemeToken::ToolOutput)
        };
        let all: Vec<&str> = trimmed.lines().collect();
        let limit = if expanded || is_error { all.len() } else { 5 };
        for raw in all.iter().take(limit) {
            lines.extend(wrap_plain_lines(raw, style, width));
        }
    } else if is_error && let Some(err) = error_message.filter(|s| !s.trim().is_empty()) {
        lines.extend(wrap_plain_lines(
            err.trim(),
            theme.fg(ThemeToken::Error),
            width,
        ));
    }
    RenderedView::from_lines(lines)
}

fn compact_args_summary(args: &Value, fallback_detail: Option<&str>) -> Option<String> {
    if let Some(obj) = args.as_object()
        && !obj.is_empty()
    {
        let mut parts = Vec::new();
        for (key, value) in obj.iter().take(3) {
            let rendered = match value {
                Value::String(s) => {
                    let first = s.lines().next().unwrap_or_default().trim();
                    truncate_chars(first, 40)
                }
                Value::Bool(b) => b.to_string(),
                Value::Number(n) => n.to_string(),
                _ => continue,
            };
            if !rendered.is_empty() {
                parts.push(format!("{key}={rendered}"));
            }
        }
        if !parts.is_empty() {
            return Some(parts.join(" "));
        }
    }
    fallback_detail
        .map(str::trim)
        .filter(|detail| !detail.is_empty())
        .map(|detail| truncate_chars(detail, 60))
}

fn summarize_nested_args(call: &NestedCall) -> String {
    if let Some(raw) = &call.raw_args {
        return truncate_chars(raw.lines().next().unwrap_or(""), 60);
    }
    let Some(obj) = call.args.as_ref().and_then(Value::as_object) else {
        return String::new();
    };
    for key in [
        "command",
        "file_path",
        "filePath",
        "path",
        "pattern",
        "query",
        "url",
    ] {
        if let Some(val) = obj.get(key).and_then(Value::as_str) {
            let trimmed = val.lines().next().unwrap_or("").trim();
            if !trimmed.is_empty() {
                let shown = if matches!(key, "file_path" | "filePath" | "path") {
                    shorten_path(trimmed)
                } else {
                    trimmed.to_string()
                };
                return truncate_chars(&shown, 60);
            }
        }
    }
    String::new()
}

fn truncate_chars(input: &str, max_chars: usize) -> String {
    let mut chars = input.chars();
    let prefix: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{prefix}…")
    } else {
        prefix
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use pi_core::ToolCallId;
    use pi_plugin::{
        ActivityId, ActivityLookup, ActivitySnapshot, Environment, PresentationDensity,
    };
    use pi_tui_sdk::{DefaultTuiTheme, RenderedBlock, TranscriptEntryMeta};

    struct NoActivities;

    impl ActivityLookup for NoActivities {
        fn get(&self, _id: &ActivityId) -> Option<&ActivitySnapshot> {
            None
        }

        fn by_tool_call(&self, _tool_call_id: &ToolCallId) -> Option<&ActivitySnapshot> {
            None
        }

        fn all(&self) -> Vec<&ActivitySnapshot> {
            Vec::new()
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct RowAttachments(Vec<usize>);

    struct RecordingHost {
        theme: DefaultTuiTheme,
        transforms: Mutex<Vec<AttachmentTransform>>,
    }

    impl RecordingHost {
        fn new() -> Self {
            Self {
                theme: DefaultTuiTheme::default(),
                transforms: Mutex::new(Vec::new()),
            }
        }
    }

    impl TuiHost for RecordingHost {
        fn scroll_offset(&self, _key: u64) -> usize {
            0
        }

        fn theme(&self) -> &dyn TuiTheme {
            &self.theme
        }

        fn render_entry_default(&self, _index: usize, _width: usize) -> Option<RenderedBlock> {
            None
        }

        fn render_tool_body(
            &self,
            _index: usize,
            _width: usize,
            _expanded: bool,
            _unframed: bool,
        ) -> Option<RenderedView> {
            None
        }

        fn render_markdown(&self, source: &str, _opts: MarkdownOpts<'_>) -> RenderedView {
            RenderedView::from_lines(vec![Line::from(source.to_string())])
        }

        fn transform_attachments(
            &self,
            attachments: Option<Arc<dyn std::any::Any + Send + Sync>>,
            transform: AttachmentTransform,
        ) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
            self.transforms.lock().unwrap().push(transform);
            let rows = attachments?.downcast_ref::<RowAttachments>()?.0.clone();
            let kept: Vec<usize> = rows
                .into_iter()
                .filter(|row| *row >= transform.skip_rows)
                .map(|row| row - transform.skip_rows)
                .filter(|rel_row| transform.max_rows.is_none_or(|max| *rel_row < max))
                .map(|rel_row| rel_row + transform.row_offset)
                .collect();
            (!kept.is_empty()).then(|| Arc::new(RowAttachments(kept)) as _)
        }

        fn merge_attachments(
            &self,
            attachments: Vec<Arc<dyn std::any::Any + Send + Sync>>,
        ) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
            let mut merged = Vec::new();
            for item in attachments {
                if let Some(rows) = item.downcast_ref::<RowAttachments>() {
                    merged.extend_from_slice(&rows.0);
                }
            }
            (!merged.is_empty()).then(|| Arc::new(RowAttachments(merged)) as _)
        }

        fn render_diff(&self, _req: DiffRenderRequest<'_>) -> Option<Vec<Line<'static>>> {
            None
        }

        fn highlight_code(&self, _lang: &str, source: &str) -> Vec<Line<'static>> {
            vec![Line::from(source.to_string())]
        }

        fn render_latex(
            &self,
            source: &str,
            _render_math: bool,
            _width: usize,
        ) -> Vec<Line<'static>> {
            vec![Line::from(source.to_string())]
        }
    }

    #[test]
    fn trailing_blank_trim_with_zero_leading_blanks_clips_attachments_to_body_len() {
        let renderer =
            TidyToolWidgetRenderer::new(Arc::new(TidyUiState::new(TidyConfig::default())));
        let host = RecordingHost::new();
        let activities = NoActivities;
        let runtime_env = Environment::builder()
            .metadata("cwd", &"/workspace")
            .expect("cwd metadata")
            .build();
        let env = TuiLayoutEnv {
            width: 80,
            pad: 1,
            tools_expanded: true,
            hide_thinking: false,
            is_running: false,
            animation_frame: 0,
            now_ms: 1_700_000_000_000,
            activities: &activities,
            density: PresentationDensity::Comfortable,
            icon_set: PresentationIconSet::Unicode,
            active_provider: "acme",
            active_model: "demo-model",
            expand_hint: "ctrl+o",
            code_block_indent: "  ",
            hyperlinks: false,
            show_images: false,
            expanded_tool_max_lines: None,
            metrics: Default::default(),
            env: &runtime_env,
        };
        let entry = TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("call-1"),
                name: "custom_widget".into(),
                detail: None,
                input: None,
                output: Some("alpha\nbeta".into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: true,
                preview_diff: None,
                has_extension_override: true,
            },
            meta: TranscriptEntryMeta::default(),
        };

        let view = renderer
            .render_tool(
                &entry,
                80,
                true,
                true,
                &env,
                &host,
                &|_entry, _w, _expanded, _unframed, _env, _host| {
                    let mut body = RenderedView::from_lines(vec![
                        Line::from("alpha"),
                        Line::from("beta"),
                        Line::default(),
                        Line::default(),
                        Line::default(),
                    ]);
                    body.host_attachments = Some(Arc::new(RowAttachments(vec![0, 4])));
                    Some(body)
                },
            )
            .expect("rendered tool view");

        assert_eq!(view.lines.len(), 2);
        let transforms = host.transforms.lock().unwrap().clone();
        assert_eq!(
            transforms,
            vec![AttachmentTransform {
                skip_rows: 0,
                max_rows: Some(2),
                ..AttachmentTransform::default()
            }]
        );
        let kept = view
            .host_attachments
            .expect("row 0 attachment retained")
            .downcast_ref::<RowAttachments>()
            .expect("RowAttachments")
            .clone();
        assert_eq!(kept, RowAttachments(vec![0]));
    }
}
