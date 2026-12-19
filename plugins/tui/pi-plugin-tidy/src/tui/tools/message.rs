//! [`TidyMessageWidgetRenderer`] and framed user, skill, error, shell, and summary cards.

//! Direct Ratatui tool, custom-message, user-message, shell, summary, skill, and error renderers
//! for [`crate::TidyPlugin`] (`features = ["ratatui"]`).
//!
//! Replaces the old TUI-chrome-only `Presentation` IR variants (`Framed`, `Ruled`, `Latex`,
//! `Rule`, `Collapsible`) with direct `ratatui_core::text::{Line, Span}` rendering and typed
//! [`TuiSpot`] hit-targets.

use std::sync::Arc;
use std::time::Instant;

use pi_plugin::PresentationIconSet;
use pi_plugin::ratatui::style::{Modifier, Style};
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{
    MarkdownOpts, MessageWidgetRenderer, NextMessageWidget, RenderedView, ThemeToken,
    TranscriptEntry, TranscriptEntryKind, TranscriptShellState, TuiHost, TuiHoverBand,
    TuiLayoutEnv,
};
use serde_json::Value;
use unicode_width::UnicodeWidthStr;

use crate::bash_highlight::highlight_bash_spans;
use crate::colors::{MessageColorKind, format_message_time, message_border_color};
use crate::config::TidyConfig;
use crate::extension_notice::{notice_body_text, notice_label};
use crate::icons::{MESSAGE_ICON_USER, MessageIconKind, chip_labels, message_icon, tool_kind_icon};

use super::super::chrome::{
    ACTION_SKILL_TOGGLE, TidyFrameOptions, hug_content_width, make_spot, message_header_spans,
    render_tidy_frame_lines, spans_width, tidy_frame_chrome_width, tidy_inner_pad_x,
    trim_blank_line_edges, trim_blank_line_edges_with_offset, wrap_plain_lines,
};
use super::super::state::TidyUiState;

/// notices in tidy frames or horizontal rails.
pub(crate) struct TidyMessageWidgetRenderer {
    ui_state: Arc<TidyUiState>,
}

impl TidyMessageWidgetRenderer {
    pub(crate) fn new(ui_state: Arc<TidyUiState>) -> Self {
        Self { ui_state }
    }
}

impl MessageWidgetRenderer for TidyMessageWidgetRenderer {
    fn revision(&self) -> u64 {
        self.ui_state.message_widget_revision()
    }

    fn render_message(
        &self,
        entry: &TranscriptEntry,
        width: usize,
        env: &TuiLayoutEnv<'_>,
        host: &dyn TuiHost,
        next: NextMessageWidget<'_>,
    ) -> Option<RenderedView> {
        let cfg = self.ui_state.config();
        if !cfg.enabled || !cfg.frame_messages {
            return next(entry, width, env, host);
        }
        let TranscriptEntryKind::Custom {
            entry: raw_entry,
            fallback,
            is_message: true,
        } = &entry.kind
        else {
            return next(entry, width, env, host);
        };

        let custom_type = raw_entry
            .get("customType")
            .and_then(Value::as_str)
            .unwrap_or("custom");
        let theme = host.theme();
        let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
        let icons = cfg.icons && !ascii;
        let pad = 0usize;
        let inner_pad_x = tidy_inner_pad_x(env);
        let available = width.max(6);
        let content_w = available
            .saturating_sub(tidy_frame_chrome_width(inner_pad_x))
            .max(4);

        if let Some(label) = notice_label(custom_type, raw_entry) {
            let body_text = notice_body_text(custom_type, raw_entry, fallback, &label);
            let trimmed_body = body_text.trim();
            if label.has_text() || !trimmed_body.is_empty() {
                let border_color = label
                    .tone
                    .map(|tone| pi_plugin::StyleColor::semantic(tone.semantic_color()))
                    .unwrap_or_else(|| {
                        message_border_color(&cfg.message_border_colors, MessageColorKind::Custom)
                    });
                let border_style = theme
                    .resolve_style_color(&border_color)
                    .map(|c| Style::default().fg(c))
                    .unwrap_or_else(|| theme.fg(ThemeToken::Warning));
                let mut title_spans = Vec::new();
                if icons {
                    title_spans.push(Span::styled(
                        tool_kind_icon("subagent").to_string(),
                        border_style,
                    ));
                }
                if let Some(name) = &label.name {
                    if !title_spans.is_empty() {
                        title_spans.push(Span::raw(" "));
                    }
                    title_spans.push(Span::styled(name.clone(), theme.fg(ThemeToken::Text)));
                }
                if let Some(status) = &label.status {
                    if !title_spans.is_empty() {
                        title_spans.push(Span::raw(" "));
                    }
                    title_spans.push(Span::styled(status.clone(), border_style));
                }
                let (mut body_lines, md_attachments, leading_blank, kept_md_rows) =
                    if trimmed_body.is_empty() {
                        (vec![Line::default()], None, 0, 0)
                    } else {
                        let md = host.render_markdown(
                            trimmed_body,
                            MarkdownOpts {
                                width: Some(content_w),
                                padding_x: 0,
                                padding_y: 0,
                                code_block_indent: env.code_block_indent,
                                default_style: Some(theme.fg(ThemeToken::CustomMessageText)),
                                hyperlinks: env.hyperlinks,
                                streaming: false,
                                allow_mermaid: false,
                                show_images: false,
                                chip_prefix: None,
                                run_middleware: false,
                            },
                        );
                        let (mut lines, leading) = trim_blank_line_edges_with_offset(md.lines);
                        if !entry.meta.expanded && lines.len() > 1 {
                            lines.truncate(1);
                        }
                        let kept = lines.len();
                        (lines, md.host_attachments, leading, kept)
                    };
                if body_lines.is_empty() {
                    body_lines.push(Line::default());
                }
                let mut opts = TidyFrameOptions::new(cfg.style, available, pad, border_style);
                opts.inner_pad_x = inner_pad_x;
                opts.title_spans = title_spans;
                opts.icons = icons;
                opts.ascii = ascii;
                let (lines, spots) = render_tidy_frame_lines(body_lines, &opts, theme);
                let host_attachments = host.transform_attachments(
                    md_attachments,
                    opts.attachment_transform(leading_blank, Some(kept_md_rows)),
                );
                return Some(RenderedView {
                    lines,
                    spots,
                    scroll_regions: Vec::new(),
                    background_spans: Vec::new(),
                    host_attachments,
                });
            }
        }

        let border_color =
            message_border_color(&cfg.message_border_colors, MessageColorKind::Custom);
        let border_style = theme
            .resolve_style_color(&border_color)
            .map(|c| Style::default().fg(c))
            .unwrap_or_else(|| theme.fg(ThemeToken::Warning));
        let glyph = if custom_type.starts_with("subagent") {
            tool_kind_icon("subagent")
        } else {
            message_icon(MessageIconKind::Custom)
        };
        let title = if icons {
            format!("{glyph} [{custom_type}]")
        } else {
            format!("[{custom_type}]")
        };
        let body_text = fallback
            .strip_prefix(&format!("[{custom_type}]\n"))
            .unwrap_or(fallback);
        let md = host.render_markdown(
            body_text,
            MarkdownOpts {
                width: Some(content_w),
                padding_x: 0,
                padding_y: 0,
                code_block_indent: env.code_block_indent,
                default_style: Some(theme.fg(ThemeToken::CustomMessageText)),
                hyperlinks: env.hyperlinks,
                streaming: false,
                allow_mermaid: false,
                show_images: env.show_images,
                chip_prefix: None,
                run_middleware: true,
            },
        );
        let (mut body_lines, leading_blank) = trim_blank_line_edges_with_offset(md.lines);
        let kept_md_rows = body_lines.len();
        if body_lines.is_empty() {
            body_lines.push(Line::default());
        }
        let mut opts = TidyFrameOptions::new(cfg.style, available, pad, border_style);
        opts.inner_pad_x = inner_pad_x;
        opts.title_spans = vec![Span::styled(title, border_style)];
        opts.icons = icons;
        opts.ascii = ascii;
        let (lines, spots) = render_tidy_frame_lines(body_lines, &opts, theme);
        let host_attachments = host.transform_attachments(
            md.host_attachments,
            opts.attachment_transform(leading_blank, Some(kept_md_rows)),
        );
        Some(RenderedView {
            lines,
            spots,
            scroll_regions: Vec::new(),
            background_spans: Vec::new(),
            host_attachments,
        })
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Standalone tidy card helpers (User, Skill, Shell, Compaction, Branch, Error)
// ─────────────────────────────────────────────────────────────────────────────

/// Renders a framed/railed user message with hugging width, left/right alignment, optional
/// user icon + timestamp, and a clickable copy chip.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_tidy_user_message(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    index: usize,
    markdown_text: &str,
    copy_payload: &str,
    timestamp_ms: Option<i64>,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> Option<RenderedView> {
    let style = cfg.user_message_style.resolve(cfg.style)?;
    let theme = host.theme();
    let pad = 0usize;
    let inner_pad_x = tidy_inner_pad_x(env);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let available = width.max(6);
    let chrome_w = tidy_frame_chrome_width(inner_pad_x);
    let text_wrap_w = cfg
        .user_message_max_width
        .text_width(available)
        .min(available.saturating_sub(chrome_w).max(1));

    let rendered = host.render_markdown(
        markdown_text,
        MarkdownOpts {
            width: Some(text_wrap_w),
            padding_x: 0,
            padding_y: 0,
            code_block_indent: env.code_block_indent,
            default_style: Some(theme.fg(ThemeToken::UserMessageText)),
            hyperlinks: env.hyperlinks,
            streaming: false,
            allow_mermaid: true,
            show_images: env.show_images,
            chip_prefix: None,
            run_middleware: true,
        },
    );
    let (trimmed_lines, leading_blank) = trim_blank_line_edges_with_offset(rendered.lines);
    let kept_md_rows = trimmed_lines.len();
    let body_lines = if trimmed_lines.is_empty() {
        vec![Line::default()]
    } else {
        trimmed_lines
    };

    let border_style =
        theme.resolve_color_or(&cfg.message_border_colors.user, ThemeToken::BorderAccent);
    let time_str = if icons && cfg.user_message_time {
        timestamp_ms
            .map(|ts| format_message_time(ts, &cfg.message_time_format, env.now_ms))
            .filter(|s| !s.is_empty())
    } else {
        None
    };

    let identity = if icons {
        vec![Span::styled(MESSAGE_ICON_USER.to_string(), border_style)]
    } else {
        Vec::new()
    };

    let (title_spans, lead) = if !identity.is_empty() || time_str.is_some() {
        message_header_spans(
            theme,
            border_style,
            identity,
            time_str.as_deref(),
            cfg.message_header_style,
            available,
        )
    } else {
        (Vec::new(), 1)
    };

    let chip_id = format!("user:{index}");
    let (copy_lbl, _) = chip_labels(icons);
    let label_with_chip_w = spans_width(&title_spans)
        + usize::from(!title_spans.is_empty())
        + UnicodeWidthStr::width(copy_lbl);
    let outer_width = if cfg.user_message_fill {
        available
    } else {
        hug_content_width(&body_lines, available, label_with_chip_w, inner_pad_x)
    };

    let chip_copied = ui_state
        .active_copied_chip(Instant::now())
        .is_some_and(|(id, _)| id == chip_id);

    let mut opts = TidyFrameOptions::new(style, outer_width, pad, border_style);
    opts.inner_pad_x = inner_pad_x;
    opts.total_width = available;
    opts.align = cfg.user_message_align;
    opts.lead = lead;
    opts.title_spans = title_spans;
    opts.copy_chip = Some((chip_id, copy_payload.to_string()));
    opts.icons = icons;
    opts.ascii = ascii;
    opts.chip_copied = chip_copied;

    let (lines, spots) = render_tidy_frame_lines(body_lines, &opts, theme);
    let host_attachments = host.transform_attachments(
        rendered.host_attachments,
        opts.attachment_transform(leading_blank, Some(kept_md_rows)),
    );
    Some(RenderedView {
        lines,
        spots,
        scroll_regions: Vec::new(),
        background_spans: Vec::new(),
        host_attachments,
    })
}

/// Renders a unified `/skill:<name>` prompt card (adopting its immediately trailing User message).
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_tidy_skill_invocation(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    index: usize,
    name: &str,
    content: &str,
    paired_user: Option<&str>,
    expanded: bool,
    timestamp_ms: Option<i64>,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> RenderedView {
    let theme = host.theme();
    let pad = env.pad;
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let chevron = if expanded {
        if ascii { "v" } else { "▾" }
    } else if ascii {
        ">"
    } else {
        "▸"
    };
    let typed_suffix = paired_user
        .map(|msg| format!("\n\n{msg}"))
        .unwrap_or_default();
    let prompt_text = if expanded {
        format!("/skill:{name} {chevron}{typed_suffix}\n\n---\n\n{content}")
    } else {
        format!("/skill:{name} {chevron}{typed_suffix}")
    };
    let copy_payload = if let Some(msg) = paired_user {
        format!("/skill:{name} {msg}")
    } else {
        format!("/skill:{name}")
    };
    let (mut view, spot_pad) = match render_tidy_user_message(
        ui_state,
        cfg,
        index,
        &prompt_text,
        &copy_payload,
        timestamp_ms,
        width,
        env,
        host,
    ) {
        Some(v) => (v, 0usize),
        None => (
            host.render_markdown(
                &prompt_text,
                MarkdownOpts {
                    width: Some(width),
                    padding_x: pad,
                    padding_y: 1,
                    code_block_indent: env.code_block_indent,
                    default_style: Some(theme.fg(ThemeToken::UserMessageText)),
                    hyperlinks: env.hyperlinks,
                    streaming: false,
                    allow_mermaid: true,
                    show_images: env.show_images,
                    chip_prefix: None,
                    run_middleware: true,
                },
            ),
            pad,
        ),
    };
    if view.lines.len() >= 2 {
        view.spots.push(make_spot(
            1,
            spot_pad,
            width.saturating_sub(spot_pad).max(spot_pad + 1),
            ACTION_SKILL_TOGGLE,
            index.to_string(),
            TuiHoverBand::None,
        ));
    }
    view
}

/// Renders a deduplicated tidy error frame (`error` or `error ×N`).
pub(crate) fn render_tidy_error_card(
    cfg: &TidyConfig,
    text: &str,
    count: usize,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> RenderedView {
    let theme = host.theme();
    let pad = 0usize;
    let inner_pad_x = tidy_inner_pad_x(env);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let available = width.max(6);
    let inner_width = available
        .saturating_sub(tidy_frame_chrome_width(inner_pad_x))
        .max(1);
    let err_style = theme.fg(ThemeToken::Error);
    let wrapped = wrap_plain_lines(text, err_style, inner_width);
    let trimmed = trim_blank_line_edges(wrapped);
    let title = if count > 1 {
        if ascii {
            format!("error x{count}")
        } else {
            format!("error ×{count}")
        }
    } else {
        "error".to_string()
    };
    let mut opts = TidyFrameOptions::new(cfg.style, available, pad, err_style);
    opts.inner_pad_x = inner_pad_x;
    opts.title_spans = vec![Span::styled(title, err_style)];
    opts.icons = cfg.icons && !ascii;
    opts.ascii = ascii;
    let (lines, spots) = render_tidy_frame_lines(trimmed, &opts, theme);
    RenderedView {
        lines,
        spots,
        scroll_regions: Vec::new(),
        background_spans: Vec::new(),
        host_attachments: None,
    }
}

/// Renders a framed/railed interactive `!` / `!!` shell run card.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_tidy_shell_card(
    cfg: &TidyConfig,
    command: &str,
    output: &str,
    excluded_from_context: bool,
    state: &TranscriptShellState,
    expanded: bool,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> RenderedView {
    let theme = host.theme();
    let pad = 0usize;
    let inner_pad_x = tidy_inner_pad_x(env);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let available = width.max(6);
    let inner_width = available
        .saturating_sub(tidy_frame_chrome_width(inner_pad_x))
        .max(1);
    let border_style = if excluded_from_context {
        theme.fg(ThemeToken::Dim)
    } else {
        theme.resolve_color_or(&cfg.message_border_colors.user, ThemeToken::BorderAccent)
    };

    let mut cmd_spans = Vec::new();
    if icons {
        cmd_spans.push(Span::styled(format!("{MESSAGE_ICON_USER} "), border_style));
    }
    cmd_spans.push(Span::styled(
        if excluded_from_context { "!! " } else { "! " },
        border_style.add_modifier(Modifier::BOLD),
    ));
    if cfg.highlight_bash {
        for span in highlight_bash_spans(command) {
            cmd_spans.push(Span::styled(
                span.text,
                theme.resolve_view_style(&span.style),
            ));
        }
    } else {
        cmd_spans.push(Span::styled(
            command.to_string(),
            theme.fg(ThemeToken::Text),
        ));
    }

    let mut body = vec![Line::from(cmd_spans)];
    let trimmed_out = output.trim_end();
    if !trimmed_out.is_empty() {
        body.push(Line::default());
        let raw_lines: Vec<&str> = trimmed_out.lines().collect();
        let limit = if expanded { usize::MAX } else { 20 };
        let shown = if raw_lines.len() > limit {
            let skipped = raw_lines.len() - limit;
            body.push(Line::from(Span::styled(
                format!(
                    "{} ({skipped} earlier lines, {} to expand)",
                    if ascii { "..." } else { "…" },
                    env.expand_hint
                ),
                theme.fg(ThemeToken::Dim),
            )));
            &raw_lines[skipped..]
        } else {
            &raw_lines[..]
        };
        for raw in shown {
            body.extend(wrap_plain_lines(
                raw,
                theme.fg(ThemeToken::ToolOutput),
                inner_width,
            ));
        }
    }
    match state {
        TranscriptShellState::Running => {
            body.push(Line::from(Span::styled(
                "Running...",
                theme.fg(ThemeToken::Warning),
            )));
        }
        TranscriptShellState::Finished {
            exit_code,
            cancelled,
            timed_out,
            truncated,
        } => {
            if *cancelled {
                body.push(Line::from(Span::styled(
                    "Command cancelled",
                    theme.fg(ThemeToken::Warning),
                )));
            } else if *timed_out {
                body.push(Line::from(Span::styled(
                    "Command timed out",
                    theme.fg(ThemeToken::Error),
                )));
            } else if let Some(code) = exit_code
                && *code != 0
            {
                body.push(Line::from(Span::styled(
                    format!("Command exited with code {code}"),
                    theme.fg(ThemeToken::Error),
                )));
            }
            if *truncated {
                body.push(Line::from(Span::styled(
                    "[Output truncated]",
                    theme.fg(ThemeToken::Dim),
                )));
            }
        }
        TranscriptShellState::Failed(err) => {
            body.push(Line::from(Span::styled(
                err.clone(),
                theme.fg(ThemeToken::Error),
            )));
        }
    }

    let mut opts = TidyFrameOptions::new(cfg.style, available, pad, border_style);
    opts.inner_pad_x = inner_pad_x;
    opts.icons = icons;
    opts.ascii = ascii;
    let (lines, spots) = render_tidy_frame_lines(body, &opts, theme);
    RenderedView {
        lines,
        spots,
        scroll_regions: Vec::new(),
        background_spans: Vec::new(),
        host_attachments: None,
    }
}

/// Renders a framed/railed `[compaction]` or `[branch]` summary card.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_tidy_summary_card(
    cfg: &TidyConfig,
    kind: &str,
    collapsed_summary: &str,
    expanded_markdown: &str,
    expanded: bool,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> RenderedView {
    let theme = host.theme();
    let pad = 0usize;
    let inner_pad_x = tidy_inner_pad_x(env);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let available = width.max(6);
    let inner_w = available
        .saturating_sub(tidy_frame_chrome_width(inner_pad_x))
        .max(1);
    let (color_name, fallback_token, icon_kind) = match kind {
        "compaction" => (
            cfg.message_border_colors.compaction.as_str(),
            ThemeToken::CustomMessageLabel,
            MessageIconKind::Compaction,
        ),
        "branch" => (
            cfg.message_border_colors.branch.as_str(),
            ThemeToken::MdCode,
            MessageIconKind::Branch,
        ),
        _ => (
            cfg.message_border_colors.custom.as_str(),
            ThemeToken::Warning,
            MessageIconKind::Custom,
        ),
    };
    let border_style = theme.resolve_color_or(color_name, fallback_token);
    let mut title_spans = Vec::new();
    if icons {
        title_spans.push(Span::styled(
            format!("{} ", message_icon(icon_kind)),
            border_style,
        ));
    }
    title_spans.push(Span::styled(format!("[{kind}]"), border_style));

    let mut body = Vec::new();
    let mut md_attachments = None;
    let mut leading_blank = 0usize;
    let mut kept_md_rows = 0usize;
    if expanded {
        let md = host.render_markdown(
            expanded_markdown,
            MarkdownOpts {
                width: Some(inner_w),
                padding_x: 0,
                padding_y: 0,
                code_block_indent: env.code_block_indent,
                default_style: Some(theme.fg(ThemeToken::CustomMessageText)),
                hyperlinks: env.hyperlinks,
                streaming: false,
                allow_mermaid: false,
                show_images: false,
                chip_prefix: None,
                run_middleware: false,
            },
        );
        let (trimmed, leading) = trim_blank_line_edges_with_offset(md.lines);
        leading_blank = leading;
        kept_md_rows = trimmed.len();
        md_attachments = md.host_attachments;
        body.extend(trimmed);
    } else {
        body.push(Line::from(vec![
            Span::styled(
                collapsed_summary.to_string(),
                theme.fg(ThemeToken::CustomMessageText),
            ),
            Span::styled(
                format!(" ({} to expand)", env.expand_hint),
                theme.fg(ThemeToken::Dim),
            ),
        ]));
    }
    if body.is_empty() {
        body.push(Line::default());
    }

    let mut opts = TidyFrameOptions::new(cfg.style, available, pad, border_style);
    opts.inner_pad_x = inner_pad_x;
    opts.title_spans = title_spans;
    opts.icons = icons;
    opts.ascii = ascii;
    let (lines, spots) = render_tidy_frame_lines(body, &opts, theme);
    let host_attachments = host.transform_attachments(
        md_attachments,
        opts.attachment_transform(leading_blank, Some(kept_md_rows)),
    );
    RenderedView {
        lines,
        spots,
        scroll_regions: Vec::new(),
        background_spans: Vec::new(),
        host_attachments,
    }
}

/// Splits a multi-line notice into `(title, body)`, normalizing CRLF and trimming outer whitespace.
///
/// Promotes the leading segment into the card header only when it is a single line of at most
/// 40 characters separated from a non-empty body by a blank line (`"\n\n"`).
pub(crate) fn split_notice_title_and_body(raw: &str) -> (String, String) {
    let normalized = raw.replace("\r\n", "\n").replace('\r', "");
    let trimmed = normalized.trim();
    if let Some((head, rest)) = trimmed.split_once("\n\n") {
        let head = head.trim_end();
        let rest = rest.trim();
        if !head.is_empty()
            && !head.contains('\n')
            && head.chars().count() <= 40
            && !rest.is_empty()
        {
            return (head.to_string(), rest.to_string());
        }
    }
    ("info".to_string(), trimmed.to_string())
}

/// Renders a multi-line non-error notice inside tidy rail/frame chrome with an optional extracted
/// title header, Markdown body, and clickable copy chip.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_tidy_notice_card(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    index: usize,
    text: &str,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> RenderedView {
    let theme = host.theme();
    let pad = 0usize;
    let inner_pad_x = tidy_inner_pad_x(env);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let available = width.max(6);
    let inner_w = available
        .saturating_sub(tidy_frame_chrome_width(inner_pad_x))
        .max(1);
    let border_style = theme.fg(ThemeToken::Muted);

    let normalized = text.replace("\r\n", "\n").replace('\r', "");
    let copy_payload = normalized.trim().to_string();
    let (title, body_text) = split_notice_title_and_body(&normalized);

    let mut title_spans = Vec::new();
    if icons {
        title_spans.push(Span::styled(
            format!("{} ", message_icon(MessageIconKind::Info)),
            border_style,
        ));
    }
    title_spans.push(Span::styled(title, border_style));

    let md = host.render_markdown(
        &body_text,
        MarkdownOpts {
            width: Some(inner_w),
            padding_x: 0,
            padding_y: 0,
            code_block_indent: env.code_block_indent,
            default_style: Some(theme.fg(ThemeToken::CustomMessageText)),
            hyperlinks: env.hyperlinks,
            streaming: false,
            allow_mermaid: false,
            show_images: false,
            chip_prefix: None,
            run_middleware: false,
        },
    );
    let (mut body_lines, leading_blank) = trim_blank_line_edges_with_offset(md.lines);
    let kept_md_rows = body_lines.len();
    if body_lines.is_empty() {
        body_lines.push(Line::default());
    }

    let chip_id = format!("notice:{index}");
    let chip_copied = ui_state
        .active_copied_chip(Instant::now())
        .is_some_and(|(id, _)| id == chip_id);

    let mut opts = TidyFrameOptions::new(cfg.style, available, pad, border_style);
    opts.inner_pad_x = inner_pad_x;
    opts.title_spans = title_spans;
    opts.copy_chip = Some((chip_id, copy_payload));
    opts.icons = icons;
    opts.ascii = ascii;
    opts.chip_copied = chip_copied;

    let (lines, spots) = render_tidy_frame_lines(body_lines, &opts, theme);
    let host_attachments = host.transform_attachments(
        md.host_attachments,
        opts.attachment_transform(leading_blank, Some(kept_md_rows)),
    );
    RenderedView {
        lines,
        spots,
        scroll_regions: Vec::new(),
        background_spans: Vec::new(),
        host_attachments,
    }
}

/// Renders a single-line non-error notice as a compact unframed dim row with an optional info icon.
pub(crate) fn render_tidy_notice_inline(
    cfg: &TidyConfig,
    text: &str,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> RenderedView {
    let theme = host.theme();
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let normalized = text.replace("\r\n", "\n").replace('\r', "");
    let trimmed = normalized.trim();
    let display = if icons {
        format!("{} {trimmed}", message_icon(MessageIconKind::Info))
    } else {
        trimmed.to_string()
    };
    let lines = wrap_plain_lines(&display, theme.fg(ThemeToken::Dim), width.max(1));
    RenderedView {
        lines,
        spots: Vec::new(),
        scroll_regions: Vec::new(),
        background_spans: Vec::new(),
        host_attachments: None,
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Tool body helpers
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::split_notice_title_and_body;

    #[test]
    fn split_notice_title_and_body_handles_blank_lines_crlf_and_long_head() {
        assert_eq!(
            split_notice_title_and_body("\r\n\r\nSession Info\r\n\r\nID: 1\r\n\r\n"),
            ("Session Info".to_string(), "ID: 1".to_string())
        );
        assert_eq!(
            split_notice_title_and_body("line one\nline two\n\nline three"),
            (
                "info".to_string(),
                "line one\nline two\n\nline three".to_string()
            )
        );
        let long_head = "A".repeat(41);
        let long_input = format!("{long_head}\n\nbody text");
        assert_eq!(
            split_notice_title_and_body(&long_input),
            ("info".to_string(), long_input)
        );
        assert_eq!(
            split_notice_title_and_body("line one\nline two"),
            ("info".to_string(), "line one\nline two".to_string())
        );
    }
}
