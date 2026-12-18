//! Turn summary cards, open-turn rails, final reply framing, and anchored delegate notices.

//! Whole-turn folding, `"pi-tidy:turn"` session persistence, LLM/tool timing & metrics,
//! final reply framing, anchored sub-agent delegate notices, and [`TidyTranscriptMiddleware`]
//! matching `Andy8647/pi-tidy` (`turns/turn-state.ts`, `turns/turn-view.ts`, `turns/delegate-notices.ts`).

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use pi_plugin::PresentationIconSet;
use pi_plugin::ratatui::style::Style;
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{
    AttachmentTransform, MarkdownOpts, RenderedBlock, ThemeToken, TranscriptAssistantSegment,
    TranscriptEntry, TranscriptEntryKind, TranscriptToolState, TuiHost, TuiHoverBand, TuiLayoutEnv,
    TuiSpot,
};
use unicode_width::UnicodeWidthStr;

use crate::colors::{format_message_time, format_tps, format_ttft};
use crate::config::{TidyConfig, TidyStyle};
use crate::extension_notice::{
    DELEGATE_NOTICE_TYPE, NoticeTone, notice_body_text, notice_label, notice_text,
};
use crate::icons::{COPIED_CHIP, COPY_CHIP, DELEGATE_AGENT_ICON, provider_icon, tool_kind_icon};
use crate::nested_calls::nested_run_of;

use super::super::chrome::{
    ACTION_NOTICE_ROW, ACTION_QUOTE_CHIP, ACTION_TURN_HEADER, FRAME_PADDING_Y, TidyFrameOptions,
    clip_spans_to_width, close_bottom_rail_corner, decode_copy_chip_payload, join_top_rail_corner,
    make_copy_chip_spot, make_spot, message_header_spans, render_tidy_frame_lines, spans_width,
    tidy_frame_chrome_width, tidy_inner_pad_x, trim_blank_line_edges_with_offset,
};
use super::super::groups::{tool_color_style, tool_kind_name};
use super::super::state::TidyUiState;

use super::derive::{AnchoredDelegateNotice, DerivedTurn};
use super::state::{TurnLlmMetrics, TurnOutcome};

fn format_turn_duration(ms: Option<i64>) -> String {
    let Some(ms) = ms else {
        return "—".to_string();
    };
    let secs = ((ms.max(0) as f64) / 1_000.0).round() as u64;
    if secs < 60 {
        format!("{secs}s")
    } else {
        format!("{}m{:02}s", secs / 60, secs % 60)
    }
}

pub(crate) fn format_turn_metrics(metrics: TurnLlmMetrics) -> String {
    let mut parts = Vec::new();
    if let Some(ttft) = metrics.ttft_ms
        && ttft.is_finite()
        && ttft >= 0.0
    {
        parts.push(format!("TTFT {}", format_ttft(ttft)));
    }
    if let Some(tps) = metrics.tps
        && tps.is_finite()
        && tps > 0.0
    {
        parts.push(format_tps(tps));
    }
    parts.join(" · ")
}

pub(crate) fn reply_label(provider: Option<&str>, model: Option<&str>, icons: bool) -> String {
    let name = model
        .filter(|s| !s.is_empty())
        .or_else(|| provider.filter(|s| !s.is_empty()))
        .unwrap_or("agent");
    if icons {
        format!("{} {name}", provider_icon(provider))
    } else {
        name.to_string()
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_turn_summary_block(
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    turn: &DerivedTurn,
    folded: bool,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> RenderedBlock {
    let theme = host.theme();
    let pad = 0usize;
    let width_usize = width.max(1);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let total_ms = turn
        .started_at_ms
        .map(|s| turn.ended_at_ms.unwrap_or(env.now_ms).saturating_sub(s));
    let marker = if folded {
        if ascii { ">" } else { "▸" }
    } else if ascii {
        "v"
    } else {
        "▾"
    };

    let muted = theme.fg(ThemeToken::Muted);
    let error = theme.fg(ThemeToken::Error);
    let accent = theme.fg(ThemeToken::Accent);
    let sep = if ascii { " | " } else { " · " };

    let mut plain_parts: Vec<Vec<Span<'static>>> = Vec::new();
    let mut glyph_parts: Vec<Vec<Span<'static>>> = Vec::new();
    let push_pair = |plain_parts: &mut Vec<Vec<Span<'static>>>,
                     glyph_parts: &mut Vec<Vec<Span<'static>>>,
                     plain: Vec<Span<'static>>,
                     glyphed: Vec<Span<'static>>| {
        plain_parts.push(plain);
        glyph_parts.push(glyphed);
    };
    let push_same = |plain_parts: &mut Vec<Vec<Span<'static>>>,
                     glyph_parts: &mut Vec<Vec<Span<'static>>>,
                     spans: Vec<Span<'static>>| {
        plain_parts.push(spans.clone());
        glyph_parts.push(spans);
    };

    let verb = if turn.outcome == TurnOutcome::Running {
        "running"
    } else {
        "took"
    };
    let lead_style = if turn.outcome == TurnOutcome::Running {
        accent
    } else {
        muted
    };
    push_same(
        &mut plain_parts,
        &mut glyph_parts,
        vec![Span::styled(
            format!("{marker} {verb} {}", format_turn_duration(total_ms)),
            lead_style,
        )],
    );

    if !matches!(
        turn.outcome,
        TurnOutcome::Completed | TurnOutcome::Running | TurnOutcome::Unknown
    ) {
        push_same(
            &mut plain_parts,
            &mut glyph_parts,
            vec![Span::styled(turn.outcome.as_str().to_string(), error)],
        );
    }

    let llm_failures = turn
        .item_indices
        .iter()
        .filter(|&&idx| {
            entries.get(idx).is_some_and(|e| {
                matches!(e.kind, TranscriptEntryKind::Assistant { .. })
                    && (e.meta.stop_reason.as_deref() == Some("error")
                        || matches!(
                            e.kind,
                            TranscriptEntryKind::Assistant { error: Some(_), .. }
                        ))
            })
        })
        .count();
    if llm_failures > 0 {
        push_same(
            &mut plain_parts,
            &mut glyph_parts,
            vec![Span::styled(format!("{llm_failures} LLM failed"), error)],
        );
    }

    if folded {
        let mut failed_tools = 0usize;
        let mut nested_failed = 0usize;
        for &ti in &turn.tool_indices {
            if let Some(TranscriptEntry {
                kind:
                    TranscriptEntryKind::Tool {
                        render_result,
                        state,
                        ..
                    },
                ..
            }) = entries.get(ti)
            {
                let is_err = matches!(state, TranscriptToolState::Failed(_))
                    || render_result
                        .as_ref()
                        .and_then(|r| r.get("isError"))
                        .and_then(serde_json::Value::as_bool)
                        == Some(true);
                if is_err {
                    failed_tools += 1;
                }
                if let Some(run) = nested_run_of(render_result.as_ref()) {
                    nested_failed += run.calls.iter().filter(|c| c.status.failed()).count();
                }
            }
        }
        if failed_tools > 0 {
            push_same(
                &mut plain_parts,
                &mut glyph_parts,
                vec![Span::styled(format!("{failed_tools} failed"), error)],
            );
        }
        if nested_failed > 0 {
            push_same(
                &mut plain_parts,
                &mut glyph_parts,
                vec![Span::styled(
                    format!("{nested_failed} nested failed"),
                    error,
                )],
            );
        }
    }

    if turn.delegates.failed > 0 {
        let noun = if turn.delegates.failed == 1 {
            "sub-agent"
        } else {
            "sub-agents"
        };
        push_same(
            &mut plain_parts,
            &mut glyph_parts,
            vec![Span::styled(
                format!("{} {noun} failed", turn.delegates.failed),
                error,
            )],
        );
    }

    let answer_provider = turn
        .final_reply_index
        .or(turn.last_assistant_index)
        .and_then(|idx| entries.get(idx))
        .and_then(|e| e.meta.provider.as_deref())
        .or_else(|| (!env.active_provider.is_empty()).then_some(env.active_provider));
    let llm_text = format!("LLM {}", format_turn_duration(turn.llm_ms));
    let p_icon = provider_icon(answer_provider);
    push_pair(
        &mut plain_parts,
        &mut glyph_parts,
        vec![Span::styled(llm_text.clone(), muted)],
        vec![Span::styled(format!("{p_icon} {llm_text}"), muted)],
    );
    push_same(
        &mut plain_parts,
        &mut glyph_parts,
        vec![Span::styled(
            format!("tools {}", format_turn_duration(turn.tool_ms)),
            muted,
        )],
    );

    let mut sub_parts = Vec::new();
    if turn.delegates.completed > 0 {
        sub_parts.push(format!("{} completed", turn.delegates.completed));
    }
    if turn.delegates.other > 0 {
        sub_parts.push(format!("{} cancelled", turn.delegates.other));
    }
    if !sub_parts.is_empty() {
        push_same(
            &mut plain_parts,
            &mut glyph_parts,
            vec![Span::styled(
                format!("sub-agents {}", sub_parts.join(", ")),
                muted,
            )],
        );
    }

    if folded {
        let call_count = turn.tool_indices.len();
        push_same(
            &mut plain_parts,
            &mut glyph_parts,
            vec![Span::styled(format!("{call_count} calls"), muted)],
        );
        let mut counts: Vec<(String, usize)> = Vec::new();
        let mut nested_counts: HashMap<String, Vec<(String, usize)>> = HashMap::new();
        for &ti in &turn.tool_indices {
            if let Some(TranscriptEntry {
                kind:
                    TranscriptEntryKind::Tool {
                        name,
                        render_result,
                        ..
                    },
                ..
            }) = entries.get(ti)
            {
                let kind = tool_kind_name(name).to_string();
                if let Some((_, c)) = counts.iter_mut().find(|(k, _)| k == &kind) {
                    *c += 1;
                } else {
                    counts.push((kind.clone(), 1));
                }
                if let Some(run) = nested_run_of(render_result.as_ref()) {
                    let owner = nested_counts.entry(kind).or_default();
                    for call in run.calls {
                        let nk = tool_kind_name(&call.name).to_string();
                        if let Some((_, nc)) = owner.iter_mut().find(|(k, _)| k == &nk) {
                            *nc += 1;
                        } else {
                            owner.push((nk, 1));
                        }
                    }
                }
            }
        }
        for (kind, count) in counts {
            let inside = nested_counts
                .get(&kind)
                .filter(|v| !v.is_empty())
                .map(|v| {
                    let s = v
                        .iter()
                        .map(|(k, c)| format!("{k}×{c}"))
                        .collect::<Vec<_>>()
                        .join(" ");
                    format!(" ({s})")
                })
                .unwrap_or_default();
            let word = format!("{kind}×{count}{inside}");
            push_pair(
                &mut plain_parts,
                &mut glyph_parts,
                vec![Span::styled(word.clone(), muted)],
                vec![
                    Span::styled(
                        format!("{} ", tool_kind_icon(&kind)),
                        tool_color_style(cfg, &kind, theme),
                    ),
                    Span::styled(word, muted),
                ],
            );
        }
    }

    let join_parts = |parts: Vec<Vec<Span<'static>>>| -> Vec<Span<'static>> {
        let mut out = Vec::new();
        if pad > 0 {
            out.push(Span::raw(" ".repeat(pad)));
        }
        for (idx, part) in parts.into_iter().enumerate() {
            if idx > 0 {
                out.push(Span::styled(sep, muted));
            }
            out.extend(part);
        }
        out
    };

    let glyph_row = join_parts(glyph_parts);
    let plain_row = join_parts(plain_parts);
    let chosen = if icons && spans_width(&glyph_row) <= width_usize {
        glyph_row
    } else {
        clip_spans_to_width(plain_row, width_usize, ascii)
    };
    let line = Line::from(chosen);
    let spot = make_spot(
        0,
        pad,
        width_usize.max(pad + 1),
        ACTION_TURN_HEADER,
        turn.key.clone(),
        TuiHoverBand::FullLine,
    );
    RenderedBlock {
        transcript_index: turn.first_assistant_index,
        extension_index: None,
        group_key: None,
        lines: Arc::new(vec![line]),
        spots: Arc::new(vec![spot]),
        scroll_regions: Arc::new(Vec::new()),
        background_spans: Arc::new(Vec::new()),
        is_prompt_boundary: false,
        working: false,
        gap_before: None,
        host_attachments: None,
    }
}

/// Hangs a rendered block on an open turn's vertical rail (`│` at col `pad`).
///
/// Tool groups already carry their own 1-cell lead (`" ▾"` / `" │"`), so they pass
/// `extra_space = false` (`TURN_RAIL_CELLS = 1`). Boxes and intermediate prose start right at
/// col `pad`, so they pass `extra_space = true` (`TURN_RAIL_BOX_CELLS = 2`, emitting `"│ "`) so
/// they stand one cell clear of the open-turn rail and line up with neighbouring group rails.
pub(super) fn apply_open_turn_rail(
    block: &RenderedBlock,
    pad: usize,
    rail_style: Style,
    ascii: bool,
    extra_space: bool,
    host: &dyn TuiHost,
) -> RenderedBlock {
    let rail_glyph = if ascii { "|" } else { "│" };
    let pad_str = " ".repeat(pad);
    let col_shift = 1 + usize::from(extra_space);
    let new_lines: Vec<Line<'static>> = block
        .lines
        .iter()
        .map(|line| {
            let mut spans = Vec::with_capacity(line.spans.len() + 3);
            if pad > 0 {
                spans.push(Span::raw(pad_str.clone()));
            }
            spans.push(Span::styled(rail_glyph, rail_style));
            let mut rest_spans = Vec::with_capacity(line.spans.len());
            let mut remaining_pad = pad;
            for sp in &line.spans {
                if remaining_pad > 0 {
                    let s = sp.content.as_ref();
                    let lead_spaces = s.bytes().take_while(|&b| b == b' ').count();
                    let take = lead_spaces.min(remaining_pad);
                    remaining_pad -= take;
                    let rest = &s[take..];
                    if !rest.is_empty() {
                        rest_spans.push(Span::styled(rest.to_string(), sp.style));
                    }
                } else {
                    rest_spans.push(sp.clone());
                }
            }
            if extra_space && !rest_spans.is_empty() {
                spans.push(Span::raw(" "));
            }
            spans.extend(rest_spans);
            Line::from(spans)
        })
        .collect();
    let new_spots: Vec<TuiSpot> = block
        .spots
        .iter()
        .cloned()
        .map(|mut s| {
            s.col_start = s.col_start.saturating_add(col_shift);
            s.col_end = s.col_end.saturating_add(col_shift);
            s
        })
        .collect();
    let new_scroll_regions: Vec<pi_plugin::ratatui::TuiScrollRegion> = block
        .scroll_regions
        .iter()
        .map(|r| r.shifted(0, col_shift))
        .collect();
    let host_attachments = host.transform_attachments(
        block.host_attachments.clone(),
        AttachmentTransform {
            col_offset: col_shift,
            ..AttachmentTransform::default()
        },
    );
    RenderedBlock {
        lines: Arc::new(new_lines),
        spots: Arc::new(new_spots),
        scroll_regions: Arc::new(new_scroll_regions),
        gap_before: Some(0),
        host_attachments,
        ..block.clone()
    }
}

pub(super) fn open_turn_rail_spacer(pad: usize, rail_style: Style, ascii: bool) -> RenderedBlock {
    let mut spans = Vec::new();
    if pad > 0 {
        spans.push(Span::raw(" ".repeat(pad)));
    }
    spans.push(Span::styled(if ascii { "|" } else { "│" }, rail_style));
    RenderedBlock {
        transcript_index: None,
        extension_index: None,
        group_key: None,
        lines: Arc::new(vec![Line::from(spans)]),
        spots: Arc::new(Vec::new()),
        scroll_regions: Arc::new(Vec::new()),
        background_spans: Arc::new(Vec::new()),
        is_prompt_boundary: false,
        working: false,
        gap_before: Some(0),
        host_attachments: None,
    }
}

/// Renders a settled final assistant reply with TS `finalReplyStyle` framing (`frame` or `rail`).
#[allow(clippy::too_many_arguments)]
pub(super) fn render_final_reply_block(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    entries: &[TranscriptEntry],
    index: usize,
    turn: &DerivedTurn,
    rail_open: bool,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> Option<RenderedBlock> {
    let frame_style = cfg.final_reply_style.resolve(cfg.style)?;
    if turn.outcome == TurnOutcome::Running {
        return None;
    }
    let entry = entries.get(index)?;
    let TranscriptEntryKind::Assistant {
        text,
        segments,
        streaming,
        error,
        ..
    } = &entry.kind
    else {
        return None;
    };
    if *streaming {
        return None;
    }

    let reply_markdown = if !segments.is_empty() {
        segments
            .iter()
            .filter_map(|seg| match seg {
                TranscriptAssistantSegment::Text(t) => Some(t.as_str()),
                TranscriptAssistantSegment::Thinking(_) => None,
            })
            .collect::<Vec<_>>()
            .join("\n\n")
            .trim()
            .to_string()
    } else {
        text.trim().to_string()
    };
    if reply_markdown.is_empty() {
        return None;
    }

    let theme = host.theme();
    let pad = 0usize;
    let inner_pad_x = tidy_inner_pad_x(env);
    let width_usize = width.max(1);
    let available = width_usize.max(6);
    let chrome_w = tidy_frame_chrome_width(inner_pad_x);
    let inner_w = available.saturating_sub(chrome_w).max(1);
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let is_closed_frame = frame_style == TidyStyle::Frame;
    let border_style =
        theme.resolve_color_or(&cfg.message_border_colors.assistant, ThemeToken::Border);

    let chip_prefix = format!("reply:{index}");
    let copied_chip = ui_state
        .active_copied_chip(Instant::now())
        .map(|(id, _)| id);

    let rendered = host.render_markdown(
        &reply_markdown,
        MarkdownOpts {
            width: Some(inner_w),
            padding_x: 0,
            padding_y: 0,
            code_block_indent: env.code_block_indent,
            default_style: None,
            hyperlinks: env.hyperlinks,
            streaming: false,
            allow_mermaid: true,
            show_images: env.show_images,
            chip_prefix: Some(&chip_prefix),
            run_middleware: true,
        },
    );

    let (mut body_lines, leading_blank) = trim_blank_line_edges_with_offset(rendered.lines);
    let md_body_len = body_lines.len();
    if let Some(err) = error.as_deref().filter(|e| !e.trim().is_empty()) {
        if !body_lines.is_empty() {
            body_lines.push(Line::default());
        }
        body_lines.push(Line::from(Span::styled(
            err.to_string(),
            theme.fg(ThemeToken::Error),
        )));
    }
    if body_lines.is_empty() {
        body_lines.push(Line::default());
    }

    let provider = entry
        .meta
        .provider
        .as_deref()
        .or_else(|| (!env.active_provider.is_empty()).then_some(env.active_provider));
    let model = entry
        .meta
        .model
        .as_deref()
        .or_else(|| (!env.active_model.is_empty()).then_some(env.active_model));
    let identity = vec![Span::styled(
        reply_label(provider, model, icons),
        border_style,
    )];

    let time_part = entry
        .meta
        .timestamp_ms
        .map(|ts| format_message_time(ts, &cfg.message_time_format, env.now_ms))
        .filter(|s| !s.is_empty());
    let metrics_part = if cfg.reply_metrics {
        let m = format_turn_metrics(turn.llm_metrics);
        (!m.is_empty()).then_some(m)
    } else {
        None
    };

    let (mut title_spans, lead) = message_header_spans(
        theme,
        border_style,
        identity,
        time_part.as_deref(),
        cfg.message_header_style,
        available,
    );
    if let Some(metrics) = metrics_part {
        let muted = theme.fg(ThemeToken::Muted);
        if time_part.is_some() {
            title_spans.push(Span::styled(if ascii { " | " } else { " · " }, muted));
        } else if !title_spans.is_empty() {
            title_spans.push(Span::raw(" "));
        }
        title_spans.push(Span::styled(metrics, muted));
    }

    let reply_chip_id = format!("{chip_prefix}:all");
    let chip_copied = copied_chip.as_deref() == Some(reply_chip_id.as_str());

    let mut opts = TidyFrameOptions::new(frame_style, available, pad, border_style);
    opts.inner_pad_x = inner_pad_x;
    opts.lead = lead;
    opts.title_spans = title_spans;
    opts.copy_chip = Some((reply_chip_id, reply_markdown));
    opts.icons = icons;
    opts.ascii = ascii;
    opts.padding_top = if is_closed_frame { FRAME_PADDING_Y } else { 0 };
    opts.padding_bottom = FRAME_PADDING_Y;
    opts.chip_copied = chip_copied;

    let (mut frame_lines, mut spots) = render_tidy_frame_lines(body_lines, &opts, theme);
    let body_row_offset = opts.body_row_offset();
    let body_row_end = frame_lines.len().saturating_sub(1 + opts.padding_bottom);
    let body_col_offset = opts.body_col_offset();

    // Place blockquote copy chips (inside the quote line for closed frames so the outer frame wall
    // stays unbroken, or in the open left gutter for rail style) and shift remaining spots.
    for spot in rendered.spots {
        if spot.line < leading_blank {
            continue;
        }
        let body_row = spot.line - leading_blank;
        let line_idx = body_row_offset + body_row;
        if spot.action_id == ACTION_QUOTE_CHIP {
            if let Some((q_chip_id, q_text)) = decode_copy_chip_payload(&spot.payload) {
                let is_copied = copied_chip.as_deref() == Some(q_chip_id.as_str());
                let glyph = if is_copied { COPIED_CHIP } else { COPY_CHIP };
                let chip_style = if is_copied {
                    theme.fg(ThemeToken::Success)
                } else {
                    theme.fg(ThemeToken::Muted)
                };
                if is_closed_frame {
                    if let Some((target_line, col_start, col_end)) = place_closed_frame_quote_chip(
                        &mut frame_lines,
                        line_idx,
                        body_row_end,
                        inner_w,
                        body_col_offset,
                        inner_pad_x,
                        ascii,
                        glyph,
                        chip_style,
                    ) {
                        spots.push(make_copy_chip_spot(
                            target_line,
                            col_start,
                            col_end,
                            &q_chip_id,
                            &q_text,
                        ));
                    }
                } else if !(rail_open && inner_pad_x == 0)
                    && let Some(line) = frame_lines.get_mut(line_idx)
                    && splice_rail_quote_chip(line, inner_pad_x, glyph, chip_style)
                {
                    let chip_w = UnicodeWidthStr::width(glyph);
                    spots.push(make_copy_chip_spot(
                        line_idx,
                        pad + inner_pad_x,
                        pad + inner_pad_x + chip_w,
                        &q_chip_id,
                        &q_text,
                    ));
                }
            }
        } else {
            let mut shifted = spot;
            shifted.line = line_idx;
            shifted.col_start += body_col_offset;
            shifted.col_end += body_col_offset;
            spots.push(shifted);
        }
    }

    if rail_open && !ascii {
        join_top_rail_corner(&mut frame_lines, border_style);
        if !is_closed_frame {
            let last_idx = frame_lines.len().saturating_sub(1);
            for line in frame_lines.iter_mut().take(last_idx).skip(1) {
                paint_rail_side_cell(line, pad, border_style);
            }
            close_bottom_rail_corner(&mut frame_lines, border_style);
        }
    }

    let host_attachments = host.transform_attachments(
        rendered.host_attachments,
        opts.attachment_transform(leading_blank, Some(md_body_len)),
    );
    Some(RenderedBlock {
        transcript_index: Some(index),
        extension_index: None,
        group_key: None,
        lines: Arc::new(frame_lines),
        spots: Arc::new(spots),
        scroll_regions: Arc::new(Vec::new()),
        background_spans: Arc::new(Vec::new()),
        is_prompt_boundary: true,
        working: false,
        gap_before: None,
        host_attachments,
    })
}

fn split_closed_frame_row(
    line: &Line<'static>,
    side_str: &str,
    inner_pad_x: usize,
) -> Option<(Vec<Span<'static>>, Vec<Span<'static>>, Vec<Span<'static>>)> {
    if inner_pad_x == 0 {
        let left_idx = (0..line.spans.len()).find(|&i| line.spans[i].content == side_str)?;
        let right_idx = (left_idx + 1..line.spans.len())
            .rev()
            .find(|&i| line.spans[i].content == side_str)?;
        let left = line.spans[..=left_idx].to_vec();
        let middle = line.spans[(left_idx + 1)..right_idx].to_vec();
        let right = line.spans[right_idx..].to_vec();
        return Some((left, middle, right));
    }
    let pad_str = " ".repeat(inner_pad_x);
    let left_idx = (0..line.spans.len().saturating_sub(1))
        .find(|&i| line.spans[i].content == side_str && line.spans[i + 1].content == pad_str)?;
    let right_idx = (left_idx + 3..line.spans.len())
        .rev()
        .find(|&i| line.spans[i].content == side_str && line.spans[i - 1].content == pad_str)?;
    let left = line.spans[..=left_idx + 1].to_vec();
    let middle = line.spans[(left_idx + 2)..(right_idx - 1)].to_vec();
    let right = line.spans[(right_idx - 1)..].to_vec();
    Some((left, middle, right))
}

fn trim_trailing_space_spans(spans: &mut Vec<Span<'static>>) {
    while let Some(last) = spans.last_mut() {
        let trimmed = last.content.trim_end_matches(' ');
        if trimmed.is_empty() {
            spans.pop();
        } else {
            if trimmed.len() != last.content.len() {
                last.content = trimmed.to_string().into();
            }
            break;
        }
    }
}

fn is_closed_frame_quote_row(line: &Line<'static>, side_str: &str, inner_pad_x: usize) -> bool {
    let Some((_, middle, _)) = split_closed_frame_row(line, side_str, inner_pad_x) else {
        return false;
    };
    middle
        .iter()
        .find(|s| !s.content.is_empty())
        .is_some_and(|s| s.content.starts_with('│'))
}

#[allow(clippy::too_many_arguments)]
fn place_closed_frame_quote_chip(
    frame_lines: &mut [Line<'static>],
    quote_start: usize,
    body_end: usize,
    content_w: usize,
    body_col_offset: usize,
    inner_pad_x: usize,
    ascii: bool,
    glyph: &str,
    chip_style: Style,
) -> Option<(usize, usize, usize)> {
    if quote_start >= body_end || quote_start >= frame_lines.len() {
        return None;
    }
    let side_str = if ascii { "|" } else { "│" };
    let chip_w = UnicodeWidthStr::width(glyph);
    let needed = 1 + chip_w;
    if chip_w == 0 || content_w < needed + 3 {
        return None;
    }

    let limit = body_end.min(frame_lines.len());
    let mut quote_end = quote_start + 1;
    while quote_end < limit
        && is_closed_frame_quote_row(&frame_lines[quote_end], side_str, inner_pad_x)
    {
        quote_end += 1;
    }

    let try_place_on = |line: &mut Line<'static>, allow_clip: bool| -> Option<(usize, usize)> {
        let (left, mut body, right) = split_closed_frame_row(line, side_str, inner_pad_x)?;
        trim_trailing_space_spans(&mut body);
        let mut used_w = spans_width(&body);
        if used_w + needed > content_w {
            if !allow_clip {
                return None;
            }
            body = clip_spans_to_width(body, content_w - needed, ascii);
            trim_trailing_space_spans(&mut body);
            used_w = spans_width(&body);
            if used_w + needed > content_w {
                return None;
            }
        }
        let col_start = body_col_offset + used_w + 1;
        let col_end = col_start + chip_w;
        let fill = content_w.saturating_sub(used_w + needed);
        let mut spans = Vec::with_capacity(left.len() + body.len() + right.len() + 3);
        spans.extend(left);
        spans.extend(body);
        spans.push(Span::raw(" "));
        spans.push(Span::styled(glyph.to_string(), chip_style));
        if fill > 0 {
            spans.push(Span::raw(" ".repeat(fill)));
        }
        spans.extend(right);
        *line = Line::from(spans);
        Some((col_start, col_end))
    };

    if let Some((col_start, col_end)) = try_place_on(&mut frame_lines[quote_start], false) {
        return Some((quote_start, col_start, col_end));
    }
    for row in ((quote_start + 1)..quote_end).rev() {
        if let Some((col_start, col_end)) = try_place_on(&mut frame_lines[row], false) {
            return Some((row, col_start, col_end));
        }
    }
    try_place_on(&mut frame_lines[quote_start], true)
        .map(|(col_start, col_end)| (quote_start, col_start, col_end))
}

fn splice_rail_quote_chip(
    line: &mut Line<'static>,
    inner_pad_x: usize,
    glyph: &str,
    chip_style: Style,
) -> bool {
    let lead_spaces = " ".repeat(1 + inner_pad_x);
    for idx in 0..line.spans.len() {
        if line.spans[idx].content == lead_spaces {
            if inner_pad_x == 0 {
                line.spans[idx] = Span::styled(glyph.to_string(), chip_style);
            } else {
                line.spans[idx] = Span::raw(" ".repeat(inner_pad_x));
                line.spans
                    .insert(idx + 1, Span::styled(glyph.to_string(), chip_style));
            }
            return true;
        }
    }
    false
}

pub(super) fn splice_padded_quote_chip(
    line: &mut Line<'static>,
    pad: usize,
    glyph: &str,
    chip_style: Style,
) -> bool {
    if pad == 0 {
        return false;
    }
    if let Some(first) = line.spans.first_mut()
        && first.content.len() >= pad
        && first.content.bytes().take(pad).all(|b| b == b' ')
    {
        let rest = first.content[pad..].to_string();
        let orig_style = first.style;
        let mut prefix = Vec::new();
        if pad > 1 {
            prefix.push(Span::raw(" ".repeat(pad - 1)));
        }
        prefix.push(Span::styled(glyph.to_string(), chip_style));
        if !rest.is_empty() {
            prefix.push(Span::styled(rest, orig_style));
        }
        let tail = line.spans.split_off(1);
        line.spans = prefix;
        line.spans.extend(tail);
        return true;
    }
    false
}

fn paint_rail_side_cell(line: &mut Line<'static>, pad: usize, border_style: Style) {
    let mut col = 0usize;
    for idx in 0..line.spans.len() {
        let w = UnicodeWidthStr::width(line.spans[idx].content.as_ref());
        if col == pad && line.spans[idx].content.starts_with(' ') {
            let rest = line.spans[idx].content[1..].to_string();
            let orig_style = line.spans[idx].style;
            line.spans[idx] = Span::styled("│", border_style);
            if !rest.is_empty() {
                line.spans.insert(idx + 1, Span::styled(rest, orig_style));
            }
            return;
        }
        col += w;
    }
}

/// Renders anchored sub-agent delegate notice rows directly under their launching tool call.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_anchored_notice_rows(
    ui_state: &TidyUiState,
    cfg: &TidyConfig,
    notices: &[AnchoredDelegateNotice],
    only_failures: bool,
    row_prefix: &str,
    pad_col: usize,
    width: usize,
    env: &TuiLayoutEnv<'_>,
    host: &dyn TuiHost,
) -> (
    Vec<Line<'static>>,
    Vec<TuiSpot>,
    Option<Arc<dyn Any + Send + Sync>>,
) {
    let theme = host.theme();
    let ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only();
    let icons = cfg.icons && !ascii;
    let mut lines = Vec::new();
    let mut spots = Vec::new();
    let mut attachment_parts: Vec<Arc<dyn Any + Send + Sync>> = Vec::new();
    let prefix_w = UnicodeWidthStr::width(row_prefix);
    let room = width.saturating_sub(prefix_w + 4).max(8);

    for notice in notices {
        let label = notice_label(DELEGATE_NOTICE_TYPE, &notice.entry);
        let tone = label.as_ref().and_then(|l| l.tone);
        if only_failures && tone != Some(NoticeTone::Error) {
            continue;
        }
        let open = ui_state
            .runtime
            .read()
            .ok()
            .is_some_and(|rt| rt.turn_store.open_notices.contains(&notice.key));
        let arrow = if open {
            if ascii { "v" } else { "▾" }
        } else if ascii {
            ">"
        } else {
            "▸"
        };
        let (glyph, tone_style) = match tone {
            Some(NoticeTone::Error) => (if ascii { "x" } else { "✗" }, theme.fg(ThemeToken::Error)),
            Some(NoticeTone::Warning) => {
                (if ascii { "!" } else { "⊘" }, theme.fg(ThemeToken::Warning))
            }
            Some(NoticeTone::Success) => {
                (if ascii { "+" } else { "✓" }, theme.fg(ThemeToken::Success))
            }
            _ => (if ascii { "-" } else { "·" }, theme.fg(ThemeToken::Muted)),
        };

        let mut head = vec![
            Span::raw(row_prefix.to_string()),
            Span::styled(format!("{arrow} "), theme.fg(ThemeToken::Accent)),
            Span::styled(format!("{glyph} "), tone_style),
        ];
        if icons {
            head.push(Span::styled(format!("{DELEGATE_AGENT_ICON} "), tone_style));
        }
        if let Some(ref lbl) = label {
            if let Some(ref name) = lbl.name {
                head.push(Span::styled(name.clone(), theme.fg(ThemeToken::Text)));
                if lbl.status.is_some() {
                    head.push(Span::raw(" "));
                }
            }
            if let Some(ref st) = lbl.status {
                head.push(Span::styled(st.clone(), tone_style));
            }
        } else {
            head.push(Span::styled("sub-agent", theme.fg(ThemeToken::Muted)));
        }

        let row_idx = lines.len();
        let line = Line::from(clip_spans_to_width(head, width, ascii));
        lines.push(line);
        spots.push(make_spot(
            row_idx,
            pad_col,
            width.max(pad_col + 1),
            ACTION_NOTICE_ROW,
            notice.key.clone(),
            TuiHoverBand::FullLine,
        ));

        if open {
            let body_text = match label.as_ref() {
                Some(lbl) => {
                    notice_body_text(DELEGATE_NOTICE_TYPE, &notice.entry, &notice.fallback, lbl)
                }
                None => notice_text(&notice.entry, &notice.fallback),
            };
            let rendered = host.render_markdown(
                body_text.trim(),
                MarkdownOpts {
                    width: Some(room),
                    padding_x: 0,
                    padding_y: 0,
                    code_block_indent: env.code_block_indent,
                    default_style: Some(theme.fg(ThemeToken::CustomMessageText)),
                    hyperlinks: false,
                    streaming: false,
                    allow_mermaid: false,
                    show_images: false,
                    chip_prefix: None,
                    run_middleware: false,
                },
            );
            let body_start = lines.len();
            let (trimmed_body, leading_blank) = trim_blank_line_edges_with_offset(rendered.lines);
            let body_len = trimmed_body.len();
            let col_offset = prefix_w + 4;
            if let Some(att) = host.transform_attachments(
                rendered.host_attachments,
                AttachmentTransform {
                    skip_rows: leading_blank,
                    max_rows: Some(body_len),
                    max_cols: Some(width.saturating_sub(col_offset)),
                    row_offset: body_start,
                    col_offset,
                },
            ) {
                attachment_parts.push(att);
            }
            for body_line in trimmed_body {
                let mut row = Vec::with_capacity(body_line.spans.len() + 1);
                row.push(Span::raw(format!("{row_prefix}    ")));
                row.extend(body_line.spans);
                lines.push(Line::from(clip_spans_to_width(row, width, ascii)));
            }
        }
    }

    (lines, spots, host.merge_attachments(attachment_parts))
}

// ─────────────────────────────────────────────────────────────────────────────
// TidyTranscriptMiddleware — owns the full tidy transcript layout & events
// ─────────────────────────────────────────────────────────────────────────────
