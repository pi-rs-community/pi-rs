//! Shared Ratatui frame, horizontal rule, vertical rhythm, and interactive hit-spot primitives
//! matching `Andy8647/pi-tidy` (`draw/frame-draw.ts`, `draw/rhythm.ts`, `draw/copy-chip.ts`).

use pi_core::PluginId;
use pi_plugin::ratatui::style::{Modifier, Style};
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{
    AttachmentTransform, ThemeToken, TuiCursor, TuiHoverBand, TuiLayoutEnv, TuiSpot, TuiSpotHover,
    TuiTheme,
};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::config::{TidyAlign, TidyHeaderStyle, TidyStyle};
use crate::icons::chip_labels;

/// Owner ID attached to every [`TuiSpot`] emitted by `pi-plugin-tidy`.
pub(crate) const TIDY_PLUGIN_ID: &str = "tidy";

pub(crate) const ACTION_COPY_CHIP: &str = "copy_chip";
pub(crate) const ACTION_QUOTE_CHIP: &str = "quote_chip";
pub(crate) const ACTION_TURN_HEADER: &str = "turn_header";
pub(crate) const ACTION_GROUP_HEADER: &str = "group_header";
pub(crate) const ACTION_GROUP_TOOL_ROW: &str = "group_tool_row";
pub(crate) const ACTION_GROUP_THOUGHT_ROW: &str = "group_thought_row";
pub(crate) const ACTION_NESTED_FOLD_ROW: &str = "nested_fold_row";
pub(crate) const ACTION_NOTICE_ROW: &str = "notice_row";
pub(crate) const ACTION_SKILL_TOGGLE: &str = "skill_toggle";

/// Blank rows between parts of one run (prompt -> work -> reply).
pub(crate) const GAP_PART: usize = 1;
/// Blank rows between separate runs / turns.
pub(crate) const GAP_RUN: usize = 2;
/// Inner top/bottom padding rows for a closed (`frame`) final reply box.
pub(crate) const FRAME_PADDING_Y: usize = 1;

pub(crate) fn tidy_owner() -> PluginId {
    PluginId::new(TIDY_PLUGIN_ID)
}

pub(crate) fn encode_copy_chip_payload(chip_id: &str, text: &str) -> String {
    serde_json::json!({ "id": chip_id, "text": text }).to_string()
}

pub(crate) fn decode_copy_chip_payload(payload: &str) -> Option<(String, String)> {
    let value: serde_json::Value = serde_json::from_str(payload).ok()?;
    let id = value.get("id")?.as_str()?.to_string();
    let text = value.get("text")?.as_str()?.to_string();
    Some((id, text))
}

pub(crate) fn make_spot(
    line: usize,
    col_start: usize,
    col_end: usize,
    action_id: &str,
    payload: String,
    hover_band: TuiHoverBand,
) -> TuiSpot {
    let mut hover = TuiSpotHover::band(hover_band);
    if hover_band == TuiHoverBand::FullLine {
        hover = hover.with_glyph_swap("▸", "▶").with_glyph_swap("▾", "▼");
    }
    TuiSpot {
        line,
        col_start,
        col_end,
        owner: tidy_owner(),
        action_id: action_id.to_string(),
        payload,
        cursor: TuiCursor::Pointer,
        hover,
    }
}

pub(crate) fn make_copy_chip_spot(
    line: usize,
    col_start: usize,
    col_end: usize,
    chip_id: &str,
    text: &str,
) -> TuiSpot {
    TuiSpot {
        line,
        col_start,
        col_end,
        owner: tidy_owner(),
        action_id: ACTION_COPY_CHIP.to_string(),
        payload: encode_copy_chip_payload(chip_id, text),
        cursor: TuiCursor::Pointer,
        hover: TuiSpotHover::band(TuiHoverBand::SpanRange)
            .with_fg(ThemeToken::Accent)
            .skip_fg_if(ThemeToken::Success)
            .with_modifiers(Modifier::BOLD),
    }
}

/// Horizontal inset inside a Tidy card's side walls (`1` for `│ text │`, `0` for `│text│`).
///
/// Maps the host's `outputPad` (`0` or `1`) symmetrically to inner horizontal card padding while
/// keeping outer card edges flush with the transcript content width.
pub(crate) fn tidy_inner_pad_x(env: &TuiLayoutEnv<'_>) -> usize {
    env.pad.min(1)
}

/// Total horizontal chrome width consumed by a Tidy frame's left/right walls and symmetric inner
/// padding (`2 + 2 * inner_pad_x`).
pub(crate) fn tidy_frame_chrome_width(inner_pad_x: usize) -> usize {
    2usize.saturating_add(inner_pad_x.saturating_mul(2))
}

/// Parameters controlling [`render_tidy_frame_lines`].
pub(crate) struct TidyFrameOptions {
    /// `true` for TS `"rail"` (horizontal top/bottom rules, open sides); `false` for `"frame"` (`╭─╮│╰─╯`).
    pub(crate) open: bool,
    /// Outer frame width in display cells (excluding outer `pad`).
    pub(crate) width: usize,
    /// Left transcript padding in display cells.
    pub(crate) pad: usize,
    /// Symmetric horizontal padding inside each side border/inset (`1` for `│ text │`, `0` for `│text│`).
    pub(crate) inner_pad_x: usize,
    /// Full viewport width inside `pad` (used when `align == Right` and `width < total_width`).
    pub(crate) total_width: usize,
    /// Left or right alignment of the box and its top-border label.
    pub(crate) align: TidyAlign,
    /// Number of horizontal rule cells preceding the title (`1` for `inline`, `2` for `split`).
    pub(crate) lead: usize,
    /// Border/rule foreground style.
    pub(crate) border_style: Style,
    /// Styled spans placed into the top border label.
    pub(crate) title_spans: Vec<Span<'static>>,
    /// Optional right-aligned styled spans placed into the bottom border (e.g. scroll range).
    pub(crate) bottom_label: Option<Vec<Span<'static>>>,
    /// Optional `(chip_id, payload)` appended as a clickable copy chip at the end of the top label.
    pub(crate) copy_chip: Option<(String, String)>,
    /// Whether Nerd Font glyphs are active (otherwise ASCII/word fallback).
    pub(crate) icons: bool,
    /// Pure ASCII chrome fallback (`+`, `-`, `|`).
    pub(crate) ascii: bool,
    /// Optional blank rows inserted inside the top of the frame (`FRAME_PADDING_Y = 1` for closed replies).
    pub(crate) padding_top: usize,
    /// Optional blank rows inserted inside the bottom of the frame (`FRAME_PADDING_Y = 1` for final replies).
    pub(crate) padding_bottom: usize,
    /// Whether to apply a `copied` flash label for `copy_chip` right now.
    pub(crate) chip_copied: bool,
}

impl TidyFrameOptions {
    pub(crate) fn new(style: TidyStyle, width: usize, pad: usize, border_style: Style) -> Self {
        Self {
            open: style == TidyStyle::Rail,
            width,
            pad,
            inner_pad_x: 1,
            total_width: width,
            align: TidyAlign::Left,
            lead: 1,
            border_style,
            title_spans: Vec::new(),
            bottom_label: None,
            copy_chip: None,
            icons: true,
            ascii: false,
            padding_top: 0,
            padding_bottom: 0,
            chip_copied: false,
        }
    }

    /// Inner body display width before right-border padding (`outer_w - 2 - 2 * inner_pad_x`).
    pub(crate) fn body_content_width(&self) -> usize {
        let chrome = tidy_frame_chrome_width(self.inner_pad_x);
        self.width.max(4).saturating_sub(chrome).max(1)
    }

    /// Row index where the first body line starts inside the rendered frame.
    pub(crate) fn body_row_offset(&self) -> usize {
        1 + self.padding_top
    }

    /// Column index where the first cell of each body line starts inside the rendered frame.
    pub(crate) fn body_col_offset(&self) -> usize {
        let outer_w = self.width.max(4);
        let right_shift = match self.align {
            TidyAlign::Right => self.total_width.saturating_sub(outer_w),
            TidyAlign::Left => 0,
        };
        self.pad
            .saturating_add(right_shift)
            .saturating_add(1)
            .saturating_add(self.inner_pad_x)
    }

    /// Builds the [`AttachmentTransform`] matching [`render_tidy_frame_lines`].
    pub(crate) fn attachment_transform(
        &self,
        skip_rows: usize,
        max_rows: Option<usize>,
    ) -> AttachmentTransform {
        AttachmentTransform {
            skip_rows,
            max_rows,
            max_cols: Some(self.body_content_width()),
            row_offset: self.body_row_offset(),
            col_offset: self.body_col_offset(),
        }
    }
}

/// Computes display width of a span slice.
pub(crate) fn spans_width(spans: &[Span<'_>]) -> usize {
    spans
        .iter()
        .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
        .sum()
}

/// Computes display width of a Ratatui [`Line`].
pub(crate) fn line_width(line: &Line<'_>) -> usize {
    spans_width(&line.spans)
}

/// Returns true if a line contains only whitespace characters.
pub(crate) fn is_blank_line(line: &Line<'_>) -> bool {
    line.spans.iter().all(|s| s.content.trim().is_empty())
}

/// Drops leading and trailing blank lines without mutating interior blank lines,
/// returning `(trimmed_lines, leading_blank_count)`.
pub(crate) fn trim_blank_line_edges_with_offset(
    mut lines: Vec<Line<'static>>,
) -> (Vec<Line<'static>>, usize) {
    let start = lines
        .iter()
        .position(|line| !is_blank_line(line))
        .unwrap_or(lines.len());
    let end = lines
        .iter()
        .rposition(|line| !is_blank_line(line))
        .map_or(start, |idx| idx + 1);
    let trimmed = if start == 0 && end == lines.len() {
        lines
    } else {
        lines.drain(start..end).collect()
    };
    (trimmed, start)
}

/// Drops leading and trailing blank lines without mutating interior blank lines.
pub(crate) fn trim_blank_line_edges(lines: Vec<Line<'static>>) -> Vec<Line<'static>> {
    trim_blank_line_edges_with_offset(lines).0
}

/// Clips a styled span sequence to at most `max_width` display cells, appending `…` when truncated.
pub(crate) fn clip_spans_to_width(
    spans: Vec<Span<'static>>,
    max_width: usize,
    ascii: bool,
) -> Vec<Span<'static>> {
    if max_width == 0 {
        return Vec::new();
    }
    if spans_width(&spans) <= max_width {
        return spans;
    }
    let ellipsis = if ascii { "..." } else { "…" };
    let ellipsis_w = UnicodeWidthStr::width(ellipsis);
    if max_width <= ellipsis_w {
        return vec![Span::raw(
            ellipsis.chars().take(max_width).collect::<String>(),
        )];
    }
    let budget = max_width - ellipsis_w;
    let mut used = 0usize;
    let mut out = Vec::with_capacity(spans.len() + 1);
    let mut last_style = Style::default();
    for span in spans {
        last_style = span.style;
        let w = UnicodeWidthStr::width(span.content.as_ref());
        if used + w <= budget {
            used += w;
            out.push(span);
            continue;
        }
        let mut taken = String::new();
        for ch in span.content.chars() {
            let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
            if used + cw > budget {
                break;
            }
            used += cw;
            taken.push(ch);
        }
        if !taken.is_empty() {
            out.push(Span::styled(taken, span.style));
        }
        break;
    }
    out.push(Span::styled(ellipsis.to_string(), last_style));
    out
}

/// Wraps plain styled text lines to at most `max_width` display cells.
pub(crate) fn wrap_plain_lines(text: &str, style: Style, max_width: usize) -> Vec<Line<'static>> {
    let max_width = max_width.max(1);
    let mut out = Vec::new();
    for raw in text.split('\n') {
        if raw.is_empty() {
            out.push(Line::default());
            continue;
        }
        let mut current = String::new();
        let mut current_w = 0usize;
        for ch in raw.chars() {
            let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
            if current_w + cw > max_width && !current.is_empty() {
                out.push(Line::from(Span::styled(
                    std::mem::take(&mut current),
                    style,
                )));
                current_w = 0;
            }
            current.push(ch);
            current_w += cw;
        }
        if !current.is_empty() {
            out.push(Line::from(Span::styled(current, style)));
        }
    }
    if out.is_empty() {
        out.push(Line::default());
    }
    out
}

/// Computes the hugged outer box width matching TS `hugContent`.
///
/// Leaves room for left/right borders + symmetric `inner_pad_x` (`2 + 2 * inner_pad_x`) and
/// guarantees at least `label_width + 10` so labeled top edges always keep real dashes on both
/// sides.
pub(crate) fn hug_content_width(
    lines: &[Line<'_>],
    max_outer_width: usize,
    label_width: usize,
    inner_pad_x: usize,
) -> usize {
    let widest = lines.iter().map(line_width).max().unwrap_or(0);
    let chrome = tidy_frame_chrome_width(inner_pad_x);
    let floor = if label_width > 0 { label_width + 10 } else { 0 };
    max_outer_width.min(widest.saturating_add(chrome).max(floor).max(6))
}

/// Builds a message top-edge label (`identity` + optional `time`) respecting `inline` vs `split`.
pub(crate) fn message_header_spans(
    theme: &dyn TuiTheme,
    border_style: Style,
    identity: Vec<Span<'static>>,
    time_text: Option<&str>,
    header_style: TidyHeaderStyle,
    frame_width: usize,
) -> (Vec<Span<'static>>, usize) {
    let time_span = time_text.filter(|t| !t.is_empty()).map(|t| {
        Span::styled(
            t.to_string(),
            theme.fg(ThemeToken::Dim).add_modifier(Modifier::ITALIC),
        )
    });

    let build_inline = |mut spans: Vec<Span<'static>>, time: Option<Span<'static>>| {
        if let Some(t) = time {
            if !spans.is_empty() {
                spans.push(Span::raw(" "));
            }
            spans.push(t);
        }
        (spans, 1usize)
    };

    if header_style != TidyHeaderStyle::Split {
        return build_inline(identity, time_span);
    }

    let mut split_spans = identity.clone();
    if let Some(t) = time_span.clone() {
        if !split_spans.is_empty() {
            split_spans.push(Span::raw(" "));
            split_spans.push(Span::styled("──", border_style));
            split_spans.push(Span::raw(" "));
        }
        split_spans.push(t);
    }
    if spans_width(&split_spans).saturating_add(8) <= frame_width {
        (split_spans, 2)
    } else {
        build_inline(identity, time_span)
    }
}

/// Renders a tidy `"rail"` (top/bottom horizontal rules, open sides) or `"frame"` (rounded transparent
/// box) around `body_lines`, recording any interactive copy-chip hit-spot on row 0.
pub(crate) fn render_tidy_frame_lines(
    body_lines: Vec<Line<'static>>,
    opts: &TidyFrameOptions,
    theme: &dyn TuiTheme,
) -> (Vec<Line<'static>>, Vec<TuiSpot>) {
    let outer_w = opts.width.max(4);
    let inner_w = outer_w.saturating_sub(2).max(2);
    let pad_x = opts.inner_pad_x;
    let content_w = inner_w.saturating_sub(pad_x.saturating_mul(2)).max(1);
    let right_shift = match opts.align {
        TidyAlign::Right => opts.total_width.saturating_sub(outer_w),
        TidyAlign::Left => 0,
    };
    let left_col = opts.pad.saturating_add(right_shift);
    let prefix_str = " ".repeat(left_col);

    let (tl, tr, bl, br, horiz, side_str) = if opts.ascii {
        if opts.open {
            ("-", "-", "-", "-", "-", " ")
        } else {
            ("+", "+", "+", "+", "-", "|")
        }
    } else if opts.open {
        ("─", "─", "─", "─", "─", " ")
    } else {
        ("╭", "╮", "╰", "╯", "─", "│")
    };

    let mut spots = Vec::new();
    let mut label_spans = opts.title_spans.clone();

    let chip_meta = opts.copy_chip.as_ref().map(|(chip_id, payload)| {
        let (copy_lbl, copied_lbl) = chip_labels(opts.icons && !opts.ascii);
        let text = if opts.chip_copied {
            copied_lbl
        } else {
            copy_lbl
        };
        let chip_style = if opts.chip_copied {
            theme.fg(ThemeToken::Success)
        } else {
            theme.fg(ThemeToken::Dim)
        };
        (
            chip_id.clone(),
            payload.clone(),
            text.to_string(),
            chip_style,
        )
    });

    // Ensure title + chip fits inside top border (`inner_w - 2 - lead - label_w >= 1`).
    let lead = opts.lead.max(1);
    let max_label_w = inner_w.saturating_sub(lead + 3);
    let chip_w = chip_meta
        .as_ref()
        .map_or(0, |(_, _, txt, _)| UnicodeWidthStr::width(txt.as_str()));
    let sep_w = usize::from(!label_spans.is_empty() && chip_w > 0);
    if max_label_w > 0 && spans_width(&label_spans) + sep_w + chip_w > max_label_w {
        let title_budget = max_label_w.saturating_sub(sep_w + chip_w);
        if title_budget > 0 {
            label_spans = clip_spans_to_width(label_spans, title_budget, opts.ascii);
        } else {
            label_spans.clear();
        }
    }

    let mut combined_label = label_spans;
    let chip_offset_in_label = if let Some((_, _, ref chip_text, chip_style)) = chip_meta {
        if !combined_label.is_empty() {
            combined_label.push(Span::raw(" "));
        }
        let offset = spans_width(&combined_label);
        combined_label.push(Span::styled(chip_text.clone(), chip_style));
        Some(offset)
    } else {
        None
    };

    let label_w = spans_width(&combined_label);
    let top_line = if !combined_label.is_empty() && inner_w >= lead + label_w + 3 {
        let rest = inner_w - 2 - lead - label_w;
        let start_rule = horiz.repeat(lead);
        let rest_rule = horiz.repeat(rest);
        let mut row = Vec::with_capacity(combined_label.len() + 4);
        if !prefix_str.is_empty() {
            row.push(Span::raw(prefix_str.clone()));
        }
        let label_start_col = match opts.align {
            TidyAlign::Right => {
                row.push(Span::styled(format!("{tl}{rest_rule} "), opts.border_style));
                let start_col = left_col + 1 + rest + 1;
                row.extend(combined_label);
                row.push(Span::styled(
                    format!(" {start_rule}{tr}"),
                    opts.border_style,
                ));
                start_col
            }
            TidyAlign::Left => {
                row.push(Span::styled(
                    format!("{tl}{start_rule} "),
                    opts.border_style,
                ));
                let start_col = left_col + 1 + lead + 1;
                row.extend(combined_label);
                row.push(Span::styled(format!(" {rest_rule}{tr}"), opts.border_style));
                start_col
            }
        };
        if let (Some((chip_id, payload, _, _)), Some(offset)) = (chip_meta, chip_offset_in_label) {
            let col_start = label_start_col + offset;
            spots.push(make_copy_chip_spot(
                0,
                col_start,
                col_start + chip_w,
                &chip_id,
                &payload,
            ));
        }
        Line::from(row)
    } else {
        let mut row = Vec::with_capacity(2);
        if !prefix_str.is_empty() {
            row.push(Span::raw(prefix_str.clone()));
        }
        row.push(Span::styled(
            format!("{tl}{}{tr}", horiz.repeat(inner_w)),
            opts.border_style,
        ));
        Line::from(row)
    };

    let mut out = Vec::with_capacity(body_lines.len() + 2 + opts.padding_top + opts.padding_bottom);
    out.push(top_line);

    let make_empty_body_row = || {
        let mut row = Vec::with_capacity(4);
        if !prefix_str.is_empty() {
            row.push(Span::raw(prefix_str.clone()));
        }
        if opts.open {
            row.push(Span::raw(format!(" {} ", " ".repeat(inner_w))));
        } else {
            row.push(Span::styled(side_str, opts.border_style));
            row.push(Span::raw(" ".repeat(inner_w)));
            row.push(Span::styled(side_str, opts.border_style));
        }
        Line::from(row)
    };

    for _ in 0..opts.padding_top {
        out.push(make_empty_body_row());
    }

    for line in body_lines {
        let clipped = if line_width(&line) > content_w {
            clip_spans_to_width(line.spans, content_w, opts.ascii)
        } else {
            line.spans
        };
        let used = spans_width(&clipped);
        let fill = content_w.saturating_sub(used);
        let mut row = Vec::with_capacity(clipped.len() + 6);
        if !prefix_str.is_empty() {
            row.push(Span::raw(prefix_str.clone()));
        }
        if opts.open {
            let side_pad = " ".repeat(1 + pad_x);
            row.push(Span::raw(side_pad.clone()));
            row.extend(clipped);
            if fill > 0 {
                row.push(Span::raw(" ".repeat(fill)));
            }
            row.push(Span::raw(side_pad));
        } else {
            row.push(Span::styled(side_str, opts.border_style));
            if pad_x > 0 {
                row.push(Span::raw(" ".repeat(pad_x)));
            }
            row.extend(clipped);
            if fill > 0 {
                row.push(Span::raw(" ".repeat(fill)));
            }
            if pad_x > 0 {
                row.push(Span::raw(" ".repeat(pad_x)));
            }
            row.push(Span::styled(side_str, opts.border_style));
        }
        out.push(Line::from(row));
    }

    for _ in 0..opts.padding_bottom {
        out.push(make_empty_body_row());
    }

    let mut bottom = Vec::with_capacity(5);
    if !prefix_str.is_empty() {
        bottom.push(Span::raw(prefix_str));
    }
    if let Some(label_spans) = opts.bottom_label.as_ref().filter(|s| !s.is_empty()) {
        let label_w = spans_width(label_spans);
        let tail = 2usize.min(inner_w.saturating_sub(label_w + 3));
        if tail >= 1 && inner_w >= label_w + tail + 3 {
            let left_rule = inner_w - label_w - tail - 2;
            bottom.push(Span::styled(
                format!("{bl}{} ", horiz.repeat(left_rule)),
                opts.border_style,
            ));
            bottom.extend(label_spans.iter().cloned());
            bottom.push(Span::styled(
                format!(" {}{br}", horiz.repeat(tail)),
                opts.border_style,
            ));
        } else {
            bottom.push(Span::styled(
                format!("{bl}{}{br}", horiz.repeat(inner_w)),
                opts.border_style,
            ));
        }
    } else {
        bottom.push(Span::styled(
            format!("{bl}{}{br}", horiz.repeat(inner_w)),
            opts.border_style,
        ));
    }
    out.push(Line::from(bottom));

    (out, spots)
}

/// Joins an open vertical rail cleanly onto a closed framed box's top and/or bottom corners
/// (`╭`/`╰` -> `├`), preserving the box's original border style.
///
/// Open-sided `rail` boxes (`──`) have no left vertical wall to continue into, so their rules are
/// left untouched (matching `Andy8647/pi-tidy` `joinBoxCorners`).
pub(crate) fn join_box_corners(lines: &mut [Line<'static>], above: bool, below: bool) {
    if lines.is_empty() || (!above && !below) {
        return;
    }
    if above {
        replace_first_non_space_char(
            &mut lines[0],
            |ch| match ch {
                '╭' => Some('├'),
                _ => None,
            },
            None,
        );
    }
    if below && lines.len() >= 2 {
        let last = lines.len() - 1;
        replace_first_non_space_char(
            &mut lines[last],
            |ch| match ch {
                '╰' => Some('├'),
                _ => None,
            },
            None,
        );
    }
}

/// Joins an open turn rail into the top edge of a final reply (`╭` or `─` -> `├`).
pub(crate) fn join_top_rail_corner(lines: &mut [Line<'static>], rail_style: Style) {
    if let Some(first) = lines.first_mut() {
        replace_first_non_space_char(
            first,
            |ch| match ch {
                '╭' | '─' => Some('├'),
                _ => None,
            },
            Some(rail_style),
        );
    }
}

/// Closes an open vertical rail cleanly into the bottom edge of a ruled final reply (`'─'` -> `'╰'`).
pub(crate) fn close_bottom_rail_corner(lines: &mut [Line<'static>], rail_style: Style) {
    if let Some(last) = lines.last_mut() {
        replace_first_non_space_char(
            last,
            |ch| match ch {
                '─' => Some('╰'),
                _ => None,
            },
            Some(rail_style),
        );
    }
}

fn replace_first_non_space_char(
    line: &mut Line<'static>,
    map: impl Fn(char) -> Option<char>,
    style: Option<Style>,
) {
    for idx in 0..line.spans.len() {
        let text = line.spans[idx].content.as_ref();
        if let Some((byte_idx, ch)) = text.char_indices().find(|&(_, c)| c != ' ') {
            let Some(replacement) = map(ch) else {
                return;
            };
            let orig_style = line.spans[idx].style;
            let replacement_style = style.unwrap_or(orig_style);
            let prefix = text[..byte_idx].to_string();
            let suffix = text[byte_idx + ch.len_utf8()..].to_string();
            let mut new_spans = Vec::with_capacity(line.spans.len() + 2);
            new_spans.extend(line.spans[..idx].iter().cloned());
            if !prefix.is_empty() {
                new_spans.push(Span::styled(prefix, orig_style));
            }
            new_spans.push(Span::styled(replacement.to_string(), replacement_style));
            if !suffix.is_empty() {
                new_spans.push(Span::styled(suffix, orig_style));
            }
            new_spans.extend(line.spans[idx + 1..].iter().cloned());
            line.spans = new_spans;
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_plugin::ratatui::DefaultTuiTheme;

    #[test]
    fn renders_rail_and_frame_with_matching_column_alignment_and_copy_chip() {
        let theme = DefaultTuiTheme::default();
        let body = vec![Line::from("hello world")];

        let mut rail_opts =
            TidyFrameOptions::new(TidyStyle::Rail, 30, 2, theme.fg(ThemeToken::Border));
        rail_opts.title_spans = vec![Span::raw("bash")];
        rail_opts.copy_chip = Some(("c1".into(), "hello world".into()));
        rail_opts.icons = false;
        let (rail_lines, rail_spots) = render_tidy_frame_lines(body.clone(), &rail_opts, &theme);

        let mut frame_opts =
            TidyFrameOptions::new(TidyStyle::Frame, 30, 2, theme.fg(ThemeToken::Border));
        frame_opts.title_spans = vec![Span::raw("bash")];
        frame_opts.copy_chip = Some(("c1".into(), "hello world".into()));
        frame_opts.icons = false;
        let (frame_lines, frame_spots) = render_tidy_frame_lines(body, &frame_opts, &theme);

        let rail_top: String = rail_lines[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        let frame_top: String = frame_lines[0]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        assert!(rail_top.starts_with("  ── bash copy ─"));
        assert!(frame_top.starts_with("  ╭─ bash copy ─"));
        assert!(frame_top.ends_with('╮'));
        assert_eq!(rail_spots, frame_spots);
        assert_eq!(rail_spots[0].col_start, 2 + 1 + 1 + 1 + 5);
        assert_eq!(rail_spots[0].col_end, rail_spots[0].col_start + 4);
    }

    #[test]
    fn split_message_header_falls_back_to_inline_when_narrow() {
        let theme = DefaultTuiTheme::default();
        let border = theme.fg(ThemeToken::Border);
        let (wide_spans, wide_lead) = message_header_spans(
            &theme,
            border,
            vec![Span::raw("claude-sonnet")],
            Some("14:22"),
            TidyHeaderStyle::Split,
            60,
        );
        assert_eq!(wide_lead, 2);
        let wide_text: String = wide_spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(wide_text, "claude-sonnet ── 14:22");

        let (narrow_spans, narrow_lead) = message_header_spans(
            &theme,
            border,
            vec![Span::raw("claude-sonnet")],
            Some("14:22"),
            TidyHeaderStyle::Split,
            24,
        );
        assert_eq!(narrow_lead, 1);
        let narrow_text: String = narrow_spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(narrow_text, "claude-sonnet 14:22");
    }

    #[test]
    fn join_box_corners_connects_rail_to_framed_boxes_only() {
        let theme = DefaultTuiTheme::default();
        let style = theme.fg(ThemeToken::SyntaxVariable);
        let mut framed = vec![
            Line::from(vec![Span::raw("  "), Span::styled("╭─ edit ─╮", style)]),
            Line::from(vec![Span::raw("  "), Span::styled("│ diff   │", style)]),
            Line::from(vec![Span::raw("  "), Span::styled("╰────────╯", style)]),
        ];
        join_box_corners(&mut framed, true, true);
        let top: String = framed[0].spans.iter().map(|s| s.content.as_ref()).collect();
        let bot: String = framed[2].spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(top.starts_with("  ├─"));
        assert!(bot.starts_with("  ├─"));
        assert_eq!(framed[0].spans[1].style, style);
        assert_eq!(framed[2].spans[1].style, style);

        // Rail-style boxes have no left vertical wall, so `join_box_corners` leaves them untouched.
        let mut rail = vec![
            Line::from(vec![Span::raw("  "), Span::styled("── edit ──", style)]),
            Line::from(vec![Span::raw("  "), Span::raw("  diff    ")]),
            Line::from(vec![Span::raw("  "), Span::styled("──────────", style)]),
        ];
        join_box_corners(&mut rail, true, true);
        let rail_top: String = rail[0].spans.iter().map(|s| s.content.as_ref()).collect();
        let rail_bot: String = rail[2].spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(rail_top, "  ── edit ──");
        assert_eq!(rail_bot, "  ──────────");

        // Final replies explicitly join the open-turn rail into both framed and ruled top edges.
        let reply_style = theme.fg(ThemeToken::Border);
        join_top_rail_corner(&mut rail, reply_style);
        let reply_top: String = rail[0].spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(reply_top, "  ├─ edit ──");
        assert_eq!(rail[0].spans[1].style, reply_style);
    }
}
