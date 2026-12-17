//! Reusable pure-`ratatui-core` chrome, windowing, filtering, and width-truncation primitives
//! shared across the host TUI and Ratatui plugins.

use std::any::Any;
use std::sync::Arc;

use ratatui_core::buffer::Buffer;
use ratatui_core::style::{Color, Style};
use ratatui_core::text::{Line, Span};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::{
    AttachmentTransform, RenderedView, ScrollClipMeta, ScrollClippedView, ThemeToken,
    TuiScrollRegion, TuiTheme,
};

/// Canonical LaTeX display-math environments wrapped into `$$...$$` by Markdown math renderers
/// and preprocessors (single source of truth across host and plugins).
pub const DISPLAY_MATH_ENVIRONMENTS: &[&str] = &[
    "align",
    "align*",
    "alignat",
    "alignat*",
    "aligned",
    "alignedat",
    "array",
    "bmatrix",
    "Bmatrix",
    "cases",
    "CD",
    "dcases",
    "drcases",
    "eqnarray",
    "eqnarray*",
    "equation",
    "equation*",
    "flalign",
    "flalign*",
    "gather",
    "gather*",
    "gathered",
    "matrix",
    "multline",
    "multline*",
    "pmatrix",
    "rcases",
    "smallmatrix",
    "split",
    "subarray",
    "vmatrix",
    "Vmatrix",
];

/// Box-drawing glyph set adapting cleanly to Unicode or ASCII-only themes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoxChars {
    pub top_left: &'static str,
    pub top_right: &'static str,
    pub bottom_left: &'static str,
    pub bottom_right: &'static str,
    pub horizontal: &'static str,
    pub vertical: &'static str,
    pub tee_left: &'static str,
    pub tee_right: &'static str,
}

impl BoxChars {
    pub const ROUNDED: Self = Self {
        top_left: "╭",
        top_right: "╮",
        bottom_left: "╰",
        bottom_right: "╯",
        horizontal: "─",
        vertical: "│",
        tee_left: "├",
        tee_right: "┤",
    };

    pub const ASCII: Self = Self {
        top_left: "+",
        top_right: "+",
        bottom_left: "+",
        bottom_right: "+",
        horizontal: "-",
        vertical: "|",
        tee_left: "+",
        tee_right: "+",
    };

    pub fn for_theme(theme: &dyn TuiTheme) -> Self {
        if theme.ascii_only() {
            Self::ASCII
        } else {
            Self::ROUNDED
        }
    }
}

/// Truncates `text` to fit within `max_width` terminal display columns, appending `…` when trimmed.
pub fn truncate_width(text: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    if UnicodeWidthStr::width(text) <= max_width {
        return text.to_string();
    }
    if max_width == 1 {
        return "…".to_string();
    }
    let limit = max_width - 1;
    let mut used = 0usize;
    let mut out = String::new();
    for ch in text.chars() {
        let w = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + w > limit {
            break;
        }
        out.push(ch);
        used += w;
    }
    out.push('…');
    out
}

/// Alias matching existing selector/transcript helper naming.
pub fn truncate_end(text: &str, max_width: usize) -> String {
    truncate_width(text, max_width)
}

/// Computes centered scroll window `(start, end)` for `total` items in `max_visible` rows.
pub fn centered_window(selected: usize, total: usize, max_visible: usize) -> (usize, usize) {
    if total == 0 || max_visible == 0 {
        return (0, 0);
    }
    let visible = max_visible.min(total);
    let start = selected
        .saturating_sub(visible / 2)
        .min(total.saturating_sub(visible));
    (start, (start + visible).min(total))
}

/// Full-width horizontal divider line styled with the given theme token.
pub fn dynamic_border_line(width: u16, token: ThemeToken, theme: &dyn TuiTheme) -> Line<'static> {
    let ch = if theme.ascii_only() { "-" } else { "─" };
    Line::from(Span::styled(
        ch.repeat(usize::from(width.max(1))),
        theme.fg(token),
    ))
}

/// Renders `  ({selected}/{total})` scroll counter when total exceeds viewport.
pub fn scroll_counter_line(selected: usize, total: usize, theme: &dyn TuiTheme) -> Line<'static> {
    Line::from(Span::styled(
        format!("  ({}/{})", selected.saturating_add(1).min(total), total),
        theme.fg(ThemeToken::Muted),
    ))
}

/// Renders component-specific keybinding hints (`Dim` key + `Muted` label, ` · ` separator).
pub fn key_hints_line(hints: &[(&str, &str)], theme: &dyn TuiTheme) -> Line<'static> {
    let dim = theme.fg(ThemeToken::Dim);
    let muted = theme.fg(ThemeToken::Muted);
    let sep = if theme.ascii_only() { " | " } else { " · " };
    let mut spans = vec![Span::raw(" ")];
    for (idx, (key, desc)) in hints.iter().enumerate() {
        if idx > 0 {
            spans.push(Span::styled(sep, muted));
        }
        spans.push(Span::styled((*key).to_string(), dim));
        spans.push(Span::styled(format!(" {desc}"), muted));
    }
    Line::from(spans)
}

/// Paints `line` into `buf` at `(x, y)` clipped to `width`.
///
/// When `bg` is `Some(color)`, fills the target row span with `color` and applies it to spans
/// that do not specify an explicit background. When `bg` is `None`, preserves existing cell
/// backgrounds painted underneath.
pub fn paint_line_with_bg(
    buf: &mut Buffer,
    x: u16,
    y: u16,
    width: u16,
    line: &Line<'_>,
    bg: Option<Color>,
) {
    if width == 0 || y >= buf.area.bottom() {
        return;
    }
    let right = x.saturating_add(width).min(buf.area.right());
    if let Some(color) = bg {
        let fill_style = Style::default().bg(color);
        for col in x..right {
            if let Some(cell) = buf.cell_mut((col, y)) {
                cell.set_symbol(" ");
                cell.set_style(fill_style);
            }
        }
    }
    let mut cursor = x;
    for span in &line.spans {
        if cursor >= right {
            break;
        }
        let mut style = line.style.patch(span.style);
        if style.bg.is_none()
            && let Some(color) = bg
        {
            style = style.bg(color);
        }
        let remaining = usize::from(right.saturating_sub(cursor));
        let (next_x, _) = buf.set_stringn(cursor, y, span.content.as_ref(), remaining, style);
        cursor = next_x;
    }
}

/// Fuzzy + exact `"phrase"` + `re:<regex>` matcher shared by host and plugin selectors.
pub fn selector_query_matches(haystack: &str, raw_query: &str) -> bool {
    let query = raw_query.trim();
    if query.is_empty() {
        return true;
    }
    if let Some(pattern) = query.strip_prefix("re:") {
        let pattern = pattern.trim();
        if pattern.is_empty() {
            return true;
        }
        return simple_regex_match(haystack, pattern);
    }
    let hay_lower = haystack.to_ascii_lowercase();
    let mut rest = query;
    while !rest.is_empty() {
        rest = rest.trim_start();
        if rest.is_empty() {
            break;
        }
        if let Some(after_quote) = rest.strip_prefix('"') {
            if let Some(end_quote) = after_quote.find('"') {
                let phrase = &after_quote[..end_quote];
                if !hay_lower.contains(&phrase.to_ascii_lowercase()) {
                    return false;
                }
                rest = &after_quote[end_quote + 1..];
                continue;
            }
            return hay_lower.contains(&after_quote.to_ascii_lowercase());
        }
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let token = &rest[..end];
        rest = &rest[end..];
        let tok_lower = token.to_ascii_lowercase();
        if !hay_lower.contains(&tok_lower) && !subsequence_match(&hay_lower, &tok_lower) {
            return false;
        }
    }
    true
}

fn subsequence_match(haystack: &str, needle: &str) -> bool {
    let mut chars = needle.chars().peekable();
    for ch in haystack.chars() {
        if chars.peek() == Some(&ch) {
            chars.next();
            if chars.peek().is_none() {
                return true;
            }
        }
    }
    chars.peek().is_none()
}

fn simple_regex_match(haystack: &str, pattern: &str) -> bool {
    let hay = haystack.to_ascii_lowercase();
    pattern.split('|').any(|alt| {
        let anchored_start = alt.starts_with('^');
        let anchored_end = alt.ends_with('$');
        let core = alt.trim_start_matches('^').trim_end_matches('$');
        let parts: Vec<String> = core
            .split(".*")
            .flat_map(|s| s.split(".+"))
            .map(|p| p.to_ascii_lowercase())
            .filter(|p| !p.is_empty())
            .collect();
        if parts.is_empty() {
            return true;
        }
        if anchored_start && !hay.starts_with(&parts[0]) {
            return false;
        }
        if anchored_end && !hay.ends_with(parts.last().map(String::as_str).unwrap_or("")) {
            return false;
        }
        let mut cursor = 0usize;
        for part in &parts {
            let Some(pos) = hay[cursor..].find(part.as_str()) else {
                return false;
            };
            cursor += pos + part.len();
        }
        true
    })
}

fn sanitize_single_row_text(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.bytes().any(|b| b < 0x20 || b == 0x7f) && !text.chars().any(char::is_control) {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if ch == '\t' {
            out.push_str("    ");
        } else if !ch.is_control() {
            out.push(ch);
        }
    }
    std::borrow::Cow::Owned(out)
}

fn is_cluster_continuation(ch: char) -> bool {
    matches!(
        ch,
        '\u{200D}' | '\u{FE0E}' | '\u{FE0F}' | '\u{1F3FB}'..='\u{1F3FF}'
    ) || UnicodeWidthChar::width(ch).unwrap_or(0) == 0
}

fn next_cluster(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> Option<String> {
    let first = chars.next()?;
    let mut cluster = String::new();
    cluster.push(first);
    while let Some(&next) = chars.peek() {
        if next == '\u{200D}' {
            cluster.push(chars.next().unwrap());
            if let Some(joined) = chars.next() {
                cluster.push(joined);
                continue;
            }
            break;
        }
        if is_cluster_continuation(next) {
            cluster.push(chars.next().unwrap());
            continue;
        }
        break;
    }
    Some(cluster)
}

/// Clips a styled [`Line`] cleanly to `target_width` display columns without splitting wide glyphs
/// or VS16/ZWJ emoji clusters and right-pads with spaces so the resulting line occupies exact
/// display width `target_width`.
fn clip_and_pad_line(line: Line<'static>, target_width: usize) -> Line<'static> {
    let mut out_spans = Vec::with_capacity(line.spans.len() + 1);
    let mut used = 0usize;

    for span in line.spans {
        let sanitized = sanitize_single_row_text(span.content.as_ref());
        let span_width = UnicodeWidthStr::width(sanitized.as_ref());
        if used + span_width <= target_width {
            used += span_width;
            match sanitized {
                std::borrow::Cow::Borrowed(_) => out_spans.push(span),
                std::borrow::Cow::Owned(owned) => out_spans.push(Span::styled(owned, span.style)),
            }
            continue;
        }
        let mut kept = String::new();
        let mut chars = sanitized.chars().peekable();
        while let Some(cluster) = next_cluster(&mut chars) {
            let prev_len = kept.len();
            kept.push_str(&cluster);
            if used + UnicodeWidthStr::width(kept.as_str()) > target_width {
                kept.truncate(prev_len);
                break;
            }
        }
        let kept_w = UnicodeWidthStr::width(kept.as_str());
        if !kept.is_empty() {
            out_spans.push(Span::styled(kept, span.style));
        }
        used += kept_w;
        break;
    }

    if used < target_width {
        out_spans.push(Span::raw(" ".repeat(target_width - used)));
    }

    let mut out = Line::from(out_spans).style(line.style);
    if let Some(alignment) = line.alignment {
        out = out.alignment(alignment);
    }
    out
}

/// Clips `view` to at most `max_lines` visible rows starting at `offset` (clamped to valid bounds),
/// appends a slim right-edge scrollbar (`┃`/`│`, or ASCII `#`/`|`), shifts and clips spots,
/// background spans, and host attachments, and records a matching [`TuiScrollRegion`].
///
/// When `max_lines == 0` or `view.lines.len() <= max_lines`, returns `view` unchanged with
/// `meta: None` and no scrollbar or scroll region.
pub fn clip_scrollable_view_with_offset(
    key: u64,
    view: RenderedView,
    width: usize,
    max_lines: usize,
    offset: usize,
    theme: &dyn TuiTheme,
    transform_attachments: impl FnOnce(
        Option<Arc<dyn Any + Send + Sync>>,
        AttachmentTransform,
    ) -> Option<Arc<dyn Any + Send + Sync>>,
) -> ScrollClippedView {
    let total = view.lines.len();
    if max_lines == 0 || total <= max_lines {
        return ScrollClippedView { view, meta: None };
    }

    let visible = max_lines;
    let max_offset = total.saturating_sub(visible);
    let clamped_offset = offset.min(max_offset);
    let window_end = clamped_offset + visible;

    let has_scrollbar = width >= 3;
    let content_width = if has_scrollbar { width - 2 } else { width };
    let max_content_cols = has_scrollbar.then_some(content_width);

    let thumb_size = (((visible as u128) * (visible as u128)) / (total as u128)) as usize;
    let thumb_size = thumb_size.clamp(1, visible);
    let thumb_range = visible.saturating_sub(thumb_size);
    let thumb_start = if max_offset == 0 || thumb_range == 0 {
        0
    } else {
        let num = (clamped_offset as u128) * (thumb_range as u128) + (max_offset as u128) / 2;
        (num / (max_offset as u128)).min(thumb_range as u128) as usize
    };
    let thumb_end = thumb_start + thumb_size;

    let ascii = theme.ascii_only();
    let thumb_glyph = if ascii { "#" } else { "┃" };
    let track_glyph = if ascii { "|" } else { "│" };
    let thumb_style = theme.fg(ThemeToken::Muted);
    let track_style = theme.fg(ThemeToken::BorderMuted);

    let mut lines = Vec::with_capacity(visible);
    for (row_idx, line) in view
        .lines
        .into_iter()
        .skip(clamped_offset)
        .take(visible)
        .enumerate()
    {
        if has_scrollbar {
            let mut clipped = clip_and_pad_line(line, content_width);
            clipped.spans.push(Span::raw(" "));
            let is_thumb = row_idx >= thumb_start && row_idx < thumb_end;
            clipped.spans.push(Span::styled(
                if is_thumb { thumb_glyph } else { track_glyph },
                if is_thumb { thumb_style } else { track_style },
            ));
            lines.push(clipped);
        } else {
            lines.push(clip_and_pad_line(line, content_width));
        }
    }

    let spots = view
        .spots
        .into_iter()
        .filter_map(|mut spot| {
            if spot.line < clamped_offset || spot.line >= window_end {
                return None;
            }
            spot.line -= clamped_offset;
            if let Some(max_col) = max_content_cols {
                if spot.col_start >= max_col {
                    return None;
                }
                spot.col_end = spot.col_end.min(max_col);
                if spot.col_end <= spot.col_start {
                    return None;
                }
            }
            Some(spot)
        })
        .collect();

    let background_spans = view
        .background_spans
        .into_iter()
        .filter_map(|(start, end, color)| {
            let s = start.max(clamped_offset);
            let e = end.min(window_end);
            (s < e).then_some((s - clamped_offset, e - clamped_offset, color))
        })
        .collect();

    let host_attachments = transform_attachments(
        view.host_attachments,
        AttachmentTransform {
            skip_rows: clamped_offset,
            max_rows: Some(visible),
            max_cols: max_content_cols,
            row_offset: 0,
            col_offset: 0,
        },
    );

    let scroll_regions = vec![TuiScrollRegion {
        key,
        line_start: 0,
        line_end: visible,
        col_start: 0,
        col_end: width,
        total_lines: total,
        offset: clamped_offset,
    }];

    ScrollClippedView {
        view: RenderedView {
            lines,
            spots,
            scroll_regions,
            background_spans,
            host_attachments,
        },
        meta: Some(ScrollClipMeta {
            total_lines: total,
            visible_lines: visible,
            offset: clamped_offset,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_centered_window_and_query_matcher_work() {
        assert_eq!(truncate_width("hello world", 5), "hell…");
        assert_eq!(truncate_width("hello", 5), "hello");
        assert_eq!(centered_window(5, 10, 4), (3, 7));
        assert!(selector_query_matches("anthropic/claude-sonnet-4", "cson4"));
        assert!(selector_query_matches(
            "Fix login dialog bug",
            "\"login dialog\""
        ));
        assert!(selector_query_matches("gpt-5.6-sol", "re:^gpt.*sol$"));
        assert!(!selector_query_matches("claude-4", "re:^gpt.*sol$"));
    }

    fn line_plain_text(line: &Line<'_>) -> String {
        line.spans.iter().map(|s| s.content.as_ref()).collect()
    }

    #[test]
    fn clip_scrollable_view_passes_through_when_within_limit_or_unlimited() {
        let theme = crate::ratatui::DefaultTuiTheme::default();
        let make_view = || {
            let mut v = crate::ratatui::RenderedView::from_lines(vec![
                Line::from("line 0"),
                Line::from("line 1"),
                Line::from("line 2"),
            ]);
            v.spots.push(crate::ratatui::TuiSpot {
                line: 1,
                col_start: 0,
                col_end: 6,
                owner: crate::PluginId::new("test"),
                action_id: "act".into(),
                payload: "p".into(),
                cursor: crate::ratatui::TuiCursor::Pointer,
                hover: crate::ratatui::TuiSpotHover::default(),
            });
            v
        };

        // Fits within max_lines (3 <= 5)
        let clipped =
            clip_scrollable_view_with_offset(7, make_view(), 20, 5, 99, &theme, |att, _| att);
        assert!(clipped.meta.is_none());
        assert!(clipped.view.scroll_regions.is_empty());
        assert_eq!(clipped.view.lines.len(), 3);
        assert_eq!(line_plain_text(&clipped.view.lines[0]), "line 0");
        assert_eq!(clipped.view.spots.len(), 1);

        // max_lines == 0 disables clamping
        let unlimited =
            clip_scrollable_view_with_offset(7, make_view(), 20, 0, 10, &theme, |att, _| att);
        assert!(unlimited.meta.is_none());
        assert!(unlimited.view.scroll_regions.is_empty());
        assert_eq!(unlimited.view.lines.len(), 3);
        assert_eq!(line_plain_text(&unlimited.view.lines[2]), "line 2");
    }

    #[test]
    fn clip_scrollable_view_slices_clamps_stale_offset_and_renders_scrollbar() {
        let theme = crate::ratatui::DefaultTuiTheme::default();
        let make_lines = || {
            (0..20)
                .map(|i| Line::from(format!("row-{i:02}")))
                .collect::<Vec<_>>()
        };

        // offset = 0
        let at_top = clip_scrollable_view_with_offset(
            42,
            crate::ratatui::RenderedView::from_lines(make_lines()),
            16,
            5,
            0,
            &theme,
            |att, _| att,
        );
        let meta = at_top.meta.expect("expected clip meta");
        assert_eq!(
            meta,
            crate::ratatui::ScrollClipMeta {
                total_lines: 20,
                visible_lines: 5,
                offset: 0,
            }
        );
        assert_eq!(at_top.view.lines.len(), 5);
        assert!(line_plain_text(&at_top.view.lines[0]).starts_with("row-00"));
        assert!(line_plain_text(&at_top.view.lines[0]).ends_with('┃'));
        assert!(line_plain_text(&at_top.view.lines[4]).ends_with('│'));
        assert_eq!(
            at_top.view.scroll_regions,
            vec![crate::ratatui::TuiScrollRegion {
                key: 42,
                line_start: 0,
                line_end: 5,
                col_start: 0,
                col_end: 16,
                total_lines: 20,
                offset: 0,
            }]
        );

        // mid-offset
        let mid = clip_scrollable_view_with_offset(
            42,
            crate::ratatui::RenderedView::from_lines(make_lines()),
            16,
            5,
            7,
            &theme,
            |att, _| att,
        );
        assert_eq!(mid.meta.unwrap().offset, 7);
        assert!(line_plain_text(&mid.view.lines[0]).starts_with("row-07"));
        assert!(line_plain_text(&mid.view.lines[4]).starts_with("row-11"));

        // stale offset > max_offset clamps cleanly to total - visible = 15
        let stale = clip_scrollable_view_with_offset(
            42,
            crate::ratatui::RenderedView::from_lines(make_lines()),
            16,
            5,
            999,
            &theme,
            |att, _| att,
        );
        assert_eq!(stale.meta.unwrap().offset, 15);
        assert!(line_plain_text(&stale.view.lines[0]).starts_with("row-15"));
        assert!(line_plain_text(&stale.view.lines[4]).starts_with("row-19"));
        assert!(line_plain_text(&stale.view.lines[4]).ends_with('┃'));
        assert_eq!(stale.view.scroll_regions[0].offset, 15);

        // ASCII theme uses '#' / '|'
        let ascii_theme = crate::ratatui::DefaultTuiTheme {
            ascii_only: true,
            ..Default::default()
        };
        let ascii_clip = clip_scrollable_view_with_offset(
            42,
            crate::ratatui::RenderedView::from_lines(make_lines()),
            16,
            5,
            0,
            &ascii_theme,
            |att, _| att,
        );
        assert!(line_plain_text(&ascii_clip.view.lines[0]).ends_with('#'));
        assert!(line_plain_text(&ascii_clip.view.lines[4]).ends_with('|'));
    }

    #[test]
    fn clip_scrollable_view_clips_wide_cjk_lines_without_exceeding_width() {
        let theme = crate::ratatui::DefaultTuiTheme::default();
        // Width 10 -> content_width 8, gap 1, scrollbar 1.
        // 5 CJK chars = 10 cells; "a" + 4 CJK chars = 9 cells (odd boundary at cell 7 -> must drop 4th CJK).
        let lines = vec![
            Line::from("你好世界测试"),
            Line::from("a你好世界"),
            Line::from("0123456789abcdef"),
            Line::from("short"),
        ];
        let clipped = clip_scrollable_view_with_offset(
            1,
            crate::ratatui::RenderedView::from_lines(lines),
            10,
            3,
            0,
            &theme,
            |att, _| att,
        );
        assert_eq!(clipped.view.lines.len(), 3);
        for line in &clipped.view.lines {
            let text = line_plain_text(line);
            assert_eq!(
                UnicodeWidthStr::width(text.as_str()),
                10,
                "row must have exact width 10, got {text:?}"
            );
        }
        assert_eq!(line_plain_text(&clipped.view.lines[0]), "你好世界 ┃");
        assert_eq!(line_plain_text(&clipped.view.lines[1]), "a你好世  ┃");
        assert_eq!(line_plain_text(&clipped.view.lines[2]), "01234567 │");

        // VS16 emoji, ZWJ emoji, and tabs must also measure consistently via UnicodeWidthStr::width
        // without overflowing width or leaving raw control characters behind.
        let tricky = vec![
            Line::from("\u{26A0}\u{FE0F}abcdefg"),
            Line::from("abcdefg\u{26A0}\u{FE0F}"),
            Line::from("\u{1F468}\u{200D}\u{1F469}\u{200D}\u{1F467}abcdefghi"),
            Line::from("a\tb\tcdefgh"),
            Line::from("extra"),
        ];
        let clipped_tricky = clip_scrollable_view_with_offset(
            2,
            crate::ratatui::RenderedView::from_lines(tricky),
            10,
            4,
            0,
            &theme,
            |att, _| att,
        );
        for line in &clipped_tricky.view.lines {
            let text = line_plain_text(line);
            assert!(
                !text.chars().any(char::is_control),
                "control chars must be sanitized: {text:?}"
            );
            assert_eq!(
                UnicodeWidthStr::width(text.as_str()),
                10,
                "tricky row must have exact display width 10, got {text:?}"
            );
        }
        assert_eq!(
            line_plain_text(&clipped_tricky.view.lines[0]),
            "\u{26A0}\u{FE0F}abcdef ┃"
        );
        assert_eq!(line_plain_text(&clipped_tricky.view.lines[1]), "abcdefg  ┃");
        assert_eq!(
            line_plain_text(&clipped_tricky.view.lines[2]),
            "\u{1F468}\u{200D}\u{1F469}\u{200D}\u{1F467}abcdef ┃"
        );
        assert_eq!(line_plain_text(&clipped_tricky.view.lines[3]), "a    b   │");
    }

    #[test]
    fn clip_scrollable_view_shifts_and_clips_spots_and_attachments() {
        let theme = crate::ratatui::DefaultTuiTheme::default();
        let mut view = crate::ratatui::RenderedView::from_lines(
            (0..10).map(|i| Line::from(format!("line {i}"))).collect(),
        );
        let mk_spot =
            |line: usize, col_start: usize, col_end: usize, id: &str| crate::ratatui::TuiSpot {
                line,
                col_start,
                col_end,
                owner: crate::PluginId::new("test"),
                action_id: id.into(),
                payload: String::new(),
                cursor: crate::ratatui::TuiCursor::Pointer,
                hover: crate::ratatui::TuiSpotHover::default(),
            };
        view.spots = vec![
            mk_spot(1, 0, 5, "above"),
            mk_spot(3, 2, 15, "inside_clipped"),
            mk_spot(4, 12, 16, "inside_past_content_col"),
            mk_spot(6, 0, 5, "below"),
        ];

        let mut recorded_transform = None;
        let clipped = clip_scrollable_view_with_offset(
            9,
            view,
            12, // content_width = 10
            3,
            3, // window 3..6
            &theme,
            |att, tr| {
                recorded_transform = Some(tr);
                att
            },
        );
        assert_eq!(clipped.view.spots.len(), 1);
        assert_eq!(clipped.view.spots[0].action_id, "inside_clipped");
        assert_eq!(clipped.view.spots[0].line, 0);
        assert_eq!(clipped.view.spots[0].col_start, 2);
        assert_eq!(clipped.view.spots[0].col_end, 10);
        assert_eq!(
            recorded_transform,
            Some(crate::ratatui::AttachmentTransform {
                skip_rows: 3,
                max_rows: Some(3),
                max_cols: Some(10),
                row_offset: 0,
                col_offset: 0,
            })
        );
    }

    #[test]
    fn scroll_clip_meta_formats_range_label_unicode_and_ascii() {
        let meta = crate::ratatui::ScrollClipMeta {
            total_lines: 180,
            visible_lines: 24,
            offset: 11,
        };
        assert_eq!(meta.range_label(false), "12–35 / 180 ↕");
        assert_eq!(meta.range_label(true), "12-35 / 180 ^v");
    }
}
