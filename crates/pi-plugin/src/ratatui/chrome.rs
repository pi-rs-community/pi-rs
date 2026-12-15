//! Reusable pure-`ratatui-core` chrome, windowing, filtering, and width-truncation primitives
//! shared across the host TUI and Ratatui plugins.

use ratatui_core::buffer::Buffer;
use ratatui_core::style::{Color, Style};
use ratatui_core::text::{Line, Span};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::{ThemeToken, TuiTheme};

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
}
