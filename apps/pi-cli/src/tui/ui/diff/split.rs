//! Side-by-side split diff and tinted unified diff rendering with syntax highlighting.

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use similar::ChangeTag;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::inline::{is_cjk_char, split_diff_tokens};
use crate::tui::terminal::TerminalAppearance;
use crate::tui::theme::{BgToken, FgToken, Theme, color_to_rgb};

// ── Delta-inspired side-by-side and unified diff renderer ───────────────────────────────────────

const SPLIT_MIN_CONTENT_WIDTH: usize = 20;
const SPLIT_TAB: &str = "    ";
/// Minimum character-level similarity for pairing lines across a hunk (`delta --max-line-distance = 0.6`).
const SPLIT_PAIR_MIN_SIMILARITY: f32 = 0.40;
/// Cap per-line wrapped rows while a diff card is collapsed (`max_lines.is_some()`).
/// Expanded diffs (`max_lines.is_none()`) wrap without a per-line cap.
const SPLIT_COLLAPSED_WRAP_MAX_LINES: usize = 6;
/// Bound DP alignment table size on gigantic rewrite hunks to stay sub-millisecond.
const SPLIT_MAX_DP_CELLS: usize = 2048;
/// Cap per-line characters inspected during similarity scoring.
const SPLIT_SIMILARITY_MAX_CHARS: usize = 240;
/// Minimum WCAG contrast ratio for syntax foregrounds over emphasized diff backgrounds.
pub(super) const SPLIT_EMPHASIS_MIN_CONTRAST: f32 = 4.5;

pub(crate) struct SplitDiffOptions<'a> {
    pub(crate) diff: &'a str,
    pub(crate) width: usize,
    pub(crate) theme: &'a Theme,
    pub(crate) file_path: Option<&'a str>,
    pub(crate) max_lines: Option<usize>,
    pub(crate) numbered: bool,
    pub(crate) show_expand_hint: bool,
    pub(crate) expand_hint: &'a str,
    pub(crate) ascii: bool,
}

#[derive(Clone)]
struct SplitParsedLine {
    prefix: char,
    num: Option<usize>,
    text: String,
    skip: bool,
}

#[derive(Clone)]
struct SplitCell {
    num: Option<usize>,
    text: String,
    changed: bool,
}

enum SplitRow {
    Skip,
    Pair {
        left: Option<SplitCell>,
        right: Option<SplitCell>,
        /// True when `left` and `right` are homologous edits worthy of intra-line word diffing.
        homologous: bool,
    },
}

struct RenderedSplitRow {
    lines: Vec<Line<'static>>,
    changed: bool,
}

#[derive(Clone, Copy)]
pub(super) struct TintedBg {
    pub(super) color: Color,
    pub(super) rgb: (u8, u8, u8),
}

pub(super) struct SplitPalette {
    added_fg: Style,
    removed_fg: Style,
    context_fg: Style,
    dim_fg: Style,
    border_fg: Style,
    pub(super) added_bg: Option<TintedBg>,
    pub(super) removed_bg: Option<TintedBg>,
    pub(super) added_emphasis: Option<TintedBg>,
    pub(super) removed_emphasis: Option<TintedBg>,
}

fn mix_rgb(base: (u8, u8, u8), overlay: (u8, u8, u8), alpha: f32) -> (u8, u8, u8) {
    let inv = (1.0 - alpha).clamp(0.0, 1.0);
    let mix = |b: u8, c: u8| -> u8 {
        (f32::from(b) * inv + f32::from(c) * alpha)
            .round()
            .clamp(0.0, 255.0) as u8
    };
    (
        mix(base.0, overlay.0),
        mix(base.1, overlay.1),
        mix(base.2, overlay.2),
    )
}

fn relative_luminance((r, g, b): (u8, u8, u8)) -> f32 {
    let channel = |v: u8| {
        let s = f32::from(v) / 255.0;
        if s <= 0.03928 {
            s / 12.92
        } else {
            ((s + 0.055) / 1.055).powf(2.4)
        }
    };
    0.2126 * channel(r) + 0.7152 * channel(g) + 0.0722 * channel(b)
}

pub(super) fn contrast_ratio_rgb(a: (u8, u8, u8), b: (u8, u8, u8)) -> f32 {
    let la = relative_luminance(a);
    let lb = relative_luminance(b);
    let (hi, lo) = if la >= lb { (la, lb) } else { (lb, la) };
    (hi + 0.05) / (lo + 0.05)
}

pub(super) fn build_split_palette(theme: &Theme) -> SplitPalette {
    // Use a neutral surface token (`ToolPendingBg`) rather than green-tinted `ToolSuccessBg` so
    // red removed tints stay crisp crimson instead of mixing toward muddy brown.
    let neutral_base = theme
        .bg_color(BgToken::ToolPendingBg)
        .and_then(color_to_rgb)
        .or_else(|| theme.bg_color(BgToken::SelectedBg).and_then(color_to_rgb))
        .or_else(|| {
            theme
                .bg_color(BgToken::UserMessageBg)
                .and_then(color_to_rgb)
        });
    let canvas = neutral_base.map(|base| {
        if theme.appearance == TerminalAppearance::Light {
            mix_rgb(base, (255, 255, 255), 0.55)
        } else {
            mix_rgb((14, 15, 19), base, 0.35)
        }
    });
    let (line_alpha, emph_alpha) = if theme.appearance == TerminalAppearance::Light {
        (0.14_f32, 0.34_f32)
    } else {
        (0.22_f32, 0.46_f32)
    };
    let added = theme.fg_token_rgb(FgToken::ToolDiffAdded);
    let removed = theme.fg_token_rgb(FgToken::ToolDiffRemoved);
    let make_tint = |rgb: Option<(u8, u8, u8)>, alpha: f32| -> Option<TintedBg> {
        let (c, hue) = (canvas?, rgb?);
        let blended = mix_rgb(c, hue, alpha);
        Some(TintedBg {
            color: theme.rgb_color(blended.0, blended.1, blended.2),
            rgb: blended,
        })
    };
    SplitPalette {
        added_fg: theme.fg(FgToken::ToolDiffAdded),
        removed_fg: theme.fg(FgToken::ToolDiffRemoved),
        context_fg: theme.fg(FgToken::ToolDiffContext),
        dim_fg: theme.fg(FgToken::Dim),
        border_fg: theme.fg(FgToken::BorderMuted),
        added_bg: make_tint(added, line_alpha),
        removed_bg: make_tint(removed, line_alpha),
        added_emphasis: make_tint(added, emph_alpha),
        removed_emphasis: make_tint(removed, emph_alpha),
    }
}

fn is_unnumbered_header(raw: &str) -> bool {
    raw.starts_with("diff --git ")
        || raw.starts_with("index ")
        || raw.starts_with("new file mode ")
        || raw.starts_with("deleted file mode ")
        || raw.starts_with("old mode ")
        || raw.starts_with("new mode ")
        || raw.starts_with("similarity index ")
        || raw.starts_with("dissimilarity index ")
        || raw.starts_with("rename from ")
        || raw.starts_with("rename to ")
        || raw.starts_with("@@")
        || raw.starts_with('\\')
}

fn parse_split_line(raw: &str, numbered: bool) -> Option<SplitParsedLine> {
    if !numbered {
        let mut chars = raw.chars();
        let prefix = chars.next()?;
        if !matches!(prefix, '+' | '-' | ' ') {
            return None;
        }
        return Some(SplitParsedLine {
            prefix,
            num: None,
            text: raw[prefix.len_utf8()..].to_string(),
            skip: false,
        });
    }
    let mut chars = raw.chars();
    let prefix = chars.next()?;
    if !matches!(prefix, '+' | '-' | ' ') {
        return None;
    }
    let rest = &raw[prefix.len_utf8()..];
    let trimmed_spaces = rest.trim_start_matches(' ');
    let digits_len = trimmed_spaces
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count();
    let digits = &trimmed_spaces[..digits_len];
    let after_digits = &trimmed_spaces[digits_len..];
    let text = if let Some(after_sp) = after_digits.strip_prefix(' ') {
        after_sp
    } else if after_digits.is_empty() {
        ""
    } else if digits.is_empty() && trimmed_spaces.trim() == "..." {
        "..."
    } else {
        return None;
    };
    let num = if digits.is_empty() {
        None
    } else {
        digits.parse::<usize>().ok()
    };
    let skip = num.is_none() && text.trim() == "...";
    Some(SplitParsedLine {
        prefix,
        num,
        text: text.to_string(),
        skip,
    })
}

fn parse_split_diff_input(diff: &str, numbered: bool) -> Vec<SplitParsedLine> {
    let mut parsed = Vec::new();
    let mut content_count = 0usize;
    for raw in diff.split('\n') {
        if !numbered {
            if raw.starts_with("@@") {
                if content_count > 0 && !parsed.last().is_some_and(|l: &SplitParsedLine| l.skip) {
                    parsed.push(SplitParsedLine {
                        prefix: ' ',
                        num: None,
                        text: "...".to_string(),
                        skip: true,
                    });
                }
                continue;
            }
            if is_unnumbered_header(raw) {
                continue;
            }
            if content_count == 0 && (raw.starts_with("--- ") || raw.starts_with("+++ ")) {
                continue;
            }
        }
        if let Some(line) = parse_split_line(raw, numbered) {
            if !line.skip {
                content_count += 1;
            }
            parsed.push(line);
        } else if !raw.trim().is_empty() {
            parsed.push(SplitParsedLine {
                prefix: ' ',
                num: None,
                text: raw.to_string(),
                skip: false,
            });
            content_count += 1;
        }
    }
    parsed
}

fn line_similarity(old: &str, new: &str) -> f32 {
    let old_norm: String = old
        .trim()
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .take(SPLIT_SIMILARITY_MAX_CHARS)
        .collect();
    let new_norm: String = new
        .trim()
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .take(SPLIT_SIMILARITY_MAX_CHARS)
        .collect();
    if old_norm.is_empty() || new_norm.is_empty() {
        return 0.0;
    }
    let diff = similar::TextDiff::from_chars(&old_norm, &new_norm);
    diff.ratio()
}

fn emit_unpaired_gap(
    removed: &[&SplitParsedLine],
    added: &[&SplitParsedLine],
    rows: &mut Vec<SplitRow>,
) {
    let count = removed.len().max(added.len());
    for k in 0..count {
        rows.push(SplitRow::Pair {
            left: removed.get(k).map(|c| SplitCell {
                num: c.num,
                text: c.text.clone(),
                changed: true,
            }),
            right: added.get(k).map(|c| SplitCell {
                num: c.num,
                text: c.text.clone(),
                changed: true,
            }),
            homologous: false,
        });
    }
}

/// Align removed and added lines inside a hunk using order-preserving maximum-similarity matching
/// (mirroring `delta`'s `--max-line-distance` homologous pairing).
fn align_hunk_lines(
    removed: &[&SplitParsedLine],
    added: &[&SplitParsedLine],
    rows: &mut Vec<SplitRow>,
) {
    let m = removed.len();
    let n = added.len();
    if m == 0 || n == 0 || m.saturating_mul(n) > SPLIT_MAX_DP_CELLS {
        emit_unpaired_gap(removed, added, rows);
        return;
    }

    let mut scores = vec![vec![0.0_f32; n]; m];
    for (i, rem) in removed.iter().enumerate() {
        for (j, add) in added.iter().enumerate() {
            let sim = line_similarity(&rem.text, &add.text);
            if sim >= SPLIT_PAIR_MIN_SIMILARITY {
                let proximity = 1e-4_f32 / (1.0 + i.abs_diff(j) as f32);
                scores[i][j] = sim + proximity;
            }
        }
    }

    let mut dp = vec![vec![0.0_f32; n + 1]; m + 1];
    let mut choice = vec![vec![0_u8; n + 1]; m + 1]; // 1 = skip r, 2 = skip a, 3 = match
    for i in (0..m).rev() {
        for j in (0..n).rev() {
            let mut best = dp[i + 1][j];
            let mut pick = 1_u8;
            if dp[i][j + 1] > best {
                best = dp[i][j + 1];
                pick = 2;
            }
            if scores[i][j] > 0.0 {
                let cand = scores[i][j] + dp[i + 1][j + 1];
                if cand > best {
                    best = cand;
                    pick = 3;
                }
            }
            dp[i][j] = best;
            choice[i][j] = pick;
        }
    }

    let mut anchors = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < m && j < n {
        match choice[i][j] {
            3 => {
                anchors.push((i, j));
                i += 1;
                j += 1;
            }
            2 => j += 1,
            _ => i += 1,
        }
    }

    let (mut r_pos, mut a_pos) = (0usize, 0usize);
    for (ri, aj) in anchors {
        emit_unpaired_gap(&removed[r_pos..ri], &added[a_pos..aj], rows);
        rows.push(SplitRow::Pair {
            left: Some(SplitCell {
                num: removed[ri].num,
                text: removed[ri].text.clone(),
                changed: true,
            }),
            right: Some(SplitCell {
                num: added[aj].num,
                text: added[aj].text.clone(),
                changed: true,
            }),
            homologous: true,
        });
        r_pos = ri + 1;
        a_pos = aj + 1;
    }
    emit_unpaired_gap(&removed[r_pos..], &added[a_pos..], rows);
}

fn build_split_rows(parsed: &[SplitParsedLine]) -> Vec<SplitRow> {
    let mut rows = Vec::new();
    let mut delta: isize = 0;
    let mut i = 0usize;
    while i < parsed.len() {
        let line = &parsed[i];
        if line.skip {
            rows.push(SplitRow::Skip);
            i += 1;
            continue;
        }
        if line.prefix == ' ' {
            let next_num = line.num.map(|n| n.saturating_add_signed(delta));
            rows.push(SplitRow::Pair {
                left: Some(SplitCell {
                    num: line.num,
                    text: line.text.clone(),
                    changed: false,
                }),
                right: Some(SplitCell {
                    num: next_num,
                    text: line.text.clone(),
                    changed: false,
                }),
                homologous: false,
            });
            i += 1;
            continue;
        }
        let mut removed = Vec::new();
        while i < parsed.len() && parsed[i].prefix == '-' {
            removed.push(&parsed[i]);
            i += 1;
        }
        let mut added = Vec::new();
        while i < parsed.len() && parsed[i].prefix == '+' {
            added.push(&parsed[i]);
            i += 1;
        }
        if removed.is_empty() && added.is_empty() {
            i += 1;
            continue;
        }
        delta += added.len() as isize - removed.len() as isize;
        align_hunk_lines(&removed, &added, &mut rows);
    }
    rows
}

fn sanitize_diff_text(text: &str) -> String {
    text.chars()
        .map(|ch| {
            if ch == '\t' {
                SPLIT_TAB.to_string()
            } else if ch.is_control() {
                " ".to_string()
            } else {
                ch.to_string()
            }
        })
        .collect()
}

fn push_coalesced_range(ranges: &mut Vec<std::ops::Range<usize>>, start: usize, end: usize) {
    if start >= end {
        return;
    }
    if let Some(last) = ranges.last_mut()
        && last.end == start
    {
        last.end = end;
    } else {
        ranges.push(start..end);
    }
}

/// Compute token-level multi-span intra-line emphasis ranges (in char indices) for a homologous
/// `(left, right)` line pair.
fn compute_intra_line_emphasis(
    left: &str,
    right: &str,
) -> (Vec<std::ops::Range<usize>>, Vec<std::ops::Range<usize>>) {
    let mut indent_bytes = 0usize;
    let mut indent_chars = 0usize;
    for (l_ch, r_ch) in left.chars().zip(right.chars()) {
        if l_ch == r_ch && l_ch.is_whitespace() {
            indent_bytes += l_ch.len_utf8();
            indent_chars += 1;
        } else {
            break;
        }
    }

    let left_rest = &left[indent_bytes..];
    let right_rest = &right[indent_bytes..];
    let left_tokens = split_diff_tokens(left_rest);
    let right_tokens = split_diff_tokens(right_rest);
    let diff = similar::TextDiff::from_slices(&left_tokens, &right_tokens);

    let mut left_ranges = Vec::new();
    let mut right_ranges = Vec::new();
    let mut l_pos = indent_chars;
    let mut r_pos = indent_chars;

    for change in diff.iter_all_changes() {
        let len = change.value().chars().count();
        match change.tag() {
            ChangeTag::Equal => {
                l_pos += len;
                r_pos += len;
            }
            ChangeTag::Delete => {
                push_coalesced_range(&mut left_ranges, l_pos, l_pos + len);
                l_pos += len;
            }
            ChangeTag::Insert => {
                push_coalesced_range(&mut right_ranges, r_pos, r_pos + len);
                r_pos += len;
            }
        }
    }

    // Drop emphasis on a side if nearly the entire line changed (>= 90% of non-whitespace chars),
    // since the base line tint already marks full-line replacement cleanly.
    let filter_excessive = |text: &str, ranges: Vec<std::ops::Range<usize>>| {
        let chars: Vec<char> = text.chars().collect();
        let total_non_ws = chars.iter().filter(|c| !c.is_whitespace()).count();
        if total_non_ws == 0 {
            return Vec::new();
        }
        let emph_non_ws: usize = ranges
            .iter()
            .flat_map(|r| chars[r.start.min(chars.len())..r.end.min(chars.len())].iter())
            .filter(|c| !c.is_whitespace())
            .count();
        if emph_non_ws == 0 || emph_non_ws * 10 >= total_non_ws * 9 {
            Vec::new()
        } else {
            ranges
        }
    };

    (
        filter_excessive(left, left_ranges),
        filter_excessive(right, right_ranges),
    )
}

#[derive(Clone, Copy)]
struct StyledCellChar {
    ch: char,
    width: usize,
    style: Style,
}

fn highlight_split_chars(
    raw: &str,
    lang: Option<crate::markdown::highlight::Lang>,
    carry: crate::markdown::highlight::Carry,
    theme: &Theme,
    base_bg: Option<TintedBg>,
    emph_bg: Option<TintedBg>,
    emph_ranges: &[std::ops::Range<usize>],
) -> (Vec<StyledCellChar>, crate::markdown::highlight::Carry) {
    use crate::markdown::highlight::{TokenClass, tokenize_line};

    let chars: Vec<char> = raw.chars().collect();
    let default_fg = theme.fg(FgToken::Text);
    let mut fg_styles = vec![default_fg; chars.len()];
    let next_carry = if let Some(lang) = lang {
        let (tokens, next) = tokenize_line(lang, raw, carry);
        for tok in tokens {
            let style = match tok.class {
                TokenClass::Keyword => theme.fg(FgToken::SyntaxKeyword),
                TokenClass::Literal | TokenClass::Number => theme.fg(FgToken::SyntaxNumber),
                TokenClass::String => theme.fg(FgToken::SyntaxString),
                TokenClass::Comment => theme.fg(FgToken::SyntaxComment),
                TokenClass::Type => theme.fg(FgToken::SyntaxType),
                TokenClass::Function => theme.fg(FgToken::SyntaxFunction),
                TokenClass::Meta => theme.fg(FgToken::SyntaxVariable),
                TokenClass::Added => theme.fg(FgToken::ToolDiffAdded),
                TokenClass::Removed => theme.fg(FgToken::ToolDiffRemoved),
            };
            let char_start = raw[..tok.range.start].chars().count();
            let char_end = raw[..tok.range.end].chars().count();
            for slot in fg_styles
                .iter_mut()
                .take(char_end.min(chars.len()))
                .skip(char_start)
            {
                *slot = style;
            }
        }
        next
    } else {
        carry
    };

    let mut range_idx = 0usize;
    let mut out = Vec::with_capacity(chars.len());
    for (idx, &ch) in chars.iter().enumerate() {
        while range_idx < emph_ranges.len() && emph_ranges[range_idx].end <= idx {
            range_idx += 1;
        }
        let in_emph = range_idx < emph_ranges.len()
            && idx >= emph_ranges[range_idx].start
            && idx < emph_ranges[range_idx].end;
        let mut style = fg_styles[idx];
        if in_emph {
            if let Some(emph) = emph_bg {
                // Ensure emphasized tokens (e.g. green numbers on green added emphasis or muted
                // comments on tinted emphasis) maintain legible contrast.
                if let Some(fg_rgb) = style.fg.and_then(color_to_rgb)
                    && contrast_ratio_rgb(fg_rgb, emph.rgb) < SPLIT_EMPHASIS_MIN_CONTRAST
                {
                    style.fg = default_fg.fg;
                }
                style = style.bg(emph.color).add_modifier(Modifier::BOLD);
            } else {
                // Graceful 16-color / no-bg fallback.
                style = style.add_modifier(Modifier::REVERSED | Modifier::BOLD);
            }
        } else if let Some(bg) = base_bg {
            style = style.bg(bg.color);
        }
        out.push(StyledCellChar {
            ch,
            width: UnicodeWidthChar::width(ch).unwrap_or(0),
            style,
        });
    }
    (out, next_carry)
}

fn coalesce_styled_chars(chars: &[StyledCellChar]) -> Vec<Span<'static>> {
    let mut spans: Vec<Span<'static>> = Vec::new();
    for item in chars {
        if let Some(last) = spans.last_mut()
            && last.style == item.style
        {
            last.content.to_mut().push(item.ch);
        } else {
            spans.push(Span::styled(item.ch.to_string(), item.style));
        }
    }
    spans
}

fn fit_styled_chars_with_ellipsis(
    chars: &[StyledCellChar],
    target_width: usize,
    fill_style: Style,
    ell: &str,
    ell_style: Style,
) -> Vec<Span<'static>> {
    let total_w: usize = chars.iter().map(|c| c.width).sum();
    if total_w <= target_width {
        let mut spans = coalesce_styled_chars(chars);
        if total_w < target_width {
            spans.push(Span::styled(" ".repeat(target_width - total_w), fill_style));
        }
        return spans;
    }

    let ell_w = UnicodeWidthStr::width(ell);
    let text_budget = target_width.saturating_sub(ell_w);
    let mut used = 0usize;
    let mut take = 0usize;
    for item in chars {
        if used + item.width > text_budget {
            break;
        }
        used += item.width;
        take += 1;
    }
    let mut spans = coalesce_styled_chars(&chars[..take]);
    if used < text_budget {
        spans.push(Span::styled(" ".repeat(text_budget - used), fill_style));
    }
    if ell_w <= target_width {
        spans.push(Span::styled(ell.to_string(), ell_style));
    }
    spans
}

fn is_preferred_wrap_after(ch: char) -> bool {
    ch.is_whitespace()
        || matches!(
            ch,
            ',' | ';' | ':' | '/' | '(' | '[' | '{' | '、' | '，' | '。' | '；' | '：'
        )
}

struct WrapChunkConfig<'a> {
    content_w: usize,
    max_chunks: Option<usize>,
    fill_style: Style,
    wrap_sym: &'a str,
    ell: &'a str,
    marker_style: Style,
}

/// Soft-wrap styled code characters strictly within `content_w`, preferring whitespace/punctuation
/// and CJK boundaries, marking non-final wrapped rows with `wrap_sym` (`↵`) at the right edge.
fn wrap_styled_chars_smart(
    chars: &[StyledCellChar],
    cfg: &WrapChunkConfig<'_>,
) -> Vec<Vec<Span<'static>>> {
    let content_w = cfg.content_w.max(1);
    let total_w: usize = chars.iter().map(|c| c.width).sum();
    if total_w <= content_w {
        let mut spans = coalesce_styled_chars(chars);
        if total_w < content_w {
            spans.push(Span::styled(
                " ".repeat(content_w - total_w),
                cfg.fill_style,
            ));
        }
        return vec![spans];
    }

    let wrap_sym_w = UnicodeWidthStr::width(cfg.wrap_sym);
    let line_budget = content_w.saturating_sub(wrap_sym_w).max(1);
    let min_soft_break_w = (line_budget * 2) / 5;

    let mut rows = Vec::new();
    let mut start = 0usize;
    while start < chars.len() {
        let rem_w: usize = chars[start..].iter().map(|c| c.width).sum();
        if rem_w <= content_w {
            let mut spans = coalesce_styled_chars(&chars[start..]);
            if rem_w < content_w {
                spans.push(Span::styled(" ".repeat(content_w - rem_w), cfg.fill_style));
            }
            rows.push(spans);
            break;
        }

        if let Some(limit) = cfg.max_chunks
            && rows.len() + 1 >= limit
        {
            rows.push(fit_styled_chars_with_ellipsis(
                &chars[start..],
                content_w,
                cfg.fill_style,
                cfg.ell,
                cfg.marker_style,
            ));
            break;
        }

        // Advance `hard_end` up to `line_budget` columns (always making progress).
        let mut hard_end = start;
        let mut hard_w = 0usize;
        while hard_end < chars.len() {
            let w = chars[hard_end].width;
            if hard_end > start && hard_w + w > line_budget {
                break;
            }
            hard_w += w;
            hard_end += 1;
        }

        // Prefer a clean break point (whitespace, punctuation, or CJK boundary) within the
        // rightmost 60% of the pane so identifiers and words stay intact.
        let mut break_idx = hard_end;
        let mut break_w = hard_w;
        if hard_end < chars.len() {
            let mut acc_w = 0usize;
            let mut best_soft = None;
            let mut best_cjk = None;
            for k in (start + 1)..=hard_end {
                acc_w += chars[k - 1].width;
                if acc_w < min_soft_break_w {
                    continue;
                }
                if is_preferred_wrap_after(chars[k - 1].ch) {
                    best_soft = Some((k, acc_w));
                } else if k < chars.len() && (is_cjk_char(chars[k].ch) || chars[k].width >= 2) {
                    best_cjk = Some((k, acc_w));
                }
            }
            if let Some((k, w)) = best_soft.or(best_cjk) {
                break_idx = k;
                break_w = w;
            }
        }

        let mut spans = coalesce_styled_chars(&chars[start..break_idx]);
        if break_w < line_budget {
            spans.push(Span::styled(
                " ".repeat(line_budget - break_w),
                cfg.fill_style,
            ));
        }
        if wrap_sym_w > 0 && line_budget + wrap_sym_w <= content_w {
            spans.push(Span::styled(cfg.wrap_sym.to_string(), cfg.marker_style));
        }
        rows.push(spans);
        start = break_idx;
    }

    if rows.is_empty() {
        rows.push(vec![Span::styled(" ".repeat(content_w), cfg.fill_style)]);
    }
    rows
}

fn resolve_diff_lang(file_path: Option<&str>) -> Option<crate::markdown::highlight::Lang> {
    file_path.and_then(|path| {
        let p = std::path::Path::new(path);
        p.extension()
            .and_then(|e| e.to_str())
            .and_then(crate::markdown::highlight::lang_for_tag)
            .or_else(|| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .and_then(crate::markdown::highlight::lang_for_tag)
            })
    })
}

fn render_split_summary(
    add: usize,
    remove: usize,
    width: usize,
    palette: &SplitPalette,
    ascii: bool,
) -> Line<'static> {
    let arrow = if ascii { "->" } else { "↳" };
    let mut spans = vec![
        Span::styled(format!("{arrow} diff "), palette.context_fg),
        Span::styled(format!("+{add} "), palette.added_fg),
        Span::styled(format!("-{remove}"), palette.removed_fg),
    ];
    let prefix_w = UnicodeWidthStr::width(format!("{arrow} diff +{add} -{remove} []").as_str());
    let total = add + remove;
    if total > 0 && width > prefix_w + 2 {
        let room = width - prefix_w;
        let bar = room.min(32).min(total.max(8));
        let mut added = ((bar * add) as f64 / total as f64).round() as usize;
        if add > 0 && remove > 0 {
            added = added.clamp(1, bar.saturating_sub(1));
        } else if add == 0 {
            added = 0;
        } else {
            added = bar;
        }
        let removed = bar.saturating_sub(added);
        spans.push(Span::styled(" [", palette.context_fg));
        if added > 0 {
            spans.push(Span::styled("+".repeat(added), palette.added_fg));
        }
        if removed > 0 {
            spans.push(Span::styled("-".repeat(removed), palette.removed_fg));
        }
        spans.push(Span::styled("]", palette.context_fg));
    }
    Line::from(spans)
}

fn clip_split_rows(
    rows: &[RenderedSplitRow],
    max_lines: Option<usize>,
) -> (&[RenderedSplitRow], usize, usize) {
    let total: usize = rows.iter().map(|r| r.lines.len()).sum();
    let budget = max_lines.unwrap_or(total);
    if budget >= total {
        return (rows, 0, 0);
    }
    if budget == 0 {
        return (&rows[0..0], 0, rows.len());
    }
    let mut seen = 0usize;
    for row in rows {
        if row.changed {
            break;
        }
        seen += row.lines.len();
    }
    let lead = (budget / 3).min(budget);
    let start = seen.saturating_sub(lead).min(total.saturating_sub(budget));

    let mut first = 0usize;
    let mut acc = 0usize;
    for (idx, row) in rows.iter().enumerate() {
        if acc + row.lines.len() > start {
            first = idx;
            break;
        }
        acc += row.lines.len();
    }
    let mut last = first;
    let mut used = 0usize;
    while last < rows.len() && used < budget {
        used += rows[last].lines.len();
        last += 1;
    }
    (&rows[first..last], first, rows.len() - last)
}

fn assemble_clipped_diff_lines(
    rendered_rows: &[RenderedSplitRow],
    total_logical_rows: usize,
    added_count: usize,
    removed_count: usize,
    opts: &SplitDiffOptions<'_>,
    palette: &SplitPalette,
) -> Vec<Line<'static>> {
    let mut out = Vec::new();
    out.push(render_split_summary(
        added_count,
        removed_count,
        opts.width,
        palette,
        opts.ascii,
    ));

    let (slice, above, below) = clip_split_rows(rendered_rows, opts.max_lines);
    let ell = if opts.ascii { "..." } else { "…" };
    if above > 0 {
        out.push(Line::from(Span::styled(
            format!(
                "{ell} {above} line{} above",
                if above == 1 { "" } else { "s" }
            ),
            palette.context_fg,
        )));
    }
    for row in slice {
        out.extend(row.lines.iter().cloned());
    }
    if below > 0 {
        let more = format!("{below} more line{}", if below == 1 { "" } else { "s" });
        if opts.show_expand_hint {
            out.push(Line::from(vec![
                Span::styled(
                    format!("{ell} ({more}, {total_logical_rows} total, "),
                    palette.context_fg,
                ),
                Span::styled(opts.expand_hint.to_string(), palette.dim_fg),
                Span::styled(" to expand)", palette.context_fg),
            ]));
        } else {
            out.push(Line::from(Span::styled(
                format!("{ell} ({more}, {total_logical_rows} total)"),
                palette.context_fg,
            )));
        }
    }
    out
}

struct SplitPaneCtx<'a> {
    numbered: bool,
    num_width: usize,
    ascii: bool,
    lang: Option<crate::markdown::highlight::Lang>,
    theme: &'a Theme,
    palette: &'a SplitPalette,
    wrap_max_lines: Option<usize>,
}

fn blank_split_pane(
    numbered: bool,
    num_width: usize,
    content_w: usize,
    ascii: bool,
    border_fg: Style,
) -> Vec<Span<'static>> {
    let gutter_sep = if ascii { ":" } else { "┊" };
    if numbered {
        vec![
            Span::raw(" ".repeat(num_width)),
            Span::styled(gutter_sep.to_string(), border_fg),
            Span::raw(" ".repeat(2 + content_w)),
        ]
    } else {
        vec![Span::raw(" ".repeat(2 + content_w))]
    }
}

fn render_split_skip_pane(
    numbered: bool,
    num_width: usize,
    content_w: usize,
    mid_hunk: bool,
    ascii: bool,
    palette: &SplitPalette,
) -> Vec<Span<'static>> {
    let gutter_sep = if ascii { ":" } else { "┊" };
    let rule_ch = if ascii { "-" } else { "┈" };
    let mut spans = Vec::new();
    if numbered {
        let glyph = if ascii {
            "."
        } else if mid_hunk {
            "⋯"
        } else {
            "…"
        };
        spans.push(Span::styled(format!("{glyph:>num_width$}"), palette.dim_fg));
        spans.push(Span::styled(gutter_sep.to_string(), palette.border_fg));
        if mid_hunk {
            spans.push(Span::raw("  "));
            spans.push(Span::styled(rule_ch.repeat(content_w), palette.border_fg));
        } else {
            spans.push(Span::raw(" ".repeat(2 + content_w)));
        }
    } else if mid_hunk {
        let lead = if ascii { ".." } else { "⋯ " };
        spans.push(Span::styled(lead.to_string(), palette.dim_fg));
        spans.push(Span::styled(rule_ch.repeat(content_w), palette.border_fg));
    } else {
        let lead = if ascii { ".." } else { "… " };
        spans.push(Span::styled(lead.to_string(), palette.dim_fg));
        spans.push(Span::raw(" ".repeat(content_w)));
    }
    spans
}

fn render_split_pane_cell(
    cell: &SplitCell,
    is_add: bool,
    content_w: usize,
    emph_ranges: &[std::ops::Range<usize>],
    carry: &mut crate::markdown::highlight::Carry,
    ctx: &SplitPaneCtx<'_>,
) -> Vec<Vec<Span<'static>>> {
    let clean = sanitize_diff_text(&cell.text);
    let fg = if !cell.changed {
        ctx.palette.dim_fg
    } else if is_add {
        ctx.palette.added_fg
    } else {
        ctx.palette.removed_fg
    };
    let bg = if !cell.changed {
        None
    } else if is_add {
        ctx.palette.added_bg
    } else {
        ctx.palette.removed_bg
    };
    let emph_bg = if is_add {
        ctx.palette.added_emphasis
    } else {
        ctx.palette.removed_emphasis
    };
    let fill_style = bg.map_or(Style::default(), |b| Style::default().bg(b.color));
    let sign_style = bg.map_or(fg, |b| fg.bg(b.color));
    let cont_style = bg.map_or(ctx.palette.dim_fg, |b| ctx.palette.dim_fg.bg(b.color));
    let marker_style = bg.map_or(ctx.palette.dim_fg, |b| ctx.palette.dim_fg.bg(b.color));
    let gutter_sep = if ctx.ascii { ":" } else { "┊" };
    let gutter_sep_style = if cell.changed {
        fg
    } else {
        ctx.palette.border_fg
    };
    let sign_str = if !cell.changed {
        "  "
    } else if is_add {
        "+ "
    } else {
        "- "
    };
    let cont_str = if ctx.ascii { "> " } else { "↳ " };
    let wrap_sym = if ctx.ascii { "\\" } else { "↵" };
    let ell = if ctx.ascii { "..." } else { "…" };

    let (styled_chars, next_carry) = highlight_split_chars(
        &clean,
        ctx.lang,
        *carry,
        ctx.theme,
        bg,
        emph_bg,
        if cell.changed { emph_ranges } else { &[] },
    );
    *carry = next_carry;

    let body_rows = if cell.changed {
        wrap_styled_chars_smart(
            &styled_chars,
            &WrapChunkConfig {
                content_w,
                max_chunks: ctx.wrap_max_lines,
                fill_style,
                wrap_sym,
                ell,
                marker_style,
            },
        )
    } else {
        vec![fit_styled_chars_with_ellipsis(
            &styled_chars,
            content_w,
            fill_style,
            ell,
            ctx.palette.dim_fg,
        )]
    };

    let num_str = cell.num.map_or(String::new(), |n| n.to_string());
    let num_width = ctx.num_width;
    body_rows
        .into_iter()
        .enumerate()
        .map(|(row_idx, body_spans)| {
            let mut spans = Vec::with_capacity(body_spans.len() + 3);
            if ctx.numbered {
                if row_idx == 0 {
                    spans.push(Span::styled(format!("{num_str:>num_width$}"), fg));
                } else {
                    spans.push(Span::raw(" ".repeat(num_width)));
                }
                spans.push(Span::styled(gutter_sep.to_string(), gutter_sep_style));
            }
            if row_idx == 0 {
                spans.push(Span::styled(sign_str.to_string(), sign_style));
            } else {
                spans.push(Span::styled(cont_str.to_string(), cont_style));
            }
            spans.extend(body_spans);
            spans
        })
        .collect()
}

/// Renders a diff side-by-side (`old │ new`) in a `dandavison/delta`-inspired layout:
/// strict two-column alignment with continuous center divider, similarity-based hunk pairing,
/// token-level multi-span emphasis, syntax highlighting over neutral-blended tints, intra-pane
/// word-aware wrapping for changed lines, ellipsis truncation for context lines, and anchored
/// `max_lines` windowing.
///
/// Returns `None` when the width cannot hold readable 20-column panes so the caller falls back
/// to unified diff rendering.
pub(crate) fn render_split_diff(opts: SplitDiffOptions<'_>) -> Option<Vec<Line<'static>>> {
    let parsed = parse_split_diff_input(opts.diff, opts.numbered);
    if parsed.is_empty() {
        return None;
    }

    let rows = build_split_rows(&parsed);
    let max_num = rows
        .iter()
        .filter_map(|r| match r {
            SplitRow::Pair { left, right, .. } => {
                let l = left.as_ref().and_then(|c| c.num).unwrap_or(0);
                let rt = right.as_ref().and_then(|c| c.num).unwrap_or(0);
                Some(l.max(rt))
            }
            SplitRow::Skip => None,
        })
        .max()
        .unwrap_or(0);
    let num_width = if opts.numbered {
        max_num.to_string().len().max(1)
    } else {
        0
    };
    let gutter_w = if opts.numbered { num_width + 3 } else { 2 };
    let sep_str = if opts.ascii { "| " } else { "│ " };
    let sep_w = sep_str.chars().count();
    let available = opts.width.saturating_sub(sep_w);
    let left_pane_w = available / 2;
    let right_pane_w = available.saturating_sub(left_pane_w);
    let left_content_w = left_pane_w.saturating_sub(gutter_w);
    let right_content_w = right_pane_w.saturating_sub(gutter_w);
    if left_content_w < SPLIT_MIN_CONTENT_WIDTH || right_content_w < SPLIT_MIN_CONTENT_WIDTH {
        return None;
    }

    let palette = build_split_palette(opts.theme);
    let lang = resolve_diff_lang(opts.file_path);

    let mut added_count = 0usize;
    let mut removed_count = 0usize;
    for row in &rows {
        if let SplitRow::Pair { left, right, .. } = row {
            if left.as_ref().is_some_and(|c| c.changed) {
                removed_count += 1;
            }
            if right.as_ref().is_some_and(|c| c.changed) {
                added_count += 1;
            }
        }
    }

    let ctx = SplitPaneCtx {
        numbered: opts.numbered,
        num_width,
        ascii: opts.ascii,
        lang,
        theme: opts.theme,
        palette: &palette,
        wrap_max_lines: opts.max_lines.map(|_| SPLIT_COLLAPSED_WRAP_MAX_LINES),
    };

    let mut left_carry = crate::markdown::highlight::Carry::None;
    let mut right_carry = crate::markdown::highlight::Carry::None;
    let mut prev_left_num: Option<usize> = None;
    let mut prev_right_num: Option<usize> = None;
    let mut rendered_rows: Vec<RenderedSplitRow> = Vec::with_capacity(rows.len());

    for (row_idx, row) in rows.iter().enumerate() {
        match row {
            SplitRow::Skip => {
                left_carry = crate::markdown::highlight::Carry::None;
                right_carry = crate::markdown::highlight::Carry::None;
                prev_left_num = None;
                prev_right_num = None;
                let mid_hunk = row_idx > 0 && row_idx + 1 < rows.len();
                let mut line_spans = render_split_skip_pane(
                    opts.numbered,
                    num_width,
                    left_content_w,
                    mid_hunk,
                    opts.ascii,
                    &palette,
                );
                line_spans.push(Span::styled(sep_str.to_string(), palette.border_fg));
                line_spans.extend(render_split_skip_pane(
                    opts.numbered,
                    num_width,
                    right_content_w,
                    mid_hunk,
                    opts.ascii,
                    &palette,
                ));
                rendered_rows.push(RenderedSplitRow {
                    lines: vec![Line::from(line_spans)],
                    changed: false,
                });
            }
            SplitRow::Pair {
                left,
                right,
                homologous,
            } => {
                if let Some(cell) = left.as_ref() {
                    if let (Some(prev), Some(curr)) = (prev_left_num, cell.num)
                        && curr != prev + 1
                    {
                        left_carry = crate::markdown::highlight::Carry::None;
                    }
                    prev_left_num = cell.num;
                }
                if let Some(cell) = right.as_ref() {
                    if let (Some(prev), Some(curr)) = (prev_right_num, cell.num)
                        && curr != prev + 1
                    {
                        right_carry = crate::markdown::highlight::Carry::None;
                    }
                    prev_right_num = cell.num;
                }

                let (left_emph, right_emph) = match (left, right) {
                    (Some(l), Some(r)) if *homologous && l.changed && r.changed => {
                        let l_clean = sanitize_diff_text(&l.text);
                        let r_clean = sanitize_diff_text(&r.text);
                        compute_intra_line_emphasis(&l_clean, &r_clean)
                    }
                    _ => (Vec::new(), Vec::new()),
                };

                let left_visual = left
                    .as_ref()
                    .map(|c| {
                        render_split_pane_cell(
                            c,
                            false,
                            left_content_w,
                            &left_emph,
                            &mut left_carry,
                            &ctx,
                        )
                    })
                    .unwrap_or_default();
                let right_visual = right
                    .as_ref()
                    .map(|c| {
                        render_split_pane_cell(
                            c,
                            true,
                            right_content_w,
                            &right_emph,
                            &mut right_carry,
                            &ctx,
                        )
                    })
                    .unwrap_or_default();

                let height = left_visual.len().max(right_visual.len()).max(1);
                let mut out_lines = Vec::with_capacity(height);
                for r in 0..height {
                    let mut spans = left_visual.get(r).cloned().unwrap_or_else(|| {
                        blank_split_pane(
                            opts.numbered,
                            num_width,
                            left_content_w,
                            opts.ascii,
                            palette.border_fg,
                        )
                    });
                    spans.push(Span::styled(sep_str.to_string(), palette.border_fg));
                    spans.extend(right_visual.get(r).cloned().unwrap_or_else(|| {
                        blank_split_pane(
                            opts.numbered,
                            num_width,
                            right_content_w,
                            opts.ascii,
                            palette.border_fg,
                        )
                    }));
                    out_lines.push(Line::from(spans));
                }

                let changed = left.as_ref().is_some_and(|c| c.changed)
                    || right.as_ref().is_some_and(|c| c.changed);
                rendered_rows.push(RenderedSplitRow {
                    lines: out_lines,
                    changed,
                });
            }
        }
    }

    Some(assemble_clipped_diff_lines(
        &rendered_rows,
        rows.len(),
        added_count,
        removed_count,
        &opts,
        &palette,
    ))
}

/// Renders a single-column unified diff using the same `delta`-inspired syntax highlighting,
/// tinted backgrounds, similarity-based token emphasis, word-aware wrapping, and anchored
/// `max_lines` windowing as [`render_split_diff`].
pub(crate) fn render_unified_diff(opts: SplitDiffOptions<'_>) -> Option<Vec<Line<'static>>> {
    let parsed = parse_split_diff_input(opts.diff, opts.numbered);
    if parsed.is_empty() {
        return None;
    }

    let rows = build_split_rows(&parsed);
    let max_num = rows
        .iter()
        .filter_map(|r| match r {
            SplitRow::Pair { left, right, .. } => {
                let l = left.as_ref().and_then(|c| c.num).unwrap_or(0);
                let rt = right.as_ref().and_then(|c| c.num).unwrap_or(0);
                Some(l.max(rt))
            }
            SplitRow::Skip => None,
        })
        .max()
        .unwrap_or(0);
    let num_width = if opts.numbered {
        max_num.to_string().len().max(1)
    } else {
        0
    };
    let gutter_w = if opts.numbered { num_width + 3 } else { 2 };
    if opts.width <= gutter_w + 4 {
        return None;
    }
    let content_w = opts.width - gutter_w;

    let palette = build_split_palette(opts.theme);
    let lang = resolve_diff_lang(opts.file_path);

    let mut added_count = 0usize;
    let mut removed_count = 0usize;
    for row in &rows {
        if let SplitRow::Pair { left, right, .. } = row {
            if left.as_ref().is_some_and(|c| c.changed) {
                removed_count += 1;
            }
            if right.as_ref().is_some_and(|c| c.changed) {
                added_count += 1;
            }
        }
    }

    let ctx = SplitPaneCtx {
        numbered: opts.numbered,
        num_width,
        ascii: opts.ascii,
        lang,
        theme: opts.theme,
        palette: &palette,
        wrap_max_lines: opts.max_lines.map(|_| SPLIT_COLLAPSED_WRAP_MAX_LINES),
    };

    let mut left_carry = crate::markdown::highlight::Carry::None;
    let mut right_carry = crate::markdown::highlight::Carry::None;
    let mut rendered_rows: Vec<RenderedSplitRow> = Vec::with_capacity(rows.len());

    let mut i = 0usize;
    while i < rows.len() {
        match &rows[i] {
            SplitRow::Skip => {
                left_carry = crate::markdown::highlight::Carry::None;
                right_carry = crate::markdown::highlight::Carry::None;
                let mid_hunk = i > 0 && i + 1 < rows.len();
                let spans = render_split_skip_pane(
                    opts.numbered,
                    num_width,
                    content_w,
                    mid_hunk,
                    opts.ascii,
                    &palette,
                );
                rendered_rows.push(RenderedSplitRow {
                    lines: vec![Line::from(spans)],
                    changed: false,
                });
                i += 1;
            }
            SplitRow::Pair {
                left: Some(ctx_cell),
                ..
            } if !ctx_cell.changed => {
                let mut carry = right_carry;
                let visual =
                    render_split_pane_cell(ctx_cell, false, content_w, &[], &mut carry, &ctx);
                left_carry = carry;
                right_carry = carry;
                rendered_rows.push(RenderedSplitRow {
                    lines: visual.into_iter().map(Line::from).collect(),
                    changed: false,
                });
                i += 1;
            }
            SplitRow::Pair { .. } => {
                // Collect a contiguous changed hunk and emit removed lines before added lines,
                // preserving homologous intra-line word emphasis for matched pairs.
                let mut removed_visuals = Vec::new();
                let mut added_visuals = Vec::new();
                while i < rows.len() {
                    let SplitRow::Pair {
                        left,
                        right,
                        homologous,
                    } = &rows[i]
                    else {
                        break;
                    };
                    let row_changed = left.as_ref().is_some_and(|c| c.changed)
                        || right.as_ref().is_some_and(|c| c.changed);
                    if !row_changed {
                        break;
                    }
                    let (left_emph, right_emph) = match (left, right) {
                        (Some(l), Some(r)) if *homologous => {
                            let l_clean = sanitize_diff_text(&l.text);
                            let r_clean = sanitize_diff_text(&r.text);
                            compute_intra_line_emphasis(&l_clean, &r_clean)
                        }
                        _ => (Vec::new(), Vec::new()),
                    };
                    if let Some(l) = left.as_ref() {
                        let lines = render_split_pane_cell(
                            l,
                            false,
                            content_w,
                            &left_emph,
                            &mut left_carry,
                            &ctx,
                        )
                        .into_iter()
                        .map(Line::from)
                        .collect();
                        removed_visuals.push(RenderedSplitRow {
                            lines,
                            changed: true,
                        });
                    }
                    if let Some(r) = right.as_ref() {
                        let lines = render_split_pane_cell(
                            r,
                            true,
                            content_w,
                            &right_emph,
                            &mut right_carry,
                            &ctx,
                        )
                        .into_iter()
                        .map(Line::from)
                        .collect();
                        added_visuals.push(RenderedSplitRow {
                            lines,
                            changed: true,
                        });
                    }
                    i += 1;
                }
                rendered_rows.extend(removed_visuals);
                rendered_rows.extend(added_visuals);
            }
        }
    }

    let logical_total = rendered_rows.len();
    Some(assemble_clipped_diff_lines(
        &rendered_rows,
        logical_total,
        added_count,
        removed_count,
        &opts,
        &palette,
    ))
}
