//! Colored diff, context trimming, and word-level / side-by-side change highlighting.
//!
//! Ported from `legacy/pi/packages/coding-agent/src/modes/interactive/components/diff.ts`.

mod inline;
mod split;

pub use inline::render_diff_lines;
pub use inline::{render_diff_lines_with_width, replace_tabs};
pub use split::{SplitDiffOptions, render_split_diff, render_unified_diff};

fn is_diff_change_row(row: &str) -> bool {
    row.starts_with('+') || row.starts_with('-')
}

fn is_diff_skip_row(row: &str) -> bool {
    let trimmed = row.trim_start_matches(' ');
    row.starts_with(' ') && trimmed == "..."
}

fn diff_numbered_width(row: &str) -> Option<usize> {
    let bytes = row.as_bytes();
    if bytes.is_empty() || !matches!(bytes[0], b' ' | b'+' | b'-') {
        return None;
    }
    let rest = &row[1..];
    let space_idx = rest.find(' ')?;
    let num_field = &rest[..space_idx];
    let trimmed = num_field.trim_start_matches(' ');
    if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        Some(num_field.len())
    } else {
        None
    }
}

fn is_unified_header_row(row: &str) -> bool {
    row.starts_with("@@")
        || row.starts_with("---")
        || row.starts_with("+++")
        || row.starts_with("diff ")
        || row.starts_with("index ")
}

fn is_unified_change_row(row: &str) -> bool {
    (row.starts_with('+') && !row.starts_with("+++"))
        || (row.starts_with('-') && !row.starts_with("---"))
}

/// Trims a numbered Pi display diff or standard unified diff to keep at most `context` unchanged
/// rows on each side of every change, replacing omitted stretches with a `...` skip marker.
pub fn trim_diff_context(diff: &str, context: usize) -> String {
    let rows: Vec<&str> = diff.split('\n').collect();
    if let Some(width) = rows.iter().find_map(|row| diff_numbered_width(row)) {
        if !rows.iter().any(|row| is_diff_change_row(row)) {
            return diff.to_string();
        }
        let skip = format!(" {} ...", " ".repeat(width));
        let mut out: Vec<String> = Vec::with_capacity(rows.len());
        let mut index = 0usize;
        while index < rows.len() {
            if is_diff_change_row(rows[index]) {
                out.push(rows[index].to_string());
                index += 1;
                continue;
            }
            let start = index;
            while index < rows.len() && !is_diff_change_row(rows[index]) {
                index += 1;
            }
            let run = &rows[start..index];
            let lines: Vec<&str> = run
                .iter()
                .copied()
                .filter(|row| !is_diff_skip_row(row))
                .collect();
            let skipped = lines.len() < run.len();
            let after = if start > 0 { context } else { 0 };
            let before = if index < rows.len() { context } else { 0 };
            if !skipped && lines.len() <= after + before {
                for line in lines {
                    out.push(line.to_string());
                }
                continue;
            }
            for line in lines.iter().take(after) {
                out.push((*line).to_string());
            }
            out.push(skip.clone());
            let tail_start = lines.len().saturating_sub(before).max(after);
            for line in &lines[tail_start..] {
                out.push((*line).to_string());
            }
        }
        return out.join("\n");
    }

    if !rows.iter().any(|row| is_unified_change_row(row)) {
        return diff.to_string();
    }
    let mut out: Vec<String> = Vec::with_capacity(rows.len());
    let mut index = 0usize;
    let mut seen_change_in_hunk = false;
    while index < rows.len() {
        let row = rows[index];
        if is_unified_header_row(row) {
            seen_change_in_hunk = false;
            out.push(row.to_string());
            index += 1;
            continue;
        }
        if is_unified_change_row(row) {
            seen_change_in_hunk = true;
            out.push(row.to_string());
            index += 1;
            continue;
        }
        if !row.starts_with(' ') {
            out.push(row.to_string());
            index += 1;
            continue;
        }
        let start = index;
        while index < rows.len() && rows[index].starts_with(' ') {
            index += 1;
        }
        let has_following_change = index < rows.len() && is_unified_change_row(rows[index]);
        let run = &rows[start..index];
        let after = if seen_change_in_hunk { context } else { 0 };
        let before = if has_following_change { context } else { 0 };
        if run.len() <= after + before {
            for line in run {
                out.push((*line).to_string());
            }
            continue;
        }
        for line in run.iter().take(after) {
            out.push((*line).to_string());
        }
        if seen_change_in_hunk && has_following_change {
            out.push(" ...".to_string());
        }
        let tail_start = run.len().saturating_sub(before).max(after);
        for line in &run[tail_start..] {
            out.push((*line).to_string());
        }
    }
    out.join("\n")
}

/// Reusable side-by-side and unified syntax-highlighted diff renderer.
pub struct SplitDiffRenderer;

impl SplitDiffRenderer {
    pub fn render_split(
        opts: SplitDiffOptions<'_>,
    ) -> Option<Vec<ratatui_core::text::Line<'static>>> {
        render_split_diff(opts)
    }

    pub fn render_unified(
        opts: SplitDiffOptions<'_>,
    ) -> Option<Vec<ratatui_core::text::Line<'static>>> {
        render_unified_diff(opts)
    }
}

#[cfg(test)]
mod tests {
    use super::split::{SPLIT_EMPHASIS_MIN_CONTRAST, build_split_palette, contrast_ratio_rgb};
    use super::*;
    use crate::color::TerminalAppearance;
    use crate::theme::{FgToken, Theme, color_to_rgb};
    use ratatui_core::style::{Modifier, Style};
    use ratatui_core::text::Line;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn single_line_modification_highlights_changed_word_with_inverse_and_keeps_indent() {
        let theme = Theme::builtin_dark();
        let diff = " 1 fn demo() {\n-2     let count = 1;\n+2     let count = 2;\n 3 }";
        let lines = render_diff_lines(diff, &theme, " ");
        assert_eq!(lines.len(), 4);

        // Removed line (-2) and added line (+2) preserve plain common indent "    "
        // and apply REVERSED only to "1" and "2".
        let removed_reversed = lines[1]
            .spans
            .iter()
            .filter(|span| span.style.add_modifier.contains(Modifier::REVERSED))
            .map(|span| span.content.as_ref())
            .collect::<Vec<_>>();
        let added_reversed = lines[2]
            .spans
            .iter()
            .filter(|span| span.style.add_modifier.contains(Modifier::REVERSED))
            .map(|span| span.content.as_ref())
            .collect::<Vec<_>>();
        assert_eq!(removed_reversed, vec!["1"]);
        assert_eq!(added_reversed, vec!["2"]);
    }

    #[test]
    fn multi_line_hunk_renders_without_intra_line_pairing() {
        let theme = Theme::builtin_dark();
        let diff = "-1 alpha\n-2 beta\n+1 gamma";
        let lines = render_diff_lines(diff, &theme, "");
        assert_eq!(lines.len(), 3);
        for line in &lines {
            assert!(
                !line
                    .spans
                    .iter()
                    .any(|s| s.style.add_modifier.contains(Modifier::REVERSED))
            );
        }
        assert_eq!(
            lines[0].spans[0].style.fg,
            theme.fg_color(FgToken::ToolDiffRemoved)
        );
        assert_eq!(
            lines[2].spans[0].style.fg,
            theme.fg_color(FgToken::ToolDiffAdded)
        );
    }

    #[test]
    fn balanced_similar_multi_line_hunk_pairs_word_diffs_while_dissimilar_lines_stay_plain() {
        let theme = Theme::builtin_dark();
        let similar_diff = concat!(
            "-10     let width = rect.width;\n",
            "-11     let height = rect.height;\n",
            "+10     let width = area.width;\n",
            "+11     let height = area.height;"
        );
        let lines = render_diff_lines(similar_diff, &theme, " ");
        assert_eq!(lines.len(), 4);
        let reversed_per_line = lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .filter(|span| span.style.add_modifier.contains(Modifier::REVERSED))
                    .map(|span| span.content.as_ref())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            reversed_per_line,
            vec![vec!["rect"], vec!["rect"], vec!["area"], vec!["area"]]
        );

        let unrelated_diff =
            "-1 alpha_one()\n-2 beta_two()\n+1 completely_different\n+2 rewrite_all";
        let unrelated_lines = render_diff_lines(unrelated_diff, &theme, " ");
        assert_eq!(unrelated_lines.len(), 4);
        for line in &unrelated_lines {
            assert!(
                !line
                    .spans
                    .iter()
                    .any(|span| span.style.add_modifier.contains(Modifier::REVERSED))
            );
        }
    }

    #[test]
    fn hanging_indent_wrapping_aligns_continuation_rows_under_code_column() {
        let theme = Theme::builtin_dark();
        let diff = "+12 let greeting = \"hello world from hanging indent diff\";";
        let lines = render_diff_lines_with_width(diff, &theme, " ", Some(28));
        assert!(lines.len() >= 2);
        let first_text = lines[0].to_string();
        let second_text = lines[1].to_string();
        assert!(first_text.starts_with(" +12 "), "{first_text:?}");
        // Continuation row keeps 1-col card pad + 4-col gutter ("+12 ") = 5 leading spaces.
        assert!(second_text.starts_with("     "), "{second_text:?}");
        assert!(!second_text[5..].starts_with(' '), "{second_text:?}");
        for line in &lines {
            assert!(UnicodeWidthStr::width(line.to_string().as_str()) <= 28);
        }
    }

    #[test]
    fn split_diff_renders_two_panes_summary_bar_tints_and_anchors_budget() {
        let theme = Theme::builtin_dark();
        let diff = [
            " 1 fn main() {",
            " 2     let a = 1;",
            " 3     let b = 2;",
            "-4     let x = old_value();",
            "+4     let x = new_value();",
            " 5     println!(\"{x}\");",
            " 6 }",
        ]
        .join("\n");
        let lines = render_split_diff(SplitDiffOptions {
            diff: &diff,
            width: 84,
            theme: &theme,
            file_path: Some("src/main.rs"),
            max_lines: Some(3),
            numbered: true,
            show_expand_hint: true,
            expand_hint: "ctrl+o",
            ascii: false,
        })
        .expect("split diff should fit at width 84");

        let rendered: Vec<String> = lines.iter().map(ToString::to_string).collect();
        assert!(rendered[0].contains("↳ diff +1 -1 ["), "{}", rendered[0]);
        assert!(
            rendered
                .iter()
                .any(|l| l.contains("old_value") && l.contains("new_value") && l.contains('│')),
            "{rendered:#?}"
        );
        // Changed row carries tinted per-span background fill.
        let changed_line = lines
            .iter()
            .find(|l| l.to_string().contains("old_value"))
            .unwrap();
        assert!(changed_line.spans.iter().any(|s| s.style.bg.is_some()));
        // Budget clips above/below with expand hint.
        assert!(rendered.iter().any(|l| l.contains("more line")));
    }

    #[test]
    fn split_diff_returns_none_below_min_pane_width_and_handles_unnumbered_diffs() {
        let theme = Theme::builtin_dark();
        let narrow = render_split_diff(SplitDiffOptions {
            diff: "-1 old\n+1 new",
            width: 40,
            theme: &theme,
            file_path: None,
            max_lines: None,
            numbered: true,
            show_expand_hint: false,
            expand_hint: "ctrl+o",
            ascii: false,
        });
        assert!(narrow.is_none());

        let unnumbered = render_split_diff(SplitDiffOptions {
            diff: "diff --git a/x.ts b/x.ts\n--- a/x.ts\n+++ b/x.ts\n@@ -1,2 +1,2 @@\n-const a = 1;\n+const a = 2;",
            width: 80,
            theme: &theme,
            file_path: Some("x.ts"),
            max_lines: None,
            numbered: false,
            show_expand_hint: false,
            expand_hint: "ctrl+o",
            ascii: false,
        })
        .expect("unnumbered split diff");
        let text = unnumbered
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("↳ diff +1 -1"), "{text}");
        assert!(!text.contains("diff --git"), "{text}");
        assert!(
            text.contains("const a = 1;") && text.contains("const a = 2;"),
            "{text}"
        );
    }

    fn center_divider_col(line: &Line<'_>) -> Option<usize> {
        let mut col = 0usize;
        for span in &line.spans {
            if span.content.as_ref() == "│ " {
                return Some(col);
            }
            col += UnicodeWidthStr::width(span.content.as_ref());
        }
        None
    }

    #[test]
    fn split_diff_keeps_strict_two_columns_with_intra_pane_word_wrap_and_context_ellipsis() {
        let theme = Theme::builtin_dark();
        // Mirrors the exact Go struct literal & test-count diff shapes where wide rows previously
        // broke out of two-column mode and context lines were hard-clipped without ellipsis.
        let diff = [
            "    ...",
            " 24   {InterfaceID: \"1854386897002632\", Domain: \"onecampaign\", Action: \"a-very-long-context-action\"}",
            "+25   {InterfaceID: \"1882203340909568\", Domain: \"onecampaign\", Action: \"available-combination-get\", Title: \"获取标准项目可用投放策略组合\", Method: \"GET\", Location: \"query\"}",
            " 26   {InterfaceID: \"1853917265501184\", Domain: \"onecampaign\", Action: \"another-long-context-action\"}",
            "    ...",
            "-28   // AD 292 个、代理商 65 个、品牌 4 个、EBP 45 个、千川 171 个。",
            "+28   // AD 293 个、代理商 65 个、品牌 4 个、EBP 45 个、千川 171 个。",
            "-29   if len(Interfaces) != 577 {",
            "+29   if len(Interfaces) != 578 {",
            "-30       t.Fatalf(\"expected 577 interfaces, got %d\", len(Interfaces))",
            "+30       t.Fatalf(\"expected 578 interfaces, got %d\", len(Interfaces))",
            " 31   }",
        ]
        .join("\n");

        let width = 97; // odd width to exercise exact odd-width pane splitting too
        let lines = render_split_diff(SplitDiffOptions {
            diff: &diff,
            width,
            theme: &theme,
            file_path: Some("internal/catalog/catalog_test.go"),
            max_lines: None,
            numbered: true,
            show_expand_hint: false,
            expand_hint: "ctrl+o",
            ascii: false,
        })
        .expect("split diff should render at width 97");

        // Skip summary line (row 0); every diff body row must share exact width & divider column.
        let body = &lines[1..];
        let expected_col = center_divider_col(&body[0]).expect("divider on first row");
        for (idx, line) in body.iter().enumerate() {
            let rendered = line.to_string();
            let row_w = UnicodeWidthStr::width(rendered.as_str());
            assert_eq!(
                row_w, width,
                "row {idx} width mismatch ({row_w} != {width}): {rendered:?}"
            );
            assert_eq!(
                center_divider_col(line),
                Some(expected_col),
                "row {idx} broke center divider alignment: {rendered:?}"
            );
            assert!(
                !rendered.contains('▌'),
                "row {idx} should not render legacy ▌ bar: {rendered:?}"
            );
        }

        let body_text: Vec<String> = body.iter().map(ToString::to_string).collect();
        // Long context lines show ellipsis instead of silent hard clip.
        assert!(
            body_text
                .iter()
                .any(|l| l.contains("1854386897002632") && l.contains('…')),
            "{body_text:#?}"
        );
        // Long changed lines wrap inside their own pane with ↵ end and ↳ continuation markers.
        assert!(
            body_text
                .iter()
                .any(|l| l.contains('↵') && l.contains("1882203340909568")),
            "{body_text:#?}"
        );
        assert!(
            body_text
                .iter()
                .any(|l| l.contains("↳ ") && l.contains("Location:")),
            "expected word-aware wrap keeping `Location:` intact:\n{}",
            body_text.join("\n")
        );
        // Mid-hunk skip renders dotted rules across both panes while leading skip stays subtle.
        assert!(
            body_text[0].contains('…') && !body_text[0].contains('┈'),
            "{}",
            body_text[0]
        );
        assert!(
            body_text.iter().any(|l| l.contains('⋯') && l.contains('┈')),
            "{body_text:#?}"
        );
    }

    #[test]
    fn split_diff_highlights_whole_tokens_multi_edits_cjk_and_preserves_contrast() {
        let theme = Theme::builtin_dark();
        let diff = [
            "-28   // 共292个、代理商 65 个",
            "+28   // 共293个、代理商 65 个",
            "-29   if len(Interfaces) != 577 {",
            "+29   if len(Interfaces) != 578 {",
            "-30   call(alpha, unchanged, beta)",
            "+30   call(gamma, unchanged, delta)",
        ]
        .join("\n");

        let lines = render_split_diff(SplitDiffOptions {
            diff: &diff,
            width: 110,
            theme: &theme,
            file_path: Some("catalog_test.go"),
            max_lines: None,
            numbered: true,
            show_expand_hint: false,
            expand_hint: "ctrl+o",
            ascii: false,
        })
        .expect("split diff");

        let palette = build_split_palette(&theme);
        let added_emph = palette.added_emphasis.expect("dark added emphasis");
        let removed_emph = palette.removed_emphasis.expect("dark removed emphasis");

        let bold_emph_texts = |needle: &str| -> Vec<(String, Style)> {
            let line = lines
                .iter()
                .find(|l| l.to_string().contains(needle))
                .unwrap_or_else(|| panic!("missing line containing {needle}"));
            line.spans
                .iter()
                .filter(|s| s.style.add_modifier.contains(Modifier::BOLD))
                .map(|s| (s.content.to_string(), s.style))
                .collect()
        };

        // CJK + digits split cleanly so ONLY `292` and `293` are bold-emphasized.
        let cjk_emph = bold_emph_texts("292");
        assert_eq!(
            cjk_emph.iter().map(|(t, _)| t.as_str()).collect::<Vec<_>>(),
            vec!["292", "293"]
        );

        // Numeric tokens `577` and `578` highlight as full tokens (not just `7`/`8`) and keep
        // WCAG AA (>= 4.5:1) contrast even though Go numbers use green syntax foreground.
        let num_emph = bold_emph_texts("577");
        assert_eq!(
            num_emph.iter().map(|(t, _)| t.as_str()).collect::<Vec<_>>(),
            vec!["577", "578"]
        );
        assert_eq!(num_emph[0].1.bg, Some(removed_emph.color));
        assert_eq!(num_emph[1].1.bg, Some(added_emph.color));
        let fg_578 = num_emph[1]
            .1
            .fg
            .and_then(color_to_rgb)
            .expect("rgb fg on 578");
        assert!(
            contrast_ratio_rgb(fg_578, added_emph.rgb) >= SPLIT_EMPHASIS_MIN_CONTRAST,
            "578 contrast too low: {:.2}",
            contrast_ratio_rgb(fg_578, added_emph.rgb)
        );

        // Multiple edits on one line produce separate emphasis spans without highlighting `, unchanged, `.
        let multi_emph = bold_emph_texts("alpha");
        assert_eq!(
            multi_emph
                .iter()
                .map(|(t, _)| t.as_str())
                .collect::<Vec<_>>(),
            vec!["alpha", "beta", "gamma", "delta"]
        );
    }

    #[test]
    fn split_diff_aligns_hunks_by_similarity_and_leaves_pure_inserts_unpaired() {
        let theme = Theme::builtin_dark();
        let diff = [
            " 9 fn demo() {",
            "-10     let count = 1;",
            "+10     // explain count update",
            "+11     let count = 2;",
            " 11 }",
        ]
        .join("\n");

        let lines = render_split_diff(SplitDiffOptions {
            diff: &diff,
            width: 96,
            theme: &theme,
            file_path: Some("src/lib.rs"),
            max_lines: None,
            numbered: true,
            show_expand_hint: false,
            expand_hint: "ctrl+o",
            ascii: false,
        })
        .expect("split diff");

        // Line 9 is right-aligned to match 2-digit line numbers (` 9┊`).
        let row_9 = lines
            .iter()
            .find(|l| l.to_string().contains("fn demo()"))
            .unwrap()
            .to_string();
        assert!(
            row_9.starts_with(" 9┊"),
            "expected right-aligned line 9: {row_9:?}"
        );

        // Purely inserted comment stays on right pane while left pane is empty.
        let comment_row = lines
            .iter()
            .find(|l| l.to_string().contains("// explain count update"))
            .unwrap()
            .to_string();
        let (left_half, right_half) = comment_row.split_once('│').unwrap();
        assert!(
            !left_half.contains("let count"),
            "comment row should not mispair with modified line: {comment_row:?}"
        );
        assert!(right_half.contains("10┊+"));

        // `let count = 1;` and `let count = 2;` align on the same row with `1`/`2` bold-emphasized.
        let pair_row = lines
            .iter()
            .find(|l| l.to_string().contains("let count = 1;"))
            .unwrap();
        assert!(pair_row.to_string().contains("let count = 2;"));
        let emph: Vec<&str> = pair_row
            .spans
            .iter()
            .filter(|s| s.style.add_modifier.contains(Modifier::BOLD))
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(emph, vec!["1", "2"]);
    }

    #[test]
    fn split_palette_keeps_pure_crimson_and_emerald_tints_with_legible_contrast() {
        for theme in [Theme::builtin_dark(), Theme::builtin_light()] {
            let p = build_split_palette(&theme);
            let added_bg = p.added_bg.expect("added bg");
            let removed_bg = p.removed_bg.expect("removed bg");
            let added_emph = p.added_emphasis.expect("added emph");
            let removed_emph = p.removed_emphasis.expect("removed emph");
            let text_rgb = theme.fg_token_rgb(FgToken::Text).expect("text rgb");

            // Removed tint must be genuinely reddish (never polluted by green ToolSuccessBg).
            assert!(
                removed_bg.rgb.0 > removed_bg.rgb.1 + 10,
                "removed_bg should lean crimson, got {:?}",
                removed_bg.rgb
            );
            assert!(
                added_bg.rgb.1 > added_bg.rgb.0 + 8,
                "added_bg should lean emerald, got {:?}",
                added_bg.rgb
            );
            assert_ne!(added_bg.rgb, added_emph.rgb);
            assert_ne!(removed_bg.rgb, removed_emph.rgb);

            for (label, bg) in [
                ("added_bg", added_bg),
                ("removed_bg", removed_bg),
                ("added_emph", added_emph),
                ("removed_emph", removed_emph),
            ] {
                let ratio = contrast_ratio_rgb(text_rgb, bg.rgb);
                assert!(
                    ratio >= 4.5,
                    "{:?} {label} contrast with Text too low: {ratio:.2} (fg={text_rgb:?}, bg={:?})",
                    theme.appearance,
                    bg.rgb
                );
            }
        }

        // ANSI-only themes without RGB backgrounds fall back to REVERSED | BOLD emphasis.
        let ansi_theme = Theme::system_ansi(TerminalAppearance::Dark);
        let lines = render_split_diff(SplitDiffOptions {
            diff: "-1 let x = 10;\n+1 let x = 20;",
            width: 80,
            theme: &ansi_theme,
            file_path: Some("a.rs"),
            max_lines: None,
            numbered: true,
            show_expand_hint: false,
            expand_hint: "ctrl+o",
            ascii: false,
        })
        .expect("ansi split diff");
        let changed = lines
            .iter()
            .find(|l| l.to_string().contains("let x = 10;"))
            .unwrap();
        let reversed: Vec<&str> = changed
            .spans
            .iter()
            .filter(|s| s.style.add_modifier.contains(Modifier::REVERSED))
            .map(|s| s.content.as_ref())
            .collect();
        assert_eq!(reversed, vec!["10", "20"]);
    }

    #[test]
    fn unified_delta_diff_renders_narrow_tints_wrapping_and_multi_hunk_separator() {
        let theme = Theme::builtin_dark();
        let diff = [
            "diff --git a/demo.go b/demo.go",
            "--- a/demo.go",
            "+++ b/demo.go",
            "@@ -1,2 +1,2 @@",
            "-if len(items) != 577 {",
            "+if len(items) != 578 {",
            "@@ -20,2 +20,2 @@",
            "-return \"short\"",
            "+return \"a very long replacement string that must soft wrap cleanly inside narrow width\"",
        ]
        .join("\n");

        let width = 48;
        let lines = render_unified_diff(SplitDiffOptions {
            diff: &diff,
            width,
            theme: &theme,
            file_path: Some("demo.go"),
            max_lines: None,
            numbered: false,
            show_expand_hint: false,
            expand_hint: "ctrl+o",
            ascii: false,
        })
        .expect("unified delta diff");

        let rendered: Vec<String> = lines.iter().map(ToString::to_string).collect();
        assert!(rendered[0].contains("↳ diff +2 -2"), "{}", rendered[0]);
        assert!(rendered.iter().any(|l| l.contains('┈')), "{rendered:#?}");
        assert!(
            rendered.iter().any(|l| l.contains('↵')) && rendered.iter().any(|l| l.contains("↳ ")),
            "{rendered:#?}"
        );
        for (idx, line) in lines[1..].iter().enumerate() {
            let w = UnicodeWidthStr::width(line.to_string().as_str());
            assert_eq!(w, width, "unified row {idx} width {w} != {width}: {line}");
        }
        let line_577 = lines
            .iter()
            .find(|l| l.to_string().contains("577"))
            .unwrap();
        assert!(
            line_577
                .spans
                .iter()
                .any(|s| s.content.as_ref() == "577"
                    && s.style.add_modifier.contains(Modifier::BOLD))
        );
    }
}
