//! ANSI SGR transcript serializer for `fullscreenExitOutput: "transcript"` scrollback reprint.

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Line;

use super::layout::horizontal_gutter;
use super::startup_header::startup_header_lines;
use crate::tui::layout_cache::cached_transcript_layout;
use crate::tui::state::App;
use crate::tui::terminal::UiPalette;

/// Serializes the rendered transcript with ANSI SGR escape sequences for
/// `fullscreenExitOutput: "transcript"` scrollback reprint on exit.
pub(in crate::tui) fn serialize_transcript_for_exit(
    app: &App,
    width: u16,
    palette: UiPalette,
) -> String {
    let effective_appearance = app
        .host
        .theme_override
        .as_ref()
        .map_or(palette.terminal_appearance, |theme| theme.appearance);
    let active_theme = app.active_theme(effective_appearance);
    let width = width.max(1);
    let gutter = horizontal_gutter(width);
    let layout = cached_transcript_layout(app, width, gutter, effective_appearance);
    let mut out = String::new();
    if layout.startup_height > 0 {
        for line in startup_header_lines(app, usize::from(width), &active_theme) {
            append_ansi_line(&mut out, &line, None);
            out.push('\n');
        }
    }
    let mut prev_end = layout.startup_height;
    for block in &layout.blocks {
        while prev_end < block.start {
            out.push('\n');
            prev_end += 1;
        }
        let default_bg = block.background_spans.first().map(|&(_, _, bg)| bg);
        for line in block.lines.iter() {
            append_ansi_line(&mut out, line, line.style.bg.or(default_bg));
            out.push('\n');
        }
        prev_end = block.start.saturating_add(block.height);
    }
    out
}

fn append_ansi_line(out: &mut String, line: &Line<'_>, fallback_bg: Option<Color>) {
    for span in &line.spans {
        let mut style = line.style.patch(span.style);
        if style.bg.is_none() {
            style.bg = fallback_bg;
        }
        let sgr = style_to_sgr(style);
        if !sgr.is_empty() {
            out.push_str(&sgr);
            out.push_str(&span.content);
            out.push_str("\x1b[0m");
        } else {
            out.push_str(&span.content);
        }
    }
}

fn style_to_sgr(style: Style) -> String {
    use std::fmt::Write as _;
    let mut codes = String::new();
    let mut push_code = |part: &str| {
        if !codes.is_empty() {
            codes.push(';');
        }
        codes.push_str(part);
    };
    if style.add_modifier.contains(Modifier::BOLD) {
        push_code("1");
    }
    if style.add_modifier.contains(Modifier::DIM) {
        push_code("2");
    }
    if style.add_modifier.contains(Modifier::ITALIC) {
        push_code("3");
    }
    if style.add_modifier.contains(Modifier::UNDERLINED) {
        push_code("4");
    }
    if style.add_modifier.contains(Modifier::REVERSED) {
        push_code("7");
    }
    if style.add_modifier.contains(Modifier::CROSSED_OUT) {
        push_code("9");
    }
    if let Some(fg) = style.fg {
        append_ansi_color(&mut codes, fg, false);
    }
    if let Some(bg) = style.bg {
        append_ansi_color(&mut codes, bg, true);
    }
    if codes.is_empty() {
        String::new()
    } else {
        let mut sgr = String::with_capacity(codes.len() + 3);
        let _ = write!(sgr, "\x1b[{codes}m");
        sgr
    }
}

fn append_ansi_color(codes: &mut String, color: Color, background: bool) {
    use std::fmt::Write as _;
    let sep = if codes.is_empty() { "" } else { ";" };
    let base = if background { 48 } else { 38 };
    match color {
        Color::Reset => {}
        Color::Rgb(r, g, b) => {
            let _ = write!(codes, "{sep}{base};2;{r};{g};{b}");
        }
        Color::Indexed(idx) => {
            let _ = write!(codes, "{sep}{base};5;{idx}");
        }
        Color::Black => {
            let _ = write!(codes, "{sep}{}", if background { 40 } else { 30 });
        }
        Color::Red => {
            let _ = write!(codes, "{sep}{}", if background { 41 } else { 31 });
        }
        Color::Green => {
            let _ = write!(codes, "{sep}{}", if background { 42 } else { 32 });
        }
        Color::Yellow => {
            let _ = write!(codes, "{sep}{}", if background { 43 } else { 33 });
        }
        Color::Blue => {
            let _ = write!(codes, "{sep}{}", if background { 44 } else { 34 });
        }
        Color::Magenta => {
            let _ = write!(codes, "{sep}{}", if background { 45 } else { 35 });
        }
        Color::Cyan => {
            let _ = write!(codes, "{sep}{}", if background { 46 } else { 36 });
        }
        Color::Gray => {
            let _ = write!(codes, "{sep}{}", if background { 47 } else { 37 });
        }
        Color::DarkGray => {
            let _ = write!(codes, "{sep}{}", if background { 100 } else { 90 });
        }
        Color::LightRed => {
            let _ = write!(codes, "{sep}{}", if background { 101 } else { 91 });
        }
        Color::LightGreen => {
            let _ = write!(codes, "{sep}{}", if background { 102 } else { 92 });
        }
        Color::LightYellow => {
            let _ = write!(codes, "{sep}{}", if background { 103 } else { 93 });
        }
        Color::LightBlue => {
            let _ = write!(codes, "{sep}{}", if background { 104 } else { 94 });
        }
        Color::LightMagenta => {
            let _ = write!(codes, "{sep}{}", if background { 105 } else { 95 });
        }
        Color::LightCyan => {
            let _ = write!(codes, "{sep}{}", if background { 106 } else { 96 });
        }
        Color::White => {
            let _ = write!(codes, "{sep}{}", if background { 107 } else { 97 });
        }
    }
}
