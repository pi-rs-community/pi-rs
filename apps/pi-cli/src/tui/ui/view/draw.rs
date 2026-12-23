//! Main Ratatui frame rendering pipeline: transcript, overlays, composer, command palette, and footer.

use std::path::Path;
use std::time::Instant;

use pi_coding::ProjectTrustOption;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Wrap};
use unicode_width::UnicodeWidthStr;

use super::layout::{
    UiAreas, context_window, has_host_error_status, horizontal_gutter, inset, status_tone, ui_areas,
};
use super::rich_items::working_status_line_for_app;
use super::startup_header::draw_startup_header;
use crate::tui::bottom_pane::{BottomPaneView, draw_bottom_pane_view};
use crate::tui::commands::{
    CommandSuggestion, cached_suggestions_for_app, command_query, model_query, resume_query,
};
use crate::tui::components::SelectionList;
use crate::tui::components::scrollbar;
use crate::tui::components::selector_chrome::{
    arrow_select_row, dynamic_border_line, key_hints_line,
};
use crate::tui::layout_cache::cached_transcript_layout;
use crate::tui::search;
use crate::tui::state::App;
use crate::tui::terminal::{TerminalAppearance, UiPalette};
use crate::tui::text_selection::ScreenTextSurface;
use crate::tui::transcript::truncate_end;
use crate::tui::{footer, theme};

fn draw_effective_footer(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    palette: UiPalette,
) {
    use pi_plugin::ratatui::TuiRegionPlacement as RP;
    if area.is_empty() {
        return;
    }
    let tui_footer_h =
        crate::tui::ratatui_host::tui_regions_height(app, RP::Footer, area.width, area.height);
    if tui_footer_h > 0 {
        let show_err = has_host_error_status(app) && area.height > tui_footer_h;
        let region_area = Rect::new(area.x, area.y, area.width, tui_footer_h);
        crate::tui::ratatui_host::draw_tui_regions(
            app,
            RP::Footer,
            region_area,
            frame.buffer_mut(),
        );
        if show_err {
            let active_theme = app.active_theme(palette.terminal_appearance);
            let err_style = active_theme.fg(theme::FgToken::Error);
            let err_row = Rect::new(area.x, area.y.saturating_add(tui_footer_h), area.width, 1);
            frame.render_widget(
                Paragraph::new(Line::from(Span::styled(app.status.trim(), err_style))),
                err_row,
            );
        }
    } else {
        draw_footer(frame, area, app, palette);
    }
}

pub(in crate::tui) fn draw(frame: &mut ratatui::Frame<'_>, app: &App, palette: UiPalette) {
    let _ = draw_with_areas(frame, app, palette);
}

pub(in crate::tui) fn draw_with_areas(
    frame: &mut ratatui::Frame<'_>,
    app: &App,
    palette: UiPalette,
) -> UiAreas {
    draw_with_areas_and_cursor_mode_into_surface(
        frame,
        app,
        palette,
        crate::tui::terminal::hardware_cursor_enabled(),
        None,
    )
}

#[cfg(test)]
pub(in crate::tui) fn draw_with_areas_and_cursor_mode(
    frame: &mut ratatui::Frame<'_>,
    app: &App,
    palette: UiPalette,
    show_hardware_cursor: bool,
) -> UiAreas {
    draw_with_areas_and_cursor_mode_into_surface(frame, app, palette, show_hardware_cursor, None)
}

fn draw_stacked_region_slot(
    frame: &mut ratatui::Frame<'_>,
    app: &App,
    ext_placement: pi_plugin::UiRegionPlacement,
    tui_placement: pi_plugin::ratatui::TuiRegionPlacement,
    area: Rect,
) {
    if area.is_empty() {
        return;
    }
    let ui = &app.host.extension_surface;
    let ext_h = ui.height(ext_placement, area.height);
    if ext_h > 0 {
        ui.draw_regions(
            frame,
            ext_placement,
            Rect::new(area.x, area.y, area.width, ext_h),
        );
    }
    if area.height > ext_h {
        let tui_rect = Rect::new(
            area.x,
            area.y.saturating_add(ext_h),
            area.width,
            area.height.saturating_sub(ext_h),
        );
        crate::tui::ratatui_host::draw_tui_regions(
            app,
            tui_placement,
            tui_rect,
            frame.buffer_mut(),
        );
    }
}

pub(in crate::tui) fn draw_with_areas_and_cursor_mode_into_surface(
    frame: &mut ratatui::Frame<'_>,
    app: &App,
    palette: UiPalette,
    show_hardware_cursor: bool,
    surface_out: Option<&mut ScreenTextSurface>,
) -> UiAreas {
    use pi_plugin::UiRegionPlacement as P;
    use pi_plugin::ratatui::TuiRegionPlacement as RP;

    let root = frame.area();
    app.host.last_tui_region_areas.borrow_mut().clear();
    app.host.last_plugin_popover_area.set(Rect::default());
    app.host.last_plugin_bottom_pane_area.set(Rect::default());
    app.viewport.appearance.set(palette.terminal_appearance);
    app.viewport
        .has_terminal_background
        .set(palette.has_background());
    app.viewport.terminal_colors.set(palette.terminal_colors);
    let effective_appearance = app.effective_appearance();
    let palette =
        palette.with_effective_appearance(effective_appearance, app.host.theme_override.is_some());
    let active_theme = app.active_theme(effective_appearance);
    app.host.extension_surface.set_palette(palette);
    app.host
        .extension_surface
        .set_theme(std::sync::Arc::clone(&active_theme));
    if root.is_empty() {
        if let Some(surface) = surface_out {
            surface.capture_into(frame.buffer_mut());
        }
        return UiAreas::default();
    }

    let rendered_areas = if let Some(prompt) = &app.modal.trust_prompt
        && app.active_bottom_view() != Some(BottomPaneView::Trust)
    {
        draw_project_trust_prompt_with_theme(
            frame,
            &prompt.cwd,
            &prompt.options,
            prompt.selected,
            &active_theme,
        );
        UiAreas::default()
    } else {
        let mut areas = ui_areas(root, app);
        let ui = &app.host.extension_surface;
        draw_stacked_region_slot(frame, app, P::Header, RP::Header, areas.header);
        draw_transcript(frame, areas.transcript, app, areas.gutter, palette);
        draw_stacked_region_slot(
            frame,
            app,
            P::AboveEditor,
            RP::AboveEditor,
            areas.above_editor,
        );
        let composer_cursor = if let Some(view) = app.active_bottom_view() {
            draw_bottom_pane_view(frame, areas.composer, app, view, palette);
            None
        } else {
            let suggestions = cached_suggestions_for_app(app);
            if !areas.context.is_empty() {
                draw_context_panel(frame, areas.context, app, &suggestions, palette);
            }
            let cursor = if ui.height(P::Editor, root.height) > 0 {
                ui.draw_regions(frame, P::Editor, areas.composer);
                let has_wide = buffer_area_has_wide_glyph(frame.buffer_mut(), areas.composer);
                let prev_had_wide = app.composer.had_wide_glyphs.replace(has_wide);
                if has_wide || prev_had_wide {
                    force_update_non_trailing_cells(frame.buffer_mut(), areas.composer);
                }
                None
            } else {
                draw_composer_with_cursor(frame, areas.composer, app, palette)
            };
            draw_stacked_region_slot(
                frame,
                app,
                P::BelowEditor,
                RP::BelowEditor,
                areas.below_editor,
            );
            cursor
        };
        if ui.has_custom_footer() {
            ui.draw_regions(frame, P::Footer, areas.footer);
        } else {
            draw_effective_footer(frame, areas.footer, app, palette);
        }
        if app.active_bottom_view().is_none() {
            ui.draw_overlays(frame);
        }
        areas.ime_cursor = if app.active_bottom_view().is_none() && ui.has_focused_region() {
            ui.ime_cursor_position()
        } else {
            composer_cursor
        };
        areas
    };

    if let Some(overlay) = &app.host.plugin_overlay
        && let pi_plugin::ratatui::TuiOverlayPlacement::Popover {
            anchor_x,
            anchor_y,
            max_width,
            max_height,
            ..
        } = overlay.placement()
    {
        let pop_rect = crate::tui::ratatui_host::compute_popover_rect(
            root, anchor_x, anchor_y, max_width, max_height,
        );
        if !pop_rect.is_empty() {
            app.host.last_plugin_popover_area.set(pop_rect);
            frame.render_widget(ratatui::widgets::Clear, pop_rect);
            let md_app = app.effective_markdown_appearance(effective_appearance);
            let host = crate::tui::ratatui_host::CliTuiHost::new(
                app,
                &active_theme,
                effective_appearance,
                md_app,
                None,
            );
            overlay.render(pop_rect, frame.buffer_mut(), &host);
            app.host.extension_surface.occlude_graphics(pop_rect);
        }
    }

    if let Some(canvas_bg) = active_theme.canvas_bg() {
        paint_canvas_background(
            frame.buffer_mut(),
            canvas_bg,
            active_theme.fg_color(theme::FgToken::Text),
        );
    }

    if show_hardware_cursor
        && !app.has_active_plugin_popover()
        && let Some(pos) = rendered_areas.ime_cursor
        && pos.x >= root.x
        && pos.x < root.right()
        && pos.y >= root.y
        && pos.y < root.bottom()
    {
        let buf = frame.buffer_mut();
        let is_wide = {
            let cell = &mut buf[(pos.x, pos.y)];
            cell.set_style(cell.style().remove_modifier(Modifier::REVERSED));
            let sym = cell.symbol();
            !sym.is_ascii() && UnicodeWidthStr::width(sym) > 1
        };
        if is_wide && pos.x + 1 < root.right() {
            let trailing = &mut buf[(pos.x + 1, pos.y)];
            trailing.set_style(trailing.style().remove_modifier(Modifier::REVERSED));
        }
        frame.set_cursor_position(pos);
    }

    // Single-pass ScreenTextSurface capture BEFORE painting selection highlights so we neither
    // scan the terminal buffer twice per frame nor capture selection-reversed cells.
    if let Some(surface) = surface_out {
        surface.capture_into(frame.buffer_mut());
        if let Some(selection) = app.viewport.screen_selection {
            surface.paint(frame.buffer_mut(), selection);
        }
    } else if let Some(selection) = app.viewport.screen_selection {
        let surface = ScreenTextSurface::capture(frame.buffer_mut());
        surface.paint(frame.buffer_mut(), selection);
    }

    if let Some(message) = app.active_flash(Instant::now()) {
        draw_flash_toast(frame, root, message, &active_theme);
    }
    guard_styled_wide_glyph_trailing_cells(frame.buffer_mut());
    rendered_areas
}

fn paint_canvas_background(
    buf: &mut ratatui::buffer::Buffer,
    canvas_bg: Color,
    default_fg: Option<Color>,
) {
    for cell in &mut buf.content {
        if cell.bg == Color::Reset {
            cell.set_bg(canvas_bg);
        }
        if cell.fg == Color::Reset
            && let Some(fg) = default_fg
        {
            cell.set_fg(fg);
        }
    }
}

/// Returns true if any cell in `area` holds a wide (multi-column, e.g. CJK/emoji) glyph.
/// Single-column Unicode box-drawing characters (such as Starline's editor borders) return false.
fn buffer_area_has_wide_glyph(buf: &ratatui::buffer::Buffer, area: Rect) -> bool {
    let clamped = area.intersection(buf.area);
    let buf_width = usize::from(buf.area.width);
    if clamped.is_empty() || buf_width == 0 {
        return false;
    }
    let start_x = usize::from(clamped.x.saturating_sub(buf.area.x));
    let end_x = usize::from(clamped.right().saturating_sub(buf.area.x));
    let start_y = usize::from(clamped.y.saturating_sub(buf.area.y));
    let end_y = usize::from(clamped.bottom().saturating_sub(buf.area.y));
    for row in buf
        .content
        .chunks_exact(buf_width)
        .take(end_y)
        .skip(start_y)
    {
        for cell in &row[start_x..end_x] {
            let sym = cell.symbol();
            if !sym.is_ascii() && UnicodeWidthStr::width(sym) > 1 {
                return true;
            }
        }
    }
    false
}

/// Force-emit non-trailing cells across an active editor region so terminals such as
/// xterm.js / VS Code clear orphaned trailing halves of deleted wide CJK/emoji glyphs
/// even when the replacement cell is narrower or unstyled.
fn force_update_non_trailing_cells(buf: &mut ratatui::buffer::Buffer, area: Rect) {
    let clamped = area.intersection(buf.area);
    for y in clamped.y..clamped.bottom() {
        let mut x = clamped.x;
        while x < clamped.right() {
            let cell = &mut buf[(x, y)];
            let sym = cell.symbol();
            let width = if sym.is_ascii() {
                1u16
            } else {
                u16::try_from(UnicodeWidthStr::width(sym).max(1)).unwrap_or(1)
            };
            if cell.diff_option == ratatui::buffer::CellDiffOption::None {
                cell.set_diff_option(ratatui::buffer::CellDiffOption::AlwaysUpdate);
            }
            x = x.saturating_add(width);
        }
    }
}

/// Work around `ratatui-core`'s `BufferDiff` skipping an unchanged trailing blank cell when a
/// wide character is overwritten by a narrower cell whose *new* style is visible on blanks
/// (`REVERSED`, `UNDERLINED`, `CROSSED_OUT`, blink, or non-reset `bg`).
///
/// In xterm.js (VS Code integrated terminal), overwriting the left half of a 2-column CJK
/// character with a 1-column `REVERSED` block cursor erases the orphaned right half using the
/// active `SGR 7` attribute, leaving permanent white blocks unless the right half is explicitly
/// redrawn with its un-reversed style.
pub(in crate::tui) fn guard_styled_wide_glyph_trailing_cells(buf: &mut ratatui::buffer::Buffer) {
    const VISIBLE_ON_BLANK: Modifier = Modifier::REVERSED
        .union(Modifier::UNDERLINED)
        .union(Modifier::SLOW_BLINK)
        .union(Modifier::RAPID_BLINK)
        .union(Modifier::CROSSED_OUT);

    let width = usize::from(buf.area.width);
    if width < 2 || buf.area.height == 0 {
        return;
    }
    for row in buf.content.chunks_exact_mut(width) {
        let mut x = 0usize;
        while x < width {
            let cell = &row[x];
            let bleeds = cell.diff_option != ratatui::buffer::CellDiffOption::Skip
                && (cell.bg != Color::Reset || cell.modifier.intersects(VISIBLE_ON_BLANK));
            if !bleeds {
                x += 1;
                continue;
            }
            let cell_bg = cell.bg;
            let cell_vis = cell.modifier & VISIBLE_ON_BLANK;
            let sym = cell.symbol();
            let cell_width = if sym.len() == 1 && sym.as_bytes()[0].is_ascii() {
                1usize
            } else {
                UnicodeWidthStr::width(sym).max(1)
            };
            let next_x = x.saturating_add(cell_width);
            if next_x < width {
                let next = &mut row[next_x];
                if next.diff_option == ratatui::buffer::CellDiffOption::None
                    && (next.bg != cell_bg || (next.modifier & VISIBLE_ON_BLANK) != cell_vis)
                {
                    next.set_diff_option(ratatui::buffer::CellDiffOption::AlwaysUpdate);
                }
            }
            x = next_x;
        }
    }
}

fn draw_flash_toast(
    frame: &mut ratatui::Frame<'_>,
    root: Rect,
    message: &str,
    active_theme: &theme::Theme,
) {
    if root.width < 3 || root.height == 0 {
        return;
    }
    let label = truncate_end(&format!(" {message} "), usize::from(root.width));
    let width = u16::try_from(UnicodeWidthStr::width(label.as_str())).unwrap_or(root.width);
    let x = root.right().saturating_sub(width);
    let toast_area = Rect::new(x, root.y, width, 1);
    let mut style = Style::default().add_modifier(Modifier::REVERSED);
    if let Some(fg) = active_theme.fg_color(theme::FgToken::Text) {
        style = style.fg(fg);
    }
    if let Some(bg) = active_theme.canvas_bg() {
        style = style.bg(bg);
    }
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(label, style))),
        toast_area,
    );
}

pub(in crate::tui) fn draw_project_trust_prompt(
    frame: &mut ratatui::Frame<'_>,
    cwd: &Path,
    options: &[ProjectTrustOption],
    selected: usize,
) {
    let theme = theme::Theme::system(TerminalAppearance::Dark);
    draw_project_trust_prompt_with_theme(frame, cwd, options, selected, &theme);
}

fn draw_project_trust_prompt_with_theme(
    frame: &mut ratatui::Frame<'_>,
    cwd: &Path,
    options: &[ProjectTrustOption],
    selected: usize,
    active_theme: &theme::Theme,
) {
    let root = frame.area();
    frame.render_widget(Clear, root);
    let area = inset(root, horizontal_gutter(root.width));
    let width = usize::from(area.width);
    let mut lines = vec![
        dynamic_border_line(area.width, theme::FgToken::Border, active_theme),
        Line::from(vec![
            Span::raw(" "),
            Span::styled(
                "Trust project folder?",
                active_theme
                    .fg(theme::FgToken::Accent)
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::from(vec![
            Span::raw(" "),
            Span::styled(
                cwd.display().to_string(),
                active_theme.fg(theme::FgToken::Muted),
            ),
        ]),
        Line::default(),
        Line::from(vec![
            Span::raw(" "),
            Span::styled(
                "This allows pi to load .pi settings and resources, install missing project packages, and execute project extensions.",
                active_theme.fg(theme::FgToken::Text),
            ),
        ]),
        Line::default(),
    ];
    for (index, option) in options.iter().enumerate() {
        let is_selected = index == selected.min(options.len().saturating_sub(1));
        lines.push(arrow_select_row(
            is_selected,
            None,
            &option.label,
            "",
            width.saturating_sub(3),
            width,
            active_theme,
        ));
    }
    lines.push(Line::default());
    lines.push(key_hints_line(
        &[
            ("↑↓", "select"),
            ("enter", "confirm"),
            ("esc", "do not trust"),
        ],
        active_theme,
    ));
    lines.push(dynamic_border_line(
        area.width,
        theme::FgToken::Border,
        active_theme,
    ));
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), area);
}

pub(in crate::tui) fn draw_transcript(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    gutter: u16,
    palette: UiPalette,
) {
    if area.is_empty() {
        app.viewport.last_transcript_area.set(Rect::default());
        app.clear_transcript_scroll_bounds();
        app.viewport.jump_to_latest_rect.set(None);
        return;
    }
    app.viewport.last_transcript_area.set(area);
    app.viewport.jump_to_latest_rect.set(None);
    app.viewport
        .has_terminal_background
        .set(palette.has_background());
    app.viewport.terminal_colors.set(palette.terminal_colors);
    let effective_appearance = app
        .host
        .theme_override
        .as_ref()
        .map_or(palette.terminal_appearance, |theme| theme.appearance);
    let palette =
        palette.with_effective_appearance(effective_appearance, app.host.theme_override.is_some());
    let active_theme = app.active_theme(effective_appearance);
    let scrollbar_mode = app.host.ui_settings.fullscreen_scrollbar;
    let content_width = scrollbar::transcript_content_width(area.width, scrollbar_mode);
    let layout = cached_transcript_layout(app, content_width, gutter, effective_appearance);
    let startup_height = layout.startup_height;
    let line_count = layout.line_count;
    let content_area = Rect::new(area.x, area.y, content_width, area.height);
    let viewport = usize::from(area.height);
    let max_scroll = line_count.saturating_sub(viewport);
    let scroll = app.sync_transcript_scroll(max_scroll);
    let viewport_end = scroll.saturating_add(viewport);

    if startup_height > 0 {
        draw_startup_header(
            frame,
            content_area,
            app,
            gutter,
            palette,
            startup_height,
            scroll,
            viewport_end,
        );
    }

    let first_visible = layout
        .blocks
        .partition_point(|block| block.start.saturating_add(block.height) <= scroll);
    let mut hyperlinks_supported: Option<bool> = None;

    for block in &layout.blocks[first_visible..] {
        if block.start >= viewport_end {
            break;
        }
        let block_end = block.start.saturating_add(block.height);
        let visible_start = block.start.max(scroll);
        let visible_end = block_end.min(viewport_end);
        if visible_start >= visible_end {
            continue;
        }

        let visible_y = visible_start.saturating_sub(scroll);
        let screen_y = area
            .y
            .saturating_add(u16::try_from(visible_y).unwrap_or(u16::MAX));
        let visible_height = u16::try_from(visible_end.saturating_sub(visible_start))
            .unwrap_or(u16::MAX)
            .min(area.bottom().saturating_sub(screen_y));

        let content_scroll = visible_start.saturating_sub(block.start);
        let content_visible_end = content_scroll.saturating_add(usize::from(visible_height));
        for &(background_start, background_end, bg_color) in block.background_spans.iter() {
            let visible_background_start = background_start.max(content_scroll);
            let visible_background_end = background_end.min(content_visible_end);
            if visible_background_start >= visible_background_end {
                continue;
            }
            let background_y = screen_y.saturating_add(
                u16::try_from(visible_background_start.saturating_sub(content_scroll))
                    .unwrap_or(u16::MAX),
            );
            let background_height =
                u16::try_from(visible_background_end.saturating_sub(visible_background_start))
                    .unwrap_or(u16::MAX)
                    .min(content_area.bottom().saturating_sub(background_y));
            let bg_width = if scrollbar_mode == pi_settings::FullscreenScrollbarSetting::Always {
                content_area.width
            } else {
                area.width
            };
            frame.render_widget(
                Block::default().style(Style::default().bg(bg_color)),
                Rect::new(content_area.x, background_y, bg_width, background_height),
            );
        }
        let target_rect = Rect::new(content_area.x, screen_y, content_area.width, visible_height);
        if block.working {
            let lines = vec![working_status_line_for_app(
                app,
                &active_theme,
                usize::from(app.host.ui_settings.output_pad),
            )];
            frame.render_widget(
                Paragraph::new(lines)
                    .wrap(Wrap { trim: false })
                    .scroll((u16::try_from(content_scroll).unwrap_or(u16::MAX), 0)),
                target_rect,
            );
        } else if let Some(row_starts) = block.wrapped_row_starts.as_deref() {
            if !row_starts.is_empty() {
                let lo = row_starts
                    .partition_point(|&start| start <= content_scroll)
                    .saturating_sub(1);
                let hi = row_starts
                    .partition_point(|&start| start < content_visible_end)
                    .min(block.lines.len());
                if lo < hi {
                    let local_scroll = content_scroll.saturating_sub(row_starts[lo]);
                    frame.render_widget(
                        Paragraph::new(block.lines[lo..hi].to_vec())
                            .wrap(Wrap { trim: false })
                            .scroll((u16::try_from(local_scroll).unwrap_or(u16::MAX), 0)),
                        target_rect,
                    );
                }
            }
        } else {
            let start_idx = content_scroll.min(block.lines.len());
            let end_idx = content_visible_end.min(block.lines.len());
            let buf = frame.buffer_mut();
            for (row_offset, line) in block.lines[start_idx..end_idx].iter().enumerate() {
                let row_y = screen_y.saturating_add(u16::try_from(row_offset).unwrap_or(u16::MAX));
                if row_y >= target_rect.bottom() {
                    break;
                }
                ratatui::widgets::Widget::render(
                    line,
                    Rect::new(content_area.x, row_y, content_area.width, 1),
                    buf,
                );
            }
        }
        if let Some((hovered_key, _)) = &app.host.hovered_tui_spot {
            let hover_bg = active_theme.bg_color(theme::BgToken::SelectedBg);
            for spot in block.tui_spots.iter() {
                if spot.hover.band == pi_plugin::ratatui::TuiHoverBand::None
                    || spot.key() != *hovered_key
                {
                    continue;
                }
                if spot.line < content_scroll || spot.line >= content_visible_end {
                    continue;
                }
                let sy = screen_y.saturating_add(
                    u16::try_from(spot.line.saturating_sub(content_scroll)).unwrap_or(u16::MAX),
                );
                if sy >= content_area.bottom() {
                    continue;
                }
                let (x0, x1) = match spot.hover.band {
                    pi_plugin::ratatui::TuiHoverBand::FullLine => {
                        (content_area.x, content_area.right())
                    }
                    pi_plugin::ratatui::TuiHoverBand::SpanRange => (
                        content_area
                            .x
                            .saturating_add(u16::try_from(spot.col_start).unwrap_or(u16::MAX))
                            .min(content_area.right()),
                        content_area
                            .x
                            .saturating_add(u16::try_from(spot.col_end).unwrap_or(u16::MAX))
                            .min(content_area.right()),
                    ),
                    pi_plugin::ratatui::TuiHoverBand::None => continue,
                };
                let hover_fg = spot.hover.fg.and_then(|token| active_theme.fg_color(token));
                let skip_fg = spot
                    .hover
                    .skip_fg_if
                    .and_then(|token| active_theme.fg_color(token));
                let add_modifiers = spot.hover.add_modifiers;
                let has_swaps = !spot.hover.glyph_swaps.is_empty();
                let mut swapped_glyph = false;
                let buf = frame.buffer_mut();
                for x in x0..x1 {
                    if let Some(cell) = buf.cell_mut((x, sy)) {
                        if let Some(bg) = hover_bg {
                            cell.set_bg(bg);
                        }
                        if has_swaps && !swapped_glyph {
                            let sym = cell.symbol();
                            if let Some((_, replacement)) =
                                spot.hover.glyph_swaps.iter().find(|(from, _)| from == sym)
                            {
                                cell.set_symbol(replacement);
                                swapped_glyph = true;
                            }
                        }
                        if skip_fg.is_none_or(|skip| cell.fg != skip) {
                            if let Some(fg) = hover_fg {
                                cell.set_fg(fg);
                            }
                            if !add_modifiers.is_empty() {
                                cell.set_style(cell.style().add_modifier(add_modifiers));
                            }
                        }
                    }
                }
            }
        }
        if let Some(index) = block.extension_index {
            app.host.extension_surface.record_transcript_graphics(
                index,
                Rect::new(content_area.x, screen_y, content_area.width, visible_height),
                content_scroll,
            );
        } else {
            if !block.links.is_empty()
                && *hyperlinks_supported
                    .get_or_insert_with(crate::tui::terminal::supports_osc8_hyperlinks)
            {
                for link in block.links.iter() {
                    if link.line < content_scroll || link.line >= content_visible_end {
                        continue;
                    }
                    let link_y = screen_y.saturating_add(
                        u16::try_from(link.line.saturating_sub(content_scroll)).unwrap_or(u16::MAX),
                    );
                    let col_start = u16::try_from(link.col_start).unwrap_or(u16::MAX);
                    let col_end = u16::try_from(link.col_end).unwrap_or(u16::MAX);
                    if col_start < content_area.width
                        && col_end > col_start
                        && link_y < content_area.bottom()
                    {
                        let width = col_end.min(content_area.width).saturating_sub(col_start);
                        app.host.extension_surface.record_link(
                            &link.url,
                            Rect::new(content_area.x.saturating_add(col_start), link_y, width, 1),
                        );
                    }
                }
            }
            if app.host.ui_settings.show_images {
                let pad = u16::from(app.host.ui_settings.output_pad);
                for img in block.images.iter() {
                    let img_start = img.line;
                    let img_end = img.line.saturating_add(usize::from(img.height.max(1)));
                    if img_start < content_scroll || img_end > content_visible_end {
                        continue;
                    }
                    let Some((mime, b64)) = app.resolve_inline_image(&img.url) else {
                        continue;
                    };
                    let img_y = screen_y.saturating_add(
                        u16::try_from(img_start.saturating_sub(content_scroll)).unwrap_or(u16::MAX),
                    );
                    let img_w = content_area
                        .width
                        .saturating_sub(pad.saturating_mul(2))
                        .clamp(1, 60);
                    let img_h = img.height.min(content_area.bottom().saturating_sub(img_y));
                    if img_h > 0 {
                        app.host.extension_surface.record_image(
                            &b64,
                            &mime,
                            &img.alt,
                            Rect::new(content_area.x.saturating_add(pad), img_y, img_w, img_h),
                        );
                    }
                }
            }
        }
    }

    if app.viewport.search.active {
        search::paint_search_highlights(
            frame.buffer_mut(),
            content_area,
            content_width,
            scroll,
            &app.viewport.search,
            &active_theme,
        );
    }

    if let Some(geom) = scrollbar::scrollbar_geometry(
        area,
        line_count,
        scroll,
        scrollbar_mode,
        &app.viewport.scrollbar_interaction,
        false,
        Instant::now(),
    ) {
        scrollbar::paint_scrollbar(
            frame.buffer_mut(),
            geom,
            app.viewport.scrollbar_interaction.is_active(),
            active_theme.fg(theme::FgToken::ScrollbarTrack),
            active_theme.fg(theme::FgToken::ScrollbarThumb),
            scrollbar_mode != pi_settings::FullscreenScrollbarSetting::Always,
            scrollbar_mode == pi_settings::FullscreenScrollbarSetting::Always,
        );
    }

    if scroll < max_scroll && content_area.width >= 10 && content_area.height > 0 {
        let shortcut = app
            .host
            .keybindings
            .key_display(crate::tui::keybindings::AppAction::AltScreenBottom);
        let label = if shortcut.is_empty() {
            " ↓ Jump to latest message ".to_string()
        } else {
            format!(" ↓ Jump to latest message · {shortcut} ")
        };
        let pill_text = truncate_end(&label, usize::from(content_area.width));
        let pill_width =
            u16::try_from(UnicodeWidthStr::width(pill_text.as_str())).unwrap_or(content_area.width);
        let pill_x = content_area
            .x
            .saturating_add(content_area.width.saturating_sub(pill_width) / 2);
        let pill_y = content_area.bottom().saturating_sub(1);
        let pill_rect = Rect::new(pill_x, pill_y, pill_width, 1);
        let mut pill_style = active_theme.fg(theme::FgToken::Text);
        if let Some(bg) = active_theme.bg_color(theme::BgToken::SelectedBg) {
            pill_style = pill_style.bg(bg);
        } else {
            pill_style = pill_style.add_modifier(Modifier::REVERSED);
        }
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(pill_text, pill_style))),
            pill_rect,
        );
        app.viewport.jump_to_latest_rect.set(Some(pill_rect));
    }

    if app.viewport.search.active {
        search::draw_search_overlay(
            frame,
            content_area,
            &app.viewport.search,
            &app.host.keybindings,
            &active_theme,
        );
    }
}

pub(in crate::tui) fn draw_context_panel(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    suggestions: &[CommandSuggestion],
    palette: UiPalette,
) {
    let active_theme = app.active_theme(palette.terminal_appearance);
    let dim = active_theme.fg(theme::FgToken::Dim);
    let muted = active_theme.fg(theme::FgToken::Muted);
    let input_text = app.composer.input.text_arc();
    let command_query = command_query(&input_text).is_some();
    let model_query = model_query(&input_text).is_some();
    let resume_query = resume_query(&input_text).is_some();
    let at_file = crate::tui::slash_commands::at_file_query(&input_text).is_some();
    let lines = if suggestions.is_empty() && model_query {
        vec![Line::from(Span::styled(
            if app.session.model_specs.is_empty() {
                "  No registered models"
            } else {
                "  No matching models"
            },
            muted,
        ))]
    } else if suggestions.is_empty() && resume_query {
        vec![Line::from(Span::styled(
            if app.session.session_choices.is_empty() {
                "  No resumable sessions"
            } else {
                "  No matching sessions"
            },
            muted,
        ))]
    } else if suggestions.is_empty() && at_file {
        vec![Line::from(Span::styled("  No matching files", muted))]
    } else if suggestions.is_empty() && command_query {
        vec![Line::from(Span::styled("  No matching commands", muted))]
    } else if suggestions.is_empty() {
        let mut queue_lines = Vec::new();
        let show_recovery = !app.session.is_running && app.session.pending_recovery.is_some();
        let show_suspended =
            !app.session.is_running && !show_recovery && app.session.suspended.is_some();
        let has_queue =
            !app.session.queue.steering.is_empty() || !app.session.queue.follow_up.is_empty();
        if show_recovery || show_suspended || has_queue {
            queue_lines.push(Line::default());
        }
        if !app.session.is_running
            && let Some(ref recovery) = app.session.pending_recovery
        {
            let warn = active_theme.fg(theme::FgToken::Warning);
            queue_lines.push(pending_recovery_banner_line(recovery, warn, dim));
        } else if show_suspended
            && let Some(ref reason) = app.session.suspended
        {
            let warn = active_theme.fg(theme::FgToken::Warning);
            queue_lines.push(suspended_banner_line(reason, warn, dim));
        }
        if has_queue {
            for text in &app.session.queue.steering {
                queue_lines.push(Line::from(Span::styled(format!(" Steering: {text}"), dim)));
            }
            for text in &app.session.queue.follow_up {
                queue_lines.push(Line::from(Span::styled(format!(" Follow-up: {text}"), dim)));
            }
            let dequeue_hint = app
                .host
                .keybindings
                .key_display(crate::tui::keybindings::AppAction::Dequeue);
            let mut dequeue_line = if dequeue_hint.is_empty() {
                " ↳ edit all queued messages".to_string()
            } else {
                format!(" ↳ {dequeue_hint} to edit all queued messages")
            };
            if app.session.is_running && !app.session.queue.steering.is_empty() {
                let bg_hint = app
                    .host
                    .keybindings
                    .key_display(crate::tui::keybindings::AppAction::BackgroundTask);
                if !bg_hint.is_empty() {
                    dequeue_line.push_str(&format!(" · {bg_hint} to background running task"));
                }
            }
            queue_lines.push(Line::from(Span::styled(dequeue_line, dim)));
        }
        queue_lines
    } else {
        let max_visible = usize::from(app.host.ui_settings.autocomplete_max_visible.clamp(3, 20));
        draw_command_palette(
            frame,
            area,
            &mut app.composer.command_palette.borrow_mut(),
            suggestions,
            max_visible,
            &active_theme,
        );
        return;
    };
    frame.render_widget(Paragraph::new(lines), area);
}

fn suspended_banner_line(
    reason: &pi_core::SuspendReason,
    warn_style: Style,
    dim_style: Style,
) -> Line<'static> {
    let summary = reason.summary.trim();
    let label = if summary.is_empty() {
        " ‖ Paused".to_string()
    } else {
        format!(" ‖ Paused: {summary}")
    };
    Line::from(vec![
        Span::styled(label, warn_style),
        Span::styled(
            " · /continue to resume · enter prompt to start fresh",
            dim_style,
        ),
    ])
}

fn pending_recovery_banner_line(
    summary: &pi_session::PendingRecoverySummary,
    warn_style: Style,
    dim_style: Style,
) -> Line<'static> {
    let phase_text = match &summary.phase {
        pi_session::PendingRecoveryPhase::ToolBatch => {
            if summary.unresolved_tools.is_empty() {
                "Interrupted tool batch".to_string()
            } else {
                let tools = summary
                    .unresolved_tools
                    .iter()
                    .filter(|t| !t.result_exists)
                    .map(|t| {
                        let action = if !t.started {
                            "pending"
                        } else if t.can_replay_safely {
                            "safe replay"
                        } else {
                            "interrupted"
                        };
                        format!("{} ({action})", t.tool_name)
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("Interrupted tools: {tools}")
            }
        }
        pi_session::PendingRecoveryPhase::DeferredPoll { handle_id, .. } => {
            format!("Interrupted deferred response ({handle_id})")
        }
        pi_session::PendingRecoveryPhase::ModelStep => "Interrupted model response".to_string(),
        pi_session::PendingRecoveryPhase::Compaction => "Interrupted compaction".to_string(),
        pi_session::PendingRecoveryPhase::Navigation => "Interrupted branch summary".to_string(),
    };
    Line::from(vec![
        Span::styled(format!(" ⚠ {phase_text}"), warn_style),
        Span::styled(
            " · /continue to resume · enter prompt to start fresh",
            dim_style,
        ),
    ])
}

pub(in crate::tui) fn draw_command_palette(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    selection: &mut SelectionList,
    suggestions: &[CommandSuggestion],
    max_visible: usize,
    theme: &theme::Theme,
) {
    if area.is_empty() || suggestions.is_empty() {
        return;
    }
    let area_width = usize::from(area.width);
    selection.reconcile_len(suggestions.len());
    let selected_index = selection.selected().unwrap_or_default();

    let total = suggestions.len();
    // Leave the final row blank when height >= 2 as visual breathing room above the footer.
    let palette_height = if area.height >= 2 {
        area.height - 1
    } else {
        area.height
    };
    let has_overflow = total > max_visible || total > usize::from(palette_height);
    let visible_rows = if has_overflow && palette_height >= 2 {
        usize::from(palette_height.saturating_sub(1))
            .min(max_visible)
            .max(1)
    } else {
        usize::from(palette_height).min(total)
    };
    let start_index = if total <= visible_rows {
        0
    } else {
        selected_index
            .saturating_sub(visible_rows / 2)
            .min(total.saturating_sub(visible_rows))
    };
    let end_index = (start_index + visible_rows).min(total);

    let max_label_w = suggestions
        .iter()
        .map(|suggestion| {
            let label = suggestion
                .label
                .as_deref()
                .unwrap_or(&suggestion.invocation);
            let hint = suggestion
                .argument_hint
                .as_deref()
                .map_or(0, |h| 1 + UnicodeWidthStr::width(h));
            UnicodeWidthStr::width(label) + hint
        })
        .max()
        .unwrap_or(12);
    let label_width = max_label_w
        .clamp(12, 32)
        .min(area_width.saturating_sub(4).max(1));
    let description_width = area_width.saturating_sub(label_width.saturating_add(4));
    let accent_style = theme.fg(theme::FgToken::Accent);
    let muted_style = theme.fg(theme::FgToken::Muted);
    let text_style = theme.fg(theme::FgToken::Text);

    let mut lines = Vec::with_capacity(visible_rows + usize::from(has_overflow));
    for (index, suggestion) in suggestions
        .iter()
        .enumerate()
        .take(end_index)
        .skip(start_index)
    {
        let selected = index == selected_index;
        let hint = suggestion
            .argument_hint
            .as_deref()
            .map_or_else(String::new, |hint| format!(" {hint}"));
        let raw_label = suggestion
            .label
            .as_deref()
            .unwrap_or(&suggestion.invocation);
        let combined_label = format!("{raw_label}{hint}");
        let label = if suggestion.invocation.starts_with("/skill:") {
            truncate_end(&combined_label, area_width.saturating_sub(3))
        } else {
            truncate_end(&combined_label, label_width)
        };
        let label_padding = label_width.saturating_sub(UnicodeWidthStr::width(label.as_str()));
        let prefix = if selected { "→ " } else { "  " };
        let desc = truncate_end(&suggestion.description, description_width);
        if selected {
            let mut spans = vec![
                Span::styled(prefix, accent_style),
                Span::styled(
                    format!("{label}{}", " ".repeat(label_padding)),
                    accent_style,
                ),
            ];
            if !desc.is_empty() {
                spans.push(Span::styled(format!("  {desc}"), accent_style));
            }
            lines.push(Line::from(spans));
        } else {
            let mut spans = vec![
                Span::raw(prefix),
                Span::styled(format!("{label}{}", " ".repeat(label_padding)), text_style),
            ];
            if !desc.is_empty() {
                spans.push(Span::styled(format!("  {desc}"), muted_style));
            }
            lines.push(Line::from(spans));
        }
    }
    if has_overflow && lines.len() < usize::from(palette_height) {
        lines.push(Line::from(Span::styled(
            format!("  ({}/{})", selected_index + 1, total),
            muted_style,
        )));
    }
    frame.render_widget(Paragraph::new(lines), area);
}

#[cfg(test)]
pub(in crate::tui) fn draw_composer(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    palette: UiPalette,
) {
    let _ = draw_composer_with_cursor(frame, area, app, palette);
}

fn draw_composer_with_cursor(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    palette: UiPalette,
) -> Option<ratatui::layout::Position> {
    if area.is_empty() {
        return None;
    }
    app.viewport
        .has_terminal_background
        .set(palette.has_background());
    app.viewport.terminal_colors.set(palette.terminal_colors);
    let active_theme = app.active_theme(palette.terminal_appearance);
    let is_bash_mode = app.composer.input.first_non_whitespace_char() == Some('!');

    let supports_reasoning = app
        .session
        .model_specs
        .iter()
        .find(|s| s.provider.as_str() == app.session.provider && s.id.as_str() == app.session.model)
        .is_none_or(|s| s.reasoning);
    let border_style = if is_bash_mode {
        active_theme.fg(theme::FgToken::BashMode)
    } else if supports_reasoning {
        active_theme.thinking_border(&app.session.thinking)
    } else {
        active_theme.thinking_border("off")
    };

    let editor_pad = u16::from(app.host.ui_settings.editor_padding_x);
    let content_y = area.y.saturating_add(u16::from(area.height > 1));
    let content_h = area
        .height
        .saturating_sub(u16::from(area.height >= 2) + u16::from(area.height >= 3))
        .max(1);
    let inner = Rect::new(
        area.x.saturating_add(editor_pad),
        content_y,
        area.width
            .saturating_sub(editor_pad.saturating_mul(2))
            .max(1),
        content_h,
    );
    let total_rows = app.composer.input.visual_max_row(inner.width);
    let total_lines = total_rows.saturating_add(1);
    let visible_lines = usize::from(inner.height);
    let cursor_row = app.composer.input.cursor_row();
    let hidden_above = cursor_row.saturating_sub(visible_lines.saturating_sub(1));
    let hidden_below = total_lines.saturating_sub(hidden_above.saturating_add(visible_lines));

    // Render top horizontal border (with embedded working/compaction spinner or `↑ N more`)
    if area.height >= 2 {
        let top_line =
            build_editor_top_border(area.width, app, &active_theme, border_style, hidden_above);
        frame.render_widget(
            Paragraph::new(top_line),
            Rect::new(area.x, area.y, area.width, 1),
        );
    }
    // Render bottom horizontal border (with `↓ N more` when text overflows below)
    if area.height >= 3 {
        let bottom_line = build_editor_bottom_border(area.width, border_style, hidden_below);
        frame.render_widget(
            Paragraph::new(bottom_line),
            Rect::new(area.x, area.bottom() - 1, area.width, 1),
        );
    }

    frame.render_widget(app.composer.input.widget(), inner);
    let cursor = app
        .composer
        .input
        .rendered_cursor_position(inner, frame.buffer_mut());

    // Force-emit non-trailing composer cells only while wide CJK/emoji characters are present
    // (or on the immediate cleanup frame after deleting the last one) so pure-ASCII typing and
    // idle frames retain full Ratatui buffer diffing.
    let has_wide = app.composer.input.has_non_ascii();
    let prev_had_wide = app.composer.had_wide_glyphs.replace(has_wide);
    if has_wide || prev_had_wide {
        force_update_non_trailing_cells(frame.buffer_mut(), inner);
    }
    cursor
}

fn build_editor_top_border(
    width: u16,
    app: &App,
    theme: &theme::Theme,
    border_style: Style,
    hidden_above: usize,
) -> Line<'static> {
    const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
    let w = usize::from(width);
    if w == 0 {
        return Line::default();
    }
    let interrupt_hint = app.interrupt_key_hint();
    let active_status: Option<(Vec<String>, Style, Style)> = if app.session.compacting {
        Some((
            vec![format!(
                "Compacting context... ({interrupt_hint} to cancel)"
            )],
            border_style,
            border_style,
        ))
    } else if app.transcript.bash_line.is_some() {
        Some((
            vec![format!("Shell running... ({interrupt_hint} to cancel)")],
            theme.fg(theme::FgToken::BashMode),
            theme.fg(theme::FgToken::Muted),
        ))
    } else if (app.session.is_running
        || app.transcript.awaiting_assistant
        || app.transcript.working_started_at.is_some()
        || app.status == "Working...")
        && !app.host.extension_surface.hide_working()
    {
        // Match legacy/pi WorkingStatusIndicator embedded in editor border:
        // spinner & "Working" both use the editor border color.
        let candidates = if let Some(summary) = app.session.activities.active_border_summary(2) {
            let word = summary.kind_word();
            vec![
                format!("Working · {} {word} ({})", summary.count, summary.detail),
                format!("Working · {} {word}", summary.count),
                "Working".to_string(),
            ]
        } else {
            vec!["Working".to_string()]
        };
        Some((candidates, border_style, border_style))
    } else if !app.host.extension_surface.hide_working()
        && let Some(summary) = app.session.activities.active_border_summary(2)
    {
        let candidates = if summary.count == 1 {
            vec![
                format!("{} · {}", summary.capitalized_singular(), summary.detail),
                format!("1 {}", summary.singular_kind),
            ]
        } else {
            vec![
                format!(
                    "{} {} · {}",
                    summary.count, summary.plural_kind, summary.detail
                ),
                format!("{} {}", summary.count, summary.plural_kind),
            ]
        };
        Some((
            candidates,
            theme.fg(theme::FgToken::Accent),
            theme.fg(theme::FgToken::Muted),
        ))
    } else {
        None
    };

    let mut right_parts = Vec::new();
    if let Some(paste_hint) = app.composer.input.paste_expand_hint() {
        right_parts.push(paste_hint.to_string());
    }
    right_parts.extend(crate::tui::ratatui_host::collect_tui_editor_hints(
        app, width,
    ));
    let right_hint: Option<String> = (!right_parts.is_empty()).then(|| right_parts.join(" · "));
    let right_style = theme.fg(theme::FgToken::Muted);

    if let Some((candidates, spinner_style, text_style)) = active_status {
        let spinner = SPINNER[app.viewport.animation_frame % SPINNER.len()];
        let spinner_w = UnicodeWidthStr::width(spinner);
        if let Some(label) = candidates
            .iter()
            .find(|candidate| w >= spinner_w + 1 + UnicodeWidthStr::width(candidate.as_str()) + 5)
        {
            let badge_w = spinner_w + 1 + UnicodeWidthStr::width(label.as_str());
            let left_w = badge_w + 4;
            if let Some(hint) = right_hint.as_deref() {
                let hint_w = UnicodeWidthStr::width(hint);
                let right_w = hint_w + 4;
                if w >= left_w + 1 + right_w {
                    let mid = w - left_w - right_w;
                    return Line::from(vec![
                        Span::styled("── ", border_style),
                        Span::styled(format!("{spinner} "), spinner_style),
                        Span::styled(label.clone(), text_style),
                        Span::styled(format!(" {} ", "─".repeat(mid)), border_style),
                        Span::styled(hint.to_string(), right_style),
                        Span::styled(" ──", border_style),
                    ]);
                }
            }
            let trailing = w - left_w;
            return Line::from(vec![
                Span::styled("── ", border_style),
                Span::styled(format!("{spinner} "), spinner_style),
                Span::styled(label.clone(), text_style),
                Span::styled(format!(" {}", "─".repeat(trailing)), border_style),
            ]);
        }
        // Narrow fallback: centered spinner-only (`───⠋───`, matching `renderSpinnerInBorder`).
        if w >= spinner_w + 2 {
            let left = (w - spinner_w) / 2;
            let right = w - spinner_w - left;
            return Line::from(vec![
                Span::styled("─".repeat(left), border_style),
                Span::styled(spinner.to_string(), spinner_style),
                Span::styled("─".repeat(right), border_style),
            ]);
        }
        return Line::from(Span::styled(spinner.to_string(), spinner_style));
    }

    let scroll_badge = (hidden_above > 0).then(|| format!(" ↑ {hidden_above} more "));
    match (scroll_badge.as_deref(), right_hint.as_deref()) {
        (Some(badge), Some(hint)) => {
            let badge_w = UnicodeWidthStr::width(badge);
            let hint_w = UnicodeWidthStr::width(hint);
            let right_w = hint_w + 4;
            if w >= 2 + badge_w + 1 + right_w {
                let mid = w - 2 - badge_w - right_w;
                return Line::from(vec![
                    Span::styled("──", border_style),
                    Span::styled(badge.to_string(), border_style),
                    Span::styled(format!("{} ", "─".repeat(mid)), border_style),
                    Span::styled(hint.to_string(), right_style),
                    Span::styled(" ──", border_style),
                ]);
            }
        }
        (None, Some(hint)) => {
            let hint_w = UnicodeWidthStr::width(hint);
            if w >= hint_w + 6 {
                let leading = w - hint_w - 4;
                return Line::from(vec![
                    Span::styled(format!("{} ", "─".repeat(leading)), border_style),
                    Span::styled(hint.to_string(), right_style),
                    Span::styled(" ──", border_style),
                ]);
            }
        }
        _ => {}
    }

    if let Some(badge) = scroll_badge {
        let badge_w = UnicodeWidthStr::width(badge.as_str());
        if w >= badge_w + 4 {
            let leading = 2;
            let trailing = w - badge_w - leading;
            return Line::from(vec![
                Span::styled("─".repeat(leading), border_style),
                Span::styled(badge, border_style),
                Span::styled("─".repeat(trailing), border_style),
            ]);
        }
    }

    Line::from(Span::styled("─".repeat(w), border_style))
}

fn build_editor_bottom_border(
    width: u16,
    border_style: Style,
    hidden_below: usize,
) -> Line<'static> {
    let w = usize::from(width);
    if w == 0 {
        return Line::default();
    }
    if hidden_below > 0 {
        let badge = format!(" ↓ {hidden_below} more ");
        let badge_w = UnicodeWidthStr::width(badge.as_str());
        if w >= badge_w + 4 {
            let leading = 2;
            let trailing = w - badge_w - leading;
            return Line::from(vec![
                Span::styled("─".repeat(leading), border_style),
                Span::styled(badge, border_style),
                Span::styled("─".repeat(trailing), border_style),
            ]);
        }
    }
    Line::from(Span::styled("─".repeat(w), border_style))
}

pub(in crate::tui) fn draw_footer(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    palette: UiPalette,
) {
    let active_theme = app.active_theme(palette.terminal_appearance);
    let tone = status_tone(app);
    let queued = app.session.queue.steering.len() + app.session.queue.follow_up.len();
    let ext_statuses = app.host.extension_surface.extension_statuses();
    let data = footer::FooterData {
        cwd: &app.session.cwd,
        git_branch: app.session.git_branch.as_deref(),
        session_name: app.session.session_name.as_deref(),
        usage: &app.session.session_usage,
        latest_cache_hit_rate: app.session.latest_cache_hit_rate,
        context_tokens: app.session.context_tokens,
        context_window: context_window(app),
        auto_compact_enabled: app.host.ui_settings.auto_compact,
        is_subscription: app.session.provider_is_subscription,
        provider: &app.session.provider,
        model: &app.session.model,
        thinking: &app.session.thinking,
        model_specs: &app.session.model_specs,
        status: &app.status,
        status_is_error: tone == Color::Red,
        queued_count: queued,
        extension_statuses: &ext_statuses,
    };
    footer::draw_pi_footer(frame, area, &data, &active_theme);
}
