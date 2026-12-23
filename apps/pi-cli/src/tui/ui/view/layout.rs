//! Top-level screen layout geometry (`UiAreas`), gutters, and extension surface area mapping.

use ratatui::layout::{Constraint, Layout, Margin, Rect};
use ratatui::style::Color;

use super::startup_header::cached_startup_header_lines;
use crate::tui::commands::{cached_suggestions_for_app, completion_panel_visible};
use crate::tui::footer;
use crate::tui::layout_cache::desired_transcript_height;
use crate::tui::state::App;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::tui) struct UiAreas {
    pub(in crate::tui) header: Rect,
    pub(in crate::tui) above_editor: Rect,
    pub(in crate::tui) below_editor: Rect,
    pub(in crate::tui) transcript: Rect,
    pub(in crate::tui) context: Rect,
    pub(in crate::tui) composer: Rect,
    pub(in crate::tui) footer: Rect,
    pub(in crate::tui) gutter: u16,
    pub(in crate::tui) ime_cursor: Option<ratatui::layout::Position>,
}

pub(in crate::tui) fn startup_header_height(app: &App, width: u16, _gutter: u16) -> u16 {
    if width == 0 {
        return 0;
    }
    let active_theme = app.active_theme(app.effective_appearance());
    let lines = cached_startup_header_lines(app, usize::from(width), &active_theme);
    if lines.is_empty() {
        return 0;
    }
    u16::try_from(lines.len()).unwrap_or(u16::MAX)
}

pub(in crate::tui) fn composer_embeds_working(app: &App) -> bool {
    app.modal.trust_prompt.is_none()
        && app.active_bottom_view().is_none()
        && app
            .host
            .extension_surface
            .height(pi_plugin::UiRegionPlacement::Editor, 100)
            == 0
}

pub(super) fn has_host_error_status(app: &App) -> bool {
    status_tone(app) == Color::Red && !app.status.trim().is_empty()
}

pub(super) fn effective_footer_height(root: Rect, app: &App, has_footer_status: bool) -> u16 {
    use pi_plugin::UiRegionPlacement as P;
    use pi_plugin::ratatui::TuiRegionPlacement as RP;
    let max_region = root.height / 3;
    if app.host.extension_surface.has_custom_footer() {
        return app
            .host
            .extension_surface
            .height(P::Footer, max_region)
            .max(1);
    }
    let tui_footer =
        crate::tui::ratatui_host::tui_regions_height(app, RP::Footer, root.width, max_region);
    if tui_footer > 0 {
        let extra_err = u16::from(has_host_error_status(app));
        tui_footer
            .saturating_add(extra_err)
            .min(max_region.max(tui_footer))
    } else {
        footer::footer_line_count(has_footer_status, root.height)
    }
}

pub(in crate::tui) fn ui_areas(root: Rect, app: &App) -> UiAreas {
    use pi_plugin::UiRegionPlacement as P;
    use pi_plugin::ratatui::TuiRegionPlacement as RP;

    if root.is_empty() {
        return UiAreas::default();
    }

    let gutter = horizontal_gutter(root.width);
    let ui = &app.host.extension_surface;
    let max_region = root.height / 3;
    let ext_statuses = ui.extension_statuses();
    let has_footer_status =
        !ext_statuses.is_empty() || footer::has_transient_status(&app.status, 0);
    let footer_height = effective_footer_height(root, app, has_footer_status);

    let ext_header = ui.height(P::Header, max_region);
    let tui_header = crate::tui::ratatui_host::tui_regions_height(
        app,
        RP::Header,
        root.width,
        max_region.saturating_sub(ext_header),
    );
    let header_height = ext_header.saturating_add(tui_header);

    let ext_above = ui.height(P::AboveEditor, max_region);
    let tui_above = crate::tui::ratatui_host::tui_regions_height(
        app,
        RP::AboveEditor,
        root.width,
        max_region.saturating_sub(ext_above),
    );
    let above_height = ext_above.saturating_add(tui_above);

    if let Some(view) = app.active_bottom_view() {
        let reserved = header_height
            .saturating_add(above_height)
            .saturating_add(footer_height);
        let view_budget = root.height.saturating_sub(reserved).max(3);
        let desired_view_height = view.desired_height(app, view_budget).min(view_budget);
        let transcript_budget = root
            .height
            .saturating_sub(reserved)
            .saturating_sub(desired_view_height);
        app.viewport
            .last_transcript_budget_height
            .set(transcript_budget);
        let transcript_height = if app.viewport.fullscreen {
            transcript_budget
        } else {
            desired_transcript_height(app, root.width, gutter).min(transcript_budget)
        };
        let areas = if app.viewport.fullscreen {
            Layout::vertical([
                Constraint::Length(header_height),
                Constraint::Min(0),
                Constraint::Length(above_height),
                Constraint::Length(desired_view_height),
                Constraint::Length(footer_height),
            ])
            .split(root)
        } else {
            Layout::vertical([
                Constraint::Length(header_height),
                Constraint::Length(transcript_height),
                Constraint::Length(above_height),
                Constraint::Length(desired_view_height),
                Constraint::Length(footer_height),
                Constraint::Min(0),
            ])
            .split(root)
        };
        return UiAreas {
            header: areas[0],
            transcript: areas[1],
            above_editor: areas[2],
            composer: areas[3],
            footer: areas[4],
            gutter,
            ..UiAreas::default()
        };
    }

    let ext_below = ui.height(P::BelowEditor, max_region);
    let tui_below = crate::tui::ratatui_host::tui_regions_height(
        app,
        RP::BelowEditor,
        root.width,
        max_region.saturating_sub(ext_below),
    );
    let below_height = ext_below.saturating_add(tui_below);

    let custom_editor_height = ui.height(P::Editor, root.height.saturating_sub(2));
    let fixed_chrome = header_height
        .saturating_add(above_height)
        .saturating_add(below_height)
        .saturating_add(footer_height);
    let available_after_chrome = root.height.saturating_sub(fixed_chrome);
    let composer_height = if custom_editor_height > 0 {
        custom_editor_height
            .max(3)
            .min(available_after_chrome.max(3))
    } else {
        let editor_pad = u16::from(app.host.ui_settings.editor_padding_x);
        let content_width = root
            .width
            .saturating_sub(editor_pad.saturating_mul(2))
            .max(1);
        let max_editor_rows = ((f32::from(root.height) * 0.3).floor() as u16).max(5);
        let total_rows = app.composer.input.visual_max_row(content_width);
        let desired_composer_height = u16::try_from(total_rows.saturating_add(1))
            .unwrap_or(max_editor_rows)
            .clamp(1, max_editor_rows)
            .saturating_add(2);
        desired_composer_height
            .min(available_after_chrome.saturating_sub(1))
            .max(available_after_chrome.min(3))
    };

    let suggestions = cached_suggestions_for_app(app);
    let queue_count = app.session.queue.steering.len() + app.session.queue.follow_up.len();
    let has_completion_panel = custom_editor_height == 0 && completion_panel_visible(app);
    let max_visible_suggestions =
        usize::from(app.host.ui_settings.autocomplete_max_visible.clamp(3, 20));
    let has_status_banner = !app.session.is_running
        && (app.session.pending_recovery.is_some() || app.session.suspended.is_some());
    let context_count = if custom_editor_height > 0 {
        0
    } else if has_completion_panel {
        // Reserve one trailing blank row beneath completion entries/notices so text does not
        // collide visually with full-height footer pills (e.g. Starline).
        let content_rows = if suggestions.is_empty() {
            1
        } else {
            let overflow_row = usize::from(suggestions.len() > max_visible_suggestions);
            suggestions.len().min(max_visible_suggestions) + overflow_row
        };
        content_rows.saturating_add(1)
    } else if queue_count > 0 || has_status_banner {
        let mut rows = 1usize; // Leading spacer row
        if has_status_banner {
            rows = rows.saturating_add(1);
        }
        if queue_count > 0 {
            // queued messages + " ↳ alt+up to edit all queued messages"
            rows = rows.saturating_add(queue_count.saturating_add(1));
        }
        rows
    } else {
        0
    };
    let desired_context_height = u16::try_from(context_count).unwrap_or(8);
    let context_budget = available_after_chrome
        .saturating_sub(composer_height)
        .saturating_sub(1);
    let context_height = desired_context_height.min(context_budget);
    let transcript_budget = available_after_chrome
        .saturating_sub(composer_height)
        .saturating_sub(context_height);
    app.viewport
        .last_transcript_budget_height
        .set(transcript_budget);
    let transcript_height = if app.viewport.fullscreen {
        transcript_budget
    } else {
        desired_transcript_height(app, root.width, gutter).min(transcript_budget)
    };

    if has_completion_panel {
        let areas = if app.viewport.fullscreen {
            Layout::vertical([
                Constraint::Length(header_height),
                Constraint::Min(0),
                Constraint::Length(above_height),
                Constraint::Length(composer_height),
                Constraint::Length(context_height),
                Constraint::Length(below_height),
                Constraint::Length(footer_height),
            ])
            .split(root)
        } else {
            Layout::vertical([
                Constraint::Length(header_height),
                Constraint::Length(transcript_height),
                Constraint::Length(above_height),
                Constraint::Length(composer_height),
                Constraint::Length(context_height),
                Constraint::Length(below_height),
                Constraint::Length(footer_height),
                Constraint::Min(0),
            ])
            .split(root)
        };
        UiAreas {
            header: areas[0],
            transcript: areas[1],
            above_editor: areas[2],
            composer: areas[3],
            context: areas[4],
            below_editor: areas[5],
            footer: areas[6],
            gutter,
            ime_cursor: None,
        }
    } else {
        let areas = if app.viewport.fullscreen {
            Layout::vertical([
                Constraint::Length(header_height),
                Constraint::Min(0),
                Constraint::Length(above_height),
                Constraint::Length(context_height),
                Constraint::Length(composer_height),
                Constraint::Length(below_height),
                Constraint::Length(footer_height),
            ])
            .split(root)
        } else {
            Layout::vertical([
                Constraint::Length(header_height),
                Constraint::Length(transcript_height),
                Constraint::Length(above_height),
                Constraint::Length(context_height),
                Constraint::Length(composer_height),
                Constraint::Length(below_height),
                Constraint::Length(footer_height),
                Constraint::Min(0),
            ])
            .split(root)
        };
        UiAreas {
            header: areas[0],
            transcript: areas[1],
            above_editor: areas[2],
            context: areas[3],
            composer: areas[4],
            below_editor: areas[5],
            footer: areas[6],
            gutter,
            ime_cursor: None,
        }
    }
}

pub(in crate::tui) fn horizontal_gutter(width: u16) -> u16 {
    match width {
        0..=39 => 0,
        40..=79 => 1,
        _ => 2,
    }
}

pub(in crate::tui) fn inset(area: Rect, horizontal: u16) -> Rect {
    area.inner(Margin::new(horizontal.min(area.width / 3), 0))
}

pub(in crate::tui) fn context_window(app: &App) -> Option<u64> {
    app.session
        .model_specs
        .iter()
        .find(|spec| {
            spec.provider.as_str() == app.session.provider && spec.id.as_str() == app.session.model
        })
        .map(|spec| spec.context_window)
}

pub(in crate::tui) fn status_tone(app: &App) -> Color {
    let status = app.status.to_ascii_lowercase();
    if status.starts_with("error") || status.contains("failed") || status.contains("provider error")
    {
        Color::Red
    } else if app.session.is_running || app.transcript.bash_line.is_some() || app.session.compacting
    {
        Color::Yellow
    } else {
        Color::Green
    }
}

#[cfg(test)]
pub(in crate::tui) fn input_cursor_position(input: &str, width: u16) -> (usize, usize) {
    use unicode_width::UnicodeWidthChar;
    let width = usize::from(width.max(1));
    let mut row = 0usize;
    let mut column = 0usize;
    for character in input.chars() {
        if character == '\n' {
            row = row.saturating_add(1);
            column = 0;
            continue;
        }
        let character_width = UnicodeWidthChar::width(character).unwrap_or(0).max(1);
        if column.saturating_add(character_width) > width {
            row = row.saturating_add(1);
            column = 0;
        }
        column = column.saturating_add(character_width);
        if column >= width {
            row = row.saturating_add(column / width);
            column %= width;
        }
    }
    (row, column)
}

pub(in crate::tui) fn extension_surface_areas(
    root: Rect,
    app: &App,
) -> Vec<pi_plugin::UiSurfaceArea> {
    use pi_plugin::UiRegionPlacement as P;
    let areas = ui_areas(root, app);
    [
        (P::Header, areas.header),
        (P::AboveEditor, areas.above_editor),
        (P::Editor, areas.composer),
        (P::BelowEditor, areas.below_editor),
        (P::Footer, areas.footer),
    ]
    .into_iter()
    .map(|(placement, area)| pi_plugin::UiSurfaceArea {
        placement,
        row: area.y,
        column: area.x,
        width: area.width,
        height: area.height,
    })
    .collect()
}
