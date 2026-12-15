//! Interactive Ratatui overlays for `pi-plugin-starline`:
//! - [`StarlineSettingsOverlay`]: `BottomPane` live-preview configuration panel for `/starline`
//! - [`PillPopoverOverlay`]: `Popover` anchored detail bubble for footer pills.

mod popover;
mod settings;
mod views;

pub(crate) use popover::PillPopoverOverlay;
pub(crate) use settings::StarlineSettingsOverlay;

use pi_plugin::ratatui::buffer::Buffer;
use pi_plugin::ratatui::chrome::{paint_line_with_bg, truncate_width};
use pi_plugin::ratatui::text::Line;

pub(super) fn one_line_preview(raw: &str, max_width: usize) -> String {
    let compact: String = raw
        .chars()
        .map(|c| {
            if matches!(c, '\r' | '\n' | '\t') {
                ' '
            } else {
                c
            }
        })
        .collect();
    truncate_width(compact.trim(), max_width)
}

pub(super) fn paint_line(buf: &mut Buffer, x: u16, y: u16, width: u16, line: &Line<'_>) {
    paint_line_with_bg(buf, x, y, width, line, None);
}
