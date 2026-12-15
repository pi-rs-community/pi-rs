//! Priority-ordered pill fitting and buffer painting for [`super::StarlineFooterRegion`].

use pi_plugin::ratatui::buffer::Buffer;
use pi_plugin::ratatui::chrome::truncate_width;
use pi_plugin::ratatui::layout::Rect;
use pi_plugin::ratatui::style::{Color, Modifier, Style};
use pi_plugin::ratatui::{ThemeToken, TuiTheme};
use unicode_width::UnicodeWidthStr;

use super::super::state::PillHitBox;
use super::pills::RenderedPill;

/// Fits pills into `width` columns by dropping lowest-priority pills first (highest
/// `(priority, index)` dropped first) while preserving left-to-right display order.
///
/// Uses precomputed pill widths so steady-state fitting runs in a single linear pass
/// without recomputing `UnicodeWidthStr::width` or shifting vectors inside a loop.
pub(crate) fn fit_pills_to_width(pills: Vec<RenderedPill>, width: u16) -> Vec<RenderedPill> {
    if pills.len() <= 1 {
        return pills;
    }
    let mut total: u32 = pills.iter().map(|p| u32::from(p.width)).sum::<u32>()
        + u32::try_from(pills.len().saturating_sub(1)).unwrap_or(0);
    let limit = u32::from(width);
    if total <= limit {
        return pills;
    }

    let mut drop_order: Vec<usize> = (0..pills.len()).collect();
    drop_order.sort_unstable_by(|&a, &b| (pills[b].priority, b).cmp(&(pills[a].priority, a)));

    let mut keep = vec![true; pills.len()];
    let mut remaining = pills.len();
    for idx in drop_order {
        if remaining <= 1 || total <= limit {
            break;
        }
        keep[idx] = false;
        remaining -= 1;
        total = total.saturating_sub(u32::from(pills[idx].width) + 1);
    }

    pills
        .into_iter()
        .zip(keep)
        .filter_map(|(pill, kept)| kept.then_some(pill))
        .collect()
}

/// Paints fitted pills left-to-right into `area` and returns their exact hit boxes.
pub(super) fn paint_pills(
    fitted: &[RenderedPill],
    area: Rect,
    buf: &mut Buffer,
    theme: &dyn TuiTheme,
    pill_bg: Color,
    use_nerd_caps: bool,
) -> Vec<PillHitBox> {
    let mut col = area.x;
    let right = area.right();
    let y = area.y;
    let mut hits = Vec::with_capacity(fitted.len());

    for (idx, pill) in fitted.iter().enumerate() {
        if idx > 0 {
            if col >= right {
                break;
            }
            col = col.saturating_add(1);
        }
        let remaining = right.saturating_sub(col);
        if remaining < 3 {
            break;
        }
        let start_x = col;
        let text_style = Style::default()
            .fg(pill.accent)
            .bg(pill_bg)
            .add_modifier(Modifier::BOLD);

        if use_nerd_caps {
            let cap_style = Style::default().fg(pill_bg);
            let max_text = usize::from(remaining.saturating_sub(4));
            let body = truncate_width(&pill.text, max_text);
            buf.set_string(col, y, "\u{e0b6}", cap_style);
            col = col.saturating_add(1);
            let inner = format!(" {body} ");
            let inner_w = u16::try_from(UnicodeWidthStr::width(inner.as_str())).unwrap_or(0);
            buf.set_string(col, y, &inner, text_style);
            col = col.saturating_add(inner_w);
            if col < right {
                buf.set_string(col, y, "\u{e0b4}", cap_style);
                col = col.saturating_add(1);
            }
        } else {
            let max_text = usize::from(remaining.saturating_sub(2));
            let body = truncate_width(&pill.text, max_text);
            let bracket_style = theme.fg(ThemeToken::BorderMuted);
            buf.set_string(col, y, "[", bracket_style);
            col = col.saturating_add(1);
            let body_w = u16::try_from(UnicodeWidthStr::width(body.as_str())).unwrap_or(0);
            buf.set_string(col, y, &body, Style::default().fg(pill.accent));
            col = col.saturating_add(body_w);
            if col < right {
                buf.set_string(col, y, "]", bracket_style);
                col = col.saturating_add(1);
            }
        }

        hits.push(PillHitBox {
            segment: pill.segment,
            local_x_start: start_x.saturating_sub(area.x),
            local_x_end: col.saturating_sub(area.x),
            screen_x: start_x,
            screen_y: y,
            clickable: pill.clickable,
        });
    }

    hits
}
