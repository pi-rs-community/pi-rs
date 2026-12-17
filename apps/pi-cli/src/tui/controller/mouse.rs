//! Mouse hit-testing, scrollbar dragging, pointer hover, text selection, and URL launching.

use std::time::Instant;

use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
use ratatui::layout::Position;

use super::actions::{
    PluginOverlaySlot, apply_plugin_overlay_update, selected_text_for_copy, write_copied_text,
};
use super::keys::scroll_transcript_to_row;
use crate::tui::bottom_pane::BottomPaneView;
use crate::tui::clipboard::ClipboardWriter;
use crate::tui::components::scrollbar;
use crate::tui::layout_cache::cached_transcript_layout;
use crate::tui::state::{App, DOUBLE_CLICK_INTERVAL, LastClickState};
use crate::tui::terminal::ScrollDirection;
use crate::tui::text_selection::{ScreenSelection, ScreenTextSurface};
use crate::tui::view::horizontal_gutter;

#[cfg(test)]
pub(in crate::tui) fn handle_mouse(
    mouse: MouseEvent,
    app: &mut App,
    surface: &ScreenTextSurface,
) -> Option<String> {
    handle_mouse_inner(mouse, app, surface).0
}

fn dispatch_plugin_overlay_mouse(
    mouse: MouseEvent,
    app: &mut App,
    area: ratatui::layout::Rect,
    slot: PluginOverlaySlot,
) -> bool {
    match mouse.kind {
        MouseEventKind::Down(MouseButton::Left) => {
            app.viewport.suppress_next_left_mouse_up = true;
        }
        MouseEventKind::Up(MouseButton::Left) => {
            app.viewport.suppress_next_left_mouse_up = false;
        }
        _ => {}
    }
    let Some(mut overlay) = app.host.plugin_overlay.take() else {
        return false;
    };
    let Some(tui_mouse) = crate::tui::ratatui_host::to_tui_mouse_event(mouse, area) else {
        app.host.plugin_overlay = Some(overlay);
        return false;
    };
    let is_move = matches!(mouse.kind, MouseEventKind::Moved);
    let update = overlay.handle_mouse(tui_mouse.clone(), area);
    let hover_cursor = is_move.then(|| overlay.hover_cursor(tui_mouse, area));
    let outcome = apply_plugin_overlay_update(app, overlay, update, slot, hover_cursor, false);
    if let Some(effect) = outcome.effect {
        app.host.pending_tui_effects.push(effect);
    }
    outcome.dirty
}

fn handle_mouse_inner(
    mouse: MouseEvent,
    app: &mut App,
    surface: &ScreenTextSurface,
) -> (Option<String>, bool) {
    let now = Instant::now();
    if app.has_active_plugin_popover() {
        let area = app.host.last_plugin_popover_area.get();
        let inside = !area.is_empty()
            && mouse.column >= area.x
            && mouse.column < area.right()
            && mouse.row >= area.y
            && mouse.row < area.bottom();
        if inside {
            let dirty = dispatch_plugin_overlay_mouse(mouse, app, area, PluginOverlaySlot::Popover);
            return (None, dirty);
        }
        if matches!(mouse.kind, MouseEventKind::Down(_)) {
            let outside_policy = app
                .host
                .plugin_overlay
                .as_ref()
                .and_then(|overlay| match overlay.placement() {
                    pi_plugin::ratatui::TuiOverlayPlacement::Popover { outside_click, .. } => {
                        Some(outside_click)
                    }
                    _ => None,
                });
            match outside_policy {
                Some(pi_plugin::ratatui::PopoverOutsideClick::DismissAndConsume) => {
                    app.close_plugin_popover(true);
                    if matches!(mouse.kind, MouseEventKind::Down(MouseButton::Left)) {
                        app.viewport.suppress_next_left_mouse_up = true;
                    }
                    return (None, true);
                }
                Some(pi_plugin::ratatui::PopoverOutsideClick::DismissAndPassthroughExcept(
                    anchor_rect,
                )) => {
                    app.close_plugin_popover(true);
                    if matches!(mouse.kind, MouseEventKind::Down(MouseButton::Left)) {
                        app.viewport.suppress_next_left_mouse_up = true;
                    }
                    let in_anchor = !anchor_rect.is_empty()
                        && mouse.column >= anchor_rect.x
                        && mouse.column < anchor_rect.right()
                        && mouse.row >= anchor_rect.y
                        && mouse.row < anchor_rect.bottom();
                    if !in_anchor
                        && app.modal.trust_prompt.is_none()
                        && let Some(effect) =
                            crate::tui::ratatui_host::dispatch_tui_region_mouse(app, mouse)
                    {
                        app.viewport.screen_selection = None;
                        app.host.pending_tui_effects.push(effect);
                        app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
                    }
                    return (None, true);
                }
                Some(pi_plugin::ratatui::PopoverOutsideClick::Ignore) | None => {}
            }
        }
    }
    if app.active_bottom_view() == Some(BottomPaneView::PluginOverlay) {
        let area = app.host.last_plugin_bottom_pane_area.get();
        let inside = !area.is_empty()
            && mouse.column >= area.x
            && mouse.column < area.right()
            && mouse.row >= area.y
            && mouse.row < area.bottom();
        if inside {
            let dirty =
                dispatch_plugin_overlay_mouse(mouse, app, area, PluginOverlaySlot::BottomPane);
            return (None, dirty);
        }
    }
    handle_mouse_body(mouse, app, surface, now)
}

fn handle_mouse_body(
    mouse: MouseEvent,
    app: &mut App,
    surface: &ScreenTextSurface,
    now: Instant,
) -> (Option<String>, bool) {
    if handle_scrollbar_mouse(mouse, app, now) {
        clear_tui_hover(app);
        app.host.hovered_pointer_shape = if app
            .viewport
            .scrollbar_interaction
            .drag_grab_offset
            .is_some()
        {
            crate::tui::terminal::PointerShape::Grabbing
        } else if app.viewport.scrollbar_interaction.hovered {
            crate::tui::terminal::PointerShape::Grab
        } else {
            crate::tui::terminal::PointerShape::Default
        };
        return (None, true);
    }
    match mouse.kind {
        MouseEventKind::Moved => {
            let mut dirty = false;
            if app.viewport.search.active {
                let next_dir = app
                    .viewport
                    .search
                    .nav_direction_at(mouse.column, mouse.row);
                if app.viewport.search.hovered_dir.get() != next_dir {
                    app.viewport.search.hovered_dir.set(next_dir);
                    dirty = true;
                }
            }
            if update_scrollbar_hover(app, mouse.column, mouse.row, now) {
                dirty = true;
            }
            if update_pointer_hover(app, mouse.column, mouse.row) {
                dirty = true;
            }
            return (None, dirty);
        }
        MouseEventKind::ScrollUp => {
            return handle_mouse_wheel(mouse, app, now, ScrollDirection::Up);
        }
        MouseEventKind::ScrollDown => {
            return handle_mouse_wheel(mouse, app, now, ScrollDirection::Down);
        }
        MouseEventKind::Down(MouseButton::Left) => {
            app.viewport.suppress_next_left_mouse_up = false;
            app.viewport.selection_auto_scroll = None;
            if app.viewport.search.active
                && let Some(dir) = app
                    .viewport
                    .search
                    .nav_direction_at(mouse.column, mouse.row)
            {
                if let Some(row) = app.viewport.search.step(dir) {
                    scroll_transcript_to_row(app, row);
                }
                app.viewport.suppress_next_left_mouse_up = true;
                return (None, true);
            }
            if let Some(pill) = app.viewport.jump_to_latest_rect.get()
                && mouse.column >= pill.x
                && mouse.column < pill.right()
                && mouse.row >= pill.y
                && mouse.row < pill.bottom()
            {
                app.scroll_transcript_to_end();
                app.viewport.screen_selection = None;
                app.viewport.last_click = None;
                app.viewport.jump_to_latest_rect.set(None);
                app.host.hovered_pointer_shape = crate::tui::terminal::PointerShape::Default;
                app.viewport.scrollbar_interaction.mark_activity(now);
                app.viewport.suppress_next_left_mouse_up = true;
                return (None, true);
            }
            if app.modal.trust_prompt.is_none()
                && let Some(effect) =
                    crate::tui::ratatui_host::dispatch_tui_region_mouse(app, mouse)
            {
                app.viewport.screen_selection = None;
                app.host.pending_tui_effects.push(effect);
                app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
                app.viewport.suppress_next_left_mouse_up = true;
                return (None, true);
            }
            let pos = Position::new(mouse.column, mouse.row);
            let click_count = register_click_count(app, surface, pos, now);
            app.viewport.screen_selection = match click_count {
                2 => ScreenSelection::begin_word(surface, pos),
                3 => ScreenSelection::begin_line(surface, pos),
                _ => ScreenSelection::begin(surface, pos),
            };
            return (None, true);
        }
        MouseEventKind::Down(MouseButton::Right | MouseButton::Middle) => {
            if app.modal.trust_prompt.is_none()
                && let Some(effect) =
                    crate::tui::ratatui_host::dispatch_tui_region_mouse(app, mouse)
            {
                app.host.pending_tui_effects.push(effect);
                app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
                return (None, true);
            }
        }
        MouseEventKind::Drag(MouseButton::Left) => {
            let pos = Position::new(mouse.column, mouse.row);
            if let Some(selection) = &mut app.viewport.screen_selection {
                selection.drag_to(surface, pos);
                update_selection_auto_scroll(app, pos);
                return (None, true);
            }
            return (None, false);
        }
        MouseEventKind::Up(MouseButton::Left) => {
            if std::mem::take(&mut app.viewport.suppress_next_left_mouse_up) {
                app.viewport.selection_auto_scroll = None;
                app.viewport.screen_selection = None;
                return (None, false);
            }
            app.viewport.selection_auto_scroll = None;
            let keep = app
                .viewport
                .screen_selection
                .as_mut()
                .is_some_and(|selection| {
                    selection.finish(surface, Position::new(mouse.column, mouse.row))
                });
            if !keep {
                app.viewport.screen_selection = None;
                if app.modal.trust_prompt.is_none()
                    && let Some(effect) =
                        crate::tui::ratatui_host::dispatch_tui_region_mouse(app, mouse)
                {
                    app.host.pending_tui_effects.push(effect);
                    app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
                    return (None, true);
                }
                handle_transcript_click(app, mouse.column, mouse.row);
                return (None, true);
            } else if app.host.ui_settings.fullscreen_copy_on_select
                && let Some(text) = app
                    .viewport
                    .screen_selection
                    .and_then(|selection| selected_text_for_copy(app, surface, selection))
            {
                return (Some(text), true);
            }
            return (None, true);
        }
        _ => {}
    }
    (None, false)
}

fn clear_tui_hover(app: &mut App) -> bool {
    app.host.hovered_pointer_shape = crate::tui::terminal::PointerShape::Default;
    app.host.hovered_tui_spot.take().is_some()
}

pub(in crate::tui) fn effective_pointer_shape(app: &App) -> crate::tui::terminal::PointerShape {
    use crate::tui::terminal::PointerShape;
    if app.modal.trust_prompt.is_some()
        || app
            .active_bottom_view()
            .is_some_and(|view| view != BottomPaneView::PluginOverlay)
    {
        return PointerShape::Default;
    }
    if app
        .viewport
        .scrollbar_interaction
        .drag_grab_offset
        .is_some()
    {
        return PointerShape::Grabbing;
    }
    app.host.hovered_pointer_shape
}

fn find_block_at_line(
    blocks: &[crate::tui::layout_cache::CachedTranscriptBlock],
    target_line: usize,
) -> Option<&crate::tui::layout_cache::CachedTranscriptBlock> {
    let idx =
        blocks.partition_point(|block| block.start.saturating_add(block.height) <= target_line);
    blocks.get(idx).filter(|block| {
        target_line >= block.start && target_line < block.start.saturating_add(block.height)
    })
}

fn update_pointer_hover(app: &mut App, column: u16, row: u16) -> bool {
    use crate::tui::terminal::PointerShape;

    if app.modal.trust_prompt.is_some() || app.active_bottom_view().is_some() {
        return clear_tui_hover(app);
    }
    if app
        .viewport
        .scrollbar_interaction
        .drag_grab_offset
        .is_some()
    {
        let dirty = app.host.hovered_tui_spot.take().is_some();
        app.host.hovered_pointer_shape = PointerShape::Grabbing;
        return dirty;
    }
    if app.viewport.scrollbar_interaction.hovered {
        let dirty = app.host.hovered_tui_spot.take().is_some();
        app.host.hovered_pointer_shape = PointerShape::Grab;
        return dirty;
    }
    if app.viewport.search.active && app.viewport.search.hovered_dir.get().is_some() {
        let dirty = app.host.hovered_tui_spot.take().is_some();
        app.host.hovered_pointer_shape = PointerShape::Pointer;
        return dirty;
    }
    if let Some(pill) = app.viewport.jump_to_latest_rect.get()
        && column >= pill.x
        && column < pill.right()
        && row >= pill.y
        && row < pill.bottom()
    {
        let dirty = app.host.hovered_tui_spot.take().is_some();
        app.host.hovered_pointer_shape = PointerShape::Pointer;
        return dirty;
    }
    if app.has_active_plugin_popover() {
        let pop = app.host.last_plugin_popover_area.get();
        if !pop.is_empty()
            && column >= pop.x
            && column < pop.right()
            && row >= pop.y
            && row < pop.bottom()
        {
            return clear_tui_hover(app);
        }
    }
    if let Some(cursor) = crate::tui::ratatui_host::tui_region_hover_cursor(app, column, row) {
        let dirty = app.host.hovered_tui_spot.take().is_some();
        app.host.hovered_pointer_shape = match cursor {
            pi_plugin::ratatui::TuiCursor::Pointer => PointerShape::Pointer,
            pi_plugin::ratatui::TuiCursor::Default => PointerShape::Default,
        };
        return dirty;
    }

    let area = app.viewport.last_transcript_area.get();
    if area.is_empty()
        || column < area.x
        || column >= area.right()
        || row < area.y
        || row >= area.bottom()
        || (app.transcript.items.is_empty() && !app.host.tui_registry.has_transcript_middleware())
    {
        return clear_tui_hover(app);
    }

    let content_width =
        scrollbar::transcript_content_width(area.width, app.host.ui_settings.fullscreen_scrollbar);
    let gutter = horizontal_gutter(area.width);
    let layout = cached_transcript_layout(app, content_width, gutter, app.effective_appearance());
    let viewport = usize::from(area.height);
    let max_scroll = layout.line_count.saturating_sub(viewport);
    let scroll = app.sync_transcript_scroll(max_scroll);
    let target_line = scroll.saturating_add(usize::from(row.saturating_sub(area.y)));
    let target_col = usize::from(column.saturating_sub(area.x));

    let (next_tui_spot, next_shape) = if let Some(block) =
        find_block_at_line(&layout.blocks, target_line)
    {
        let rel_line = target_line.saturating_sub(block.start);
        if block.links.iter().any(|link| {
            link.line == rel_line && target_col >= link.col_start && target_col < link.col_end
        }) {
            (None, PointerShape::Pointer)
        } else if let Some(spot) = block
            .tui_spots
            .iter()
            .filter(|spot| {
                spot.line == rel_line && target_col >= spot.col_start && target_col < spot.col_end
            })
            .min_by_key(|spot| spot.col_end.saturating_sub(spot.col_start))
        {
            let shape = match spot.cursor {
                pi_plugin::ratatui::TuiCursor::Pointer => PointerShape::Pointer,
                pi_plugin::ratatui::TuiCursor::Default => PointerShape::Default,
            };
            (Some((spot.key(), spot.cursor)), shape)
        } else if block.tool_group_key.is_none()
            && let Some(index) = block.transcript_index
            && (app.is_item_expandable_card(index)
                || app.is_assistant_thinking_row_expandable(
                    index,
                    rel_line,
                    !block.tui_spots.is_empty(),
                ))
        {
            (None, PointerShape::Pointer)
        } else {
            (None, PointerShape::Default)
        }
    } else {
        (None, PointerShape::Default)
    };

    app.host.hovered_pointer_shape = next_shape;
    if app.host.hovered_tui_spot != next_tui_spot {
        app.host.hovered_tui_spot = next_tui_spot;
        true
    } else {
        false
    }
}

fn current_scrollbar_geometry(
    app: &App,
    include_hidden_auto: bool,
    now: Instant,
) -> Option<scrollbar::ScrollbarGeometry> {
    if app.modal.trust_prompt.is_some() || app.active_bottom_view().is_some() {
        return None;
    }
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty() {
        return None;
    }
    let mode = app.host.ui_settings.fullscreen_scrollbar;
    let content_width = scrollbar::transcript_content_width(area.width, mode);
    let gutter = horizontal_gutter(area.width);
    let layout = cached_transcript_layout(app, content_width, gutter, app.effective_appearance());
    let viewport = usize::from(area.height);
    let max_scroll = layout.line_count.saturating_sub(viewport);
    let scroll_top = app.transcript_scroll_top(max_scroll);
    scrollbar::scrollbar_geometry(
        area,
        layout.line_count,
        scroll_top,
        mode,
        &app.viewport.scrollbar_interaction,
        include_hidden_auto,
        now,
    )
}

fn update_scrollbar_hover(app: &mut App, column: u16, row: u16, now: Instant) -> bool {
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty() {
        if app.viewport.scrollbar_interaction.hovered {
            app.viewport.scrollbar_interaction.hovered = false;
            return true;
        }
        return false;
    }
    let scrollbar_col = area.x.saturating_add(area.width.saturating_sub(1));
    if column != scrollbar_col || row < area.y || row >= area.bottom() {
        if app.viewport.scrollbar_interaction.hovered {
            app.viewport.scrollbar_interaction.hovered = false;
            app.viewport.scrollbar_interaction.mark_activity(now);
            return true;
        }
        return false;
    }
    let over = current_scrollbar_geometry(app, true, now).is_some_and(|geom| {
        column == geom.column
            && row >= geom.track_top
            && row < geom.track_top.saturating_add(geom.track_height)
    });
    if over != app.viewport.scrollbar_interaction.hovered {
        app.viewport.scrollbar_interaction.hovered = over;
        app.viewport.scrollbar_interaction.mark_activity(now);
        true
    } else {
        false
    }
}

fn handle_scrollbar_mouse(mouse: MouseEvent, app: &mut App, now: Instant) -> bool {
    if let Some(grab_offset) = app.viewport.scrollbar_interaction.drag_grab_offset {
        match mouse.kind {
            MouseEventKind::Up(MouseButton::Left) => {
                app.viewport.scrollbar_interaction.drag_grab_offset = None;
                update_scrollbar_hover(app, mouse.column, mouse.row, now);
                return true;
            }
            MouseEventKind::Drag(MouseButton::Left) | MouseEventKind::Moved => {
                if let Some(geom) = current_scrollbar_geometry(app, true, now) {
                    let target_top =
                        scrollbar::scroll_top_for_pointer(geom, mouse.row, grab_offset);
                    app.scroll_transcript_to(target_top, geom.max_scroll_top, false);
                    app.viewport.scrollbar_interaction.mark_activity(now);
                }
                return true;
            }
            _ => return false,
        }
    }
    if !matches!(mouse.kind, MouseEventKind::Down(MouseButton::Left)) {
        return false;
    }
    let Some(geom) = current_scrollbar_geometry(app, true, now) else {
        return false;
    };
    if mouse.column != geom.column
        || mouse.row < geom.track_top
        || mouse.row >= geom.track_top.saturating_add(geom.track_height)
    {
        return false;
    }
    app.viewport.screen_selection = None;
    app.viewport.selection_auto_scroll = None;
    app.viewport.last_click = None;
    app.viewport.scrollbar_interaction.hovered = true;
    app.viewport.scrollbar_interaction.mark_activity(now);
    let on_thumb =
        mouse.row >= geom.thumb_top && mouse.row < geom.thumb_top.saturating_add(geom.thumb_height);
    let grab_offset = if on_thumb {
        mouse.row.saturating_sub(geom.thumb_top)
    } else {
        geom.thumb_height / 2
    };
    if !on_thumb {
        let target_top = scrollbar::scroll_top_for_pointer(geom, mouse.row, grab_offset);
        app.scroll_transcript_to(target_top, geom.max_scroll_top, false);
    }
    app.viewport.scrollbar_interaction.drag_grab_offset = Some(grab_offset);
    true
}

fn register_click_count(
    app: &mut App,
    surface: &ScreenTextSurface,
    pos: Position,
    now: Instant,
) -> u8 {
    let word = surface.word_range_at(pos);
    let count = match (word, app.viewport.last_click) {
        (Some((start, end)), Some(prev))
            if now.saturating_duration_since(prev.timestamp) <= DOUBLE_CLICK_INTERVAL
                && prev.row == pos.y
                && prev.word_start == start.x
                && prev.word_end == end.x =>
        {
            (prev.count % 3) + 1
        }
        _ => 1,
    };
    app.viewport.last_click = word.map(|(start, end)| LastClickState {
        timestamp: now,
        count,
        row: pos.y,
        word_start: start.x,
        word_end: end.x,
    });
    count
}

fn update_selection_auto_scroll(app: &mut App, pos: Position) {
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty()
        || !app
            .viewport
            .screen_selection
            .is_some_and(ScreenSelection::is_dragging)
    {
        app.viewport.selection_auto_scroll = None;
        return;
    }
    let dir = if pos.y <= area.y {
        -1
    } else if pos.y >= area.bottom().saturating_sub(1) {
        1
    } else {
        0
    };
    app.viewport.selection_auto_scroll = (dir != 0).then_some((dir, pos));
}

pub(in crate::tui) fn step_selection_auto_scroll(
    app: &mut App,
    surface: &ScreenTextSurface,
) -> bool {
    let Some((dir, pointer)) = app.viewport.selection_auto_scroll else {
        return false;
    };
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty() {
        app.viewport.selection_auto_scroll = None;
        return false;
    }
    let moved = if dir < 0 {
        app.scroll_transcript_up(1)
    } else {
        app.scroll_transcript_down(1)
    };
    if !moved {
        return false;
    }
    let shift: isize = if dir < 0 { 1 } else { -1 };
    if let Some(selection) = &mut app.viewport.screen_selection {
        selection.shift_rows(shift, area);
        selection.drag_to(surface, pointer);
    }
    app.viewport
        .scrollbar_interaction
        .mark_activity(Instant::now());
    true
}

pub(in crate::tui) fn scroll_region_visual_rows(
    block: &crate::tui::layout_cache::CachedTranscriptBlock,
    region: &pi_plugin::ratatui::TuiScrollRegion,
) -> (usize, usize) {
    if region.line_start >= region.line_end {
        return (0, 0);
    }
    let Some(starts) = block.wrapped_row_starts.as_ref() else {
        return (region.line_start, region.line_end);
    };
    let vis_start = starts
        .get(region.line_start)
        .copied()
        .unwrap_or(block.height);
    let vis_end = if region.line_end >= starts.len() {
        block.height
    } else {
        starts[region.line_end]
    };
    (vis_start, vis_end)
}

fn dispatch_transcript_scroll_region(
    app: &mut App,
    column: u16,
    row: u16,
    delta_lines: isize,
) -> bool {
    if delta_lines == 0 {
        return false;
    }
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty()
        || column < area.x
        || column >= area.right()
        || row < area.y
        || row >= area.bottom()
    {
        return false;
    }
    let content_width =
        scrollbar::transcript_content_width(area.width, app.host.ui_settings.fullscreen_scrollbar);
    let gutter = horizontal_gutter(area.width);
    let layout = cached_transcript_layout(app, content_width, gutter, app.effective_appearance());
    let viewport = usize::from(area.height);
    let max_scroll = layout.line_count.saturating_sub(viewport);
    let scroll = app.transcript_scroll_top(max_scroll);
    let target_line = scroll.saturating_add(usize::from(row.saturating_sub(area.y)));
    let target_col = usize::from(column.saturating_sub(area.x));
    if target_col >= usize::from(content_width) {
        return false;
    }

    let Some(block) = find_block_at_line(&layout.blocks, target_line) else {
        return false;
    };
    if block.scroll_regions.is_empty() {
        return false;
    }
    let rel_line = target_line.saturating_sub(block.start);
    let matched = block
        .scroll_regions
        .iter()
        .filter(|region| {
            let (vis_start, vis_end) = scroll_region_visual_rows(block, region);
            rel_line >= vis_start
                && rel_line < vis_end
                && target_col >= region.col_start
                && target_col < region.col_end
        })
        .min_by_key(|region| {
            region
                .line_end
                .saturating_sub(region.line_start)
                .saturating_mul(region.col_end.saturating_sub(region.col_start))
        })
        .cloned();
    let Some(region) = matched else {
        return false;
    };
    app.scroll_tool_region(&region, delta_lines)
}

fn handle_mouse_wheel(
    mouse: MouseEvent,
    app: &mut App,
    now: Instant,
    dir: ScrollDirection,
) -> (Option<String>, bool) {
    if app.modal.trust_prompt.is_none()
        && let Some(effect) = crate::tui::ratatui_host::dispatch_tui_region_mouse(app, mouse)
    {
        app.host.pending_tui_effects.push(effect);
        app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
        return (None, true);
    }
    let had_selection = app.viewport.screen_selection.take().is_some();
    let had_auto_scroll = app.viewport.selection_auto_scroll.take().is_some();
    app.viewport.last_click = None;
    let hover_cleared = clear_tui_hover(app);
    let mut dirty = had_selection || had_auto_scroll || hover_cleared;
    if app.modal.trust_prompt.is_none() {
        let lines = app.viewport.scroll_input.lines(dir);
        let delta = match dir {
            ScrollDirection::Up => -(isize::try_from(lines).unwrap_or(isize::MAX)),
            ScrollDirection::Down => isize::try_from(lines).unwrap_or(isize::MAX),
        };
        if dispatch_transcript_scroll_region(app, mouse.column, mouse.row, delta) {
            return (None, true);
        }
        let moved = match dir {
            ScrollDirection::Up => app.scroll_transcript_up(lines),
            ScrollDirection::Down => app.scroll_transcript_down(lines),
        };
        let scrollbar_was_visible = app
            .viewport
            .scrollbar_interaction
            .transient_visible_until
            .is_some_and(|until| now < until);
        app.viewport.scrollbar_interaction.mark_activity(now);
        if moved
            || (!scrollbar_was_visible
                && app
                    .transcript_scroll_max()
                    .is_none_or(|max_scroll| max_scroll > 0))
        {
            dirty = true;
        }
    }
    (None, dirty)
}

fn handle_transcript_click(app: &mut App, column: u16, row: u16) {
    if app.modal.trust_prompt.is_some() || app.active_bottom_view().is_some() {
        return;
    }
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty()
        || column < area.x
        || column >= area.right()
        || row < area.y
        || row >= area.bottom()
    {
        return;
    }
    let content_width =
        scrollbar::transcript_content_width(area.width, app.host.ui_settings.fullscreen_scrollbar);
    let gutter = horizontal_gutter(area.width);
    let layout = cached_transcript_layout(app, content_width, gutter, app.effective_appearance());
    let viewport = usize::from(area.height);
    let max_scroll = layout.line_count.saturating_sub(viewport);
    let scroll = app.transcript_scroll_top(max_scroll);
    let target_line = scroll.saturating_add(usize::from(row.saturating_sub(area.y)));
    let target_col = usize::from(column.saturating_sub(area.x));

    if let Some(block) = find_block_at_line(&layout.blocks, target_line) {
        let rel_line = target_line.saturating_sub(block.start);
        if let Some(link) = block.links.iter().find(|link| {
            link.line == rel_line && target_col >= link.col_start && target_col < link.col_end
        }) {
            open_url_in_browser(&link.url);
            return;
        }
        if let Some(spot) = block
            .tui_spots
            .iter()
            .filter(|spot| {
                spot.line == rel_line && target_col >= spot.col_start && target_col < spot.col_end
            })
            .min_by_key(|spot| spot.col_end.saturating_sub(spot.col_start))
            .cloned()
        {
            let expand_hint = app.expand_key_hint();
            let env = crate::tui::ratatui_host::build_layout_env(
                app,
                usize::from(content_width),
                usize::from(app.host.ui_settings.output_pad),
                &expand_hint,
            );
            let effect = crate::tui::layout_cache::with_synced_mw_entries(app, |entries| {
                app.host.tui_registry.dispatch_spot_event(
                    &spot,
                    pi_plugin::ratatui::TuiSpotEvent::Click,
                    entries,
                    &env,
                )
            });
            if !effect.is_none() {
                if !matches!(
                    effect,
                    pi_plugin::ratatui::TuiEffect::CopyToClipboard { .. }
                ) {
                    app.note_transcript_click_anchor(scroll, target_line, viewport);
                }
                app.host.pending_tui_effects.push(effect);
                app.host.transcript_ui_revision = app.host.transcript_ui_revision.wrapping_add(1);
            }
            return;
        }
        if block.tool_group_key.is_some() {
            return;
        }
        if let Some(index) = block.transcript_index {
            let block_start = block.start;
            if app.toggle_item_expansion(index) {
                if !app.item_expanded(index) && block_start < scroll {
                    app.scroll_transcript_to(block_start, max_scroll, false);
                } else {
                    app.note_transcript_click_anchor(scroll, block_start, viewport);
                }
            }
        }
    }
}

pub(in crate::tui) fn open_http_url_in_browser(url: &str) {
    let trimmed = url.trim();
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return;
    }
    open_url_in_browser(trimmed);
}

fn open_url_in_browser(url: &str) {
    let trimmed = url.trim();
    if !(trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("file://"))
    {
        return;
    }
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open").arg(trimmed).spawn();
    #[cfg(target_os = "linux")]
    let _ = std::process::Command::new("xdg-open").arg(trimmed).spawn();
    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd")
        .args(["/C", "start", "", trimmed])
        .spawn();
}

pub(in crate::tui) fn handle_mouse_event(
    mouse: MouseEvent,
    app: &mut App,
    surface: &ScreenTextSurface,
    clipboard: &mut impl ClipboardWriter,
) -> bool {
    let (copied, mut dirty) = handle_mouse_inner(mouse, app, surface);
    if let Some(text) = copied {
        write_copied_text(app, clipboard, &text);
        dirty = true;
    }
    let queued = std::mem::take(&mut app.host.pending_tui_effects);
    if !queued.is_empty() {
        dirty = true;
    }
    for effect in queued {
        let needs_reload = crate::tui::ratatui_host::execute_tui_effect_without_session(
            effect,
            app,
            Some(clipboard),
        );
        if needs_reload {
            app.host
                .pending_tui_effects
                .push(pi_plugin::ratatui::TuiEffect::RequestReload);
        }
    }
    if matches!(mouse.kind, MouseEventKind::Up(MouseButton::Left))
        && app.viewport.screen_selection.is_none()
        && app
            .viewport
            .scrollbar_interaction
            .drag_grab_offset
            .is_none()
        && update_pointer_hover(app, mouse.column, mouse.row)
    {
        dirty = true;
    }
    dirty
}
