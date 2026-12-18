//! Anchored detail [`PillPopoverOverlay`] state, key/mouse interaction, and frame rendering.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pi_plugin::ratatui::buffer::Buffer;
use pi_plugin::ratatui::chrome::{paint_line_with_bg, truncate_width};
use pi_plugin::ratatui::layout::Rect;
use pi_plugin::ratatui::style::{Color, Modifier, Style};
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{
    PopoverOutsideClick, ThemeBgToken, ThemeToken, TuiCursor, TuiEffect, TuiHost, TuiKeyCode,
    TuiKeyEvent, TuiMouseButton, TuiMouseEvent, TuiMouseEventKind, TuiOverlay, TuiOverlayPlacement,
    TuiOverlayUpdate,
};
use unicode_width::UnicodeWidthStr;

use crate::config::{StarlineIconMode, StarlineSegment};
use crate::context_breakdown::StarlineContextBreakdown;
use crate::runtime_state::StarlineSessionSnapshot;

use super::super::state::{ActivityRow, StarlineUiState};
use super::paint_line;
use super::views::{
    PickerRow, PopoverAction, build_activity_list_lines, build_activity_preview_lines,
    build_context_grid_lines, build_git_lines, build_picker_lines, build_picker_rows,
    build_queue_lines, build_tps_lines, initial_picker_selection,
};

struct CachedPickerRows {
    revision: u64,
    rows: Arc<[PickerRow]>,
}

/// Anchored detail & picker popover opened by clicking a Starline footer pill or running `/starline <pill>`.
pub(crate) struct PillPopoverOverlay {
    ui_state: Arc<StarlineUiState>,
    segment: StarlineSegment,
    anchor_x: u16,
    anchor_y: u16,
    anchor_rect: Rect,
    scroll: usize,
    selected: Option<usize>,
    /// Last rendered `max_scroll` for read-only popovers so wheel/key down never overshoots.
    last_max_scroll: AtomicUsize,
    /// Last rendered scrollable row count for activity popovers (excludes pinned preview footer).
    last_list_visible: AtomicUsize,
    /// Revision-keyed picker row cache avoiding redundant `ModelsContext` queries per event/frame.
    picker_cache: Mutex<CachedPickerRows>,
}

impl PillPopoverOverlay {
    pub(crate) fn new(
        ui_state: Arc<StarlineUiState>,
        segment: StarlineSegment,
        anchor_x: u16,
        anchor_y: u16,
    ) -> Self {
        let rev = ui_state.revision();
        let initial_rows: Arc<[PickerRow]> = if is_picker_segment(segment) {
            Arc::from(build_picker_rows(&ui_state, segment))
        } else {
            Arc::from([])
        };
        let selected = if is_activity_segment(segment) {
            (!ui_state.activities_snapshot().is_empty()).then_some(0)
        } else {
            initial_picker_selection(&initial_rows)
        };
        let initial_visible = 12usize;
        let scroll = selected
            .filter(|&sel| sel >= initial_visible)
            .map(|sel| sel + 2 - initial_visible)
            .unwrap_or(0);
        Self {
            ui_state,
            segment,
            anchor_x,
            anchor_y,
            anchor_rect: Rect::default(),
            scroll,
            selected,
            last_max_scroll: AtomicUsize::new(usize::MAX),
            last_list_visible: AtomicUsize::new(12),
            picker_cache: Mutex::new(CachedPickerRows {
                revision: rev,
                rows: initial_rows,
            }),
        }
    }

    pub(crate) fn with_anchor_rect(mut self, anchor_rect: Rect) -> Self {
        self.anchor_rect = anchor_rect;
        self
    }

    fn picker_rows(&self) -> Arc<[PickerRow]> {
        if !is_picker_segment(self.segment) {
            return Arc::from([]);
        }
        let rev = self.ui_state.revision();
        let mut cache = self
            .picker_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.revision != rev {
            cache.rows = Arc::from(build_picker_rows(&self.ui_state, self.segment));
            cache.revision = rev;
        }
        Arc::clone(&cache.rows)
    }

    fn execute_action(&mut self, action: PopoverAction) -> TuiOverlayUpdate<()> {
        match action {
            PopoverAction::NoOp => TuiOverlayUpdate::Complete(()),
            PopoverAction::RunCommand(cmd) => {
                TuiOverlayUpdate::CompleteWithEffect((), TuiEffect::RunCommand(cmd))
            }
            PopoverAction::RunCommands(cmds) => TuiOverlayUpdate::CompleteWithEffect(
                (),
                TuiEffect::batch(cmds.into_iter().map(TuiEffect::RunCommand).collect()),
            ),
        }
    }

    fn display_title(&self, breakdown: Option<&StarlineContextBreakdown>) -> String {
        if self.segment == StarlineSegment::Context
            && let Some(breakdown) = breakdown
            && let Some(pct) = breakdown.percent()
        {
            let prefix = if breakdown.measured.is_none() {
                "~"
            } else {
                ""
            };
            return format!("Context · {prefix}{:.0}%", pct.clamp(0.0, 100.0));
        }
        if self.segment == StarlineSegment::Subagents {
            let rows = self.ui_state.activities_snapshot();
            if rows.iter().any(|row| row.kind != "subagent") {
                return "Activities".to_string();
            }
        }
        self.title().to_string()
    }

    fn border_token(
        &self,
        snap: &StarlineSessionSnapshot,
        breakdown: Option<&StarlineContextBreakdown>,
    ) -> ThemeToken {
        match self.segment {
            StarlineSegment::Model => ThemeToken::Accent,
            StarlineSegment::Thinking => match snap.thinking.trim() {
                "minimal" => ThemeToken::ThinkingMinimal,
                "low" => ThemeToken::ThinkingLow,
                "medium" => ThemeToken::ThinkingMedium,
                "high" => ThemeToken::ThinkingHigh,
                "xhigh" => ThemeToken::ThinkingXhigh,
                "max" => ThemeToken::ThinkingMax,
                _ => ThemeToken::BorderAccent,
            },
            StarlineSegment::Context => {
                if let Some(pct) = breakdown.and_then(StarlineContextBreakdown::percent) {
                    if pct >= 85.0 {
                        return ThemeToken::Error;
                    } else if pct >= 65.0 {
                        return ThemeToken::Warning;
                    } else {
                        return ThemeToken::Success;
                    }
                }
                ThemeToken::BorderAccent
            }
            _ => ThemeToken::BorderAccent,
        }
    }

    fn effective_activity_selection(&self, rows: &[ActivityRow]) -> Option<usize> {
        (!rows.is_empty()).then(|| self.selected.map_or(0, |i| i.min(rows.len() - 1)))
    }

    fn build_lines(
        &self,
        host: &dyn TuiHost,
        inner_w: usize,
        snap: &StarlineSessionSnapshot,
        breakdown: Option<&StarlineContextBreakdown>,
    ) -> Vec<(Line<'static>, bool)> {
        let theme = host.theme();
        let use_nerd =
            self.ui_state.config().icon_mode == StarlineIconMode::Nerd && !theme.ascii_only();

        if is_picker_segment(self.segment) {
            let rows = self.picker_rows();
            return build_picker_lines(&rows, self.selected, use_nerd, host);
        }

        if is_activity_segment(self.segment) {
            let rows = self.ui_state.activities_snapshot();
            let selected = self.effective_activity_selection(&rows);
            return build_activity_list_lines(&rows, selected, host);
        }

        let runtime = self.ui_state.runtime();
        let plain = match self.segment {
            StarlineSegment::Context => {
                if let Some(breakdown) = breakdown {
                    build_context_grid_lines(breakdown, snap, host, use_nerd, inner_w)
                } else {
                    vec![Line::from(Span::styled(
                        " Context window usage pending first model turn",
                        theme.fg(ThemeToken::Muted),
                    ))]
                }
            }
            StarlineSegment::Git => {
                let git = runtime.probes().git_snapshot();
                build_git_lines(git.as_deref(), host)
            }
            StarlineSegment::Queue => {
                let (steering, follow_up) = runtime.pending_messages();
                build_queue_lines(&steering, &follow_up, host)
            }
            StarlineSegment::Tps => build_tps_lines(snap, host),
            other => vec![Line::from(Span::styled(
                format!("No popover view for `{}`", other.as_str()),
                theme.fg(ThemeToken::Muted),
            ))],
        };
        plain.into_iter().map(|line| (line, false)).collect()
    }
}

const fn is_picker_segment(segment: StarlineSegment) -> bool {
    matches!(segment, StarlineSegment::Model | StarlineSegment::Thinking)
}

const fn is_activity_segment(segment: StarlineSegment) -> bool {
    matches!(segment, StarlineSegment::Subagents)
}

fn activity_row_action(row: &ActivityRow, key: TuiKeyCode) -> Option<PopoverAction> {
    use pi_plugin::ActivityStatus;
    let safe_task_id = !row.id.is_empty() && !row.id.chars().any(char::is_whitespace);
    let is_bg_task = matches!(row.kind.as_str(), "shell" | "codemode");
    match key {
        TuiKeyCode::Char('x') => {
            if !row.status.is_in_flight() {
                return None;
            }
            if is_bg_task && safe_task_id {
                Some(PopoverAction::RunCommand(format!("/tasks stop {}", row.id)))
            } else if row.kind == "subagent" {
                Some(PopoverAction::RunCommand(format!(
                    "/subagents:interrupt {}",
                    serde_json::json!({ "target": row.id })
                )))
            } else {
                None
            }
        }
        TuiKeyCode::Enter | TuiKeyCode::Char('l') => {
            if is_bg_task && safe_task_id {
                Some(PopoverAction::RunCommand(format!("/tasks log {}", row.id)))
            } else {
                None
            }
        }
        TuiKeyCode::Char('p') => {
            if row.kind == "subagent"
                && row.status.is_in_flight()
                && row.status != ActivityStatus::Suspended
            {
                Some(PopoverAction::RunCommand(format!(
                    "/subagents:suspend {}",
                    serde_json::json!({ "target": row.id })
                )))
            } else {
                None
            }
        }
        TuiKeyCode::Char('r') => {
            if row.kind == "subagent" && row.status == ActivityStatus::Suspended {
                Some(PopoverAction::RunCommand(format!(
                    "/subagents:resume {}",
                    serde_json::json!({ "target": row.id })
                )))
            } else {
                None
            }
        }
        _ => None,
    }
}

impl TuiOverlay for PillPopoverOverlay {
    type Output = ();

    fn title(&self) -> &str {
        self.segment.label()
    }

    fn placement(&self) -> TuiOverlayPlacement {
        let (max_width, max_height) = match self.segment {
            StarlineSegment::Context => {
                let extra = self
                    .ui_state
                    .runtime()
                    .context_breakdown()
                    .is_some_and(|b| b.undeclared_mcp_tools > 0);
                (66, if extra { 15 } else { 14 })
            }
            StarlineSegment::Model => {
                let count = self.picker_rows().len();
                let h = (count as u16).saturating_add(2).clamp(5, 14);
                (58, h)
            }
            StarlineSegment::Thinking => {
                let count = self.picker_rows().len();
                let h = (count as u16).saturating_add(2).clamp(4, 10);
                (34, h)
            }
            StarlineSegment::Subagents => (64, 16),
            _ => (56, 14),
        };
        TuiOverlayPlacement::Popover {
            anchor_x: self.anchor_x,
            anchor_y: self.anchor_y,
            max_width,
            max_height,
            outside_click: PopoverOutsideClick::DismissAndPassthroughExcept(self.anchor_rect),
        }
    }

    fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
        let wanted = match self.segment {
            StarlineSegment::Context => 14,
            StarlineSegment::Model | StarlineSegment::Thinking => {
                let count = self.picker_rows().len();
                (count as u16).saturating_add(2).clamp(4, 14)
            }
            _ => 12,
        };
        wanted.min(max_height).max(4.min(max_height))
    }

    fn render(&self, area: Rect, buf: &mut Buffer, host: &dyn TuiHost) {
        if area.width < 6 || area.height < 3 {
            return;
        }
        let runtime = self.ui_state.runtime();
        let snap = runtime.snapshot();
        let breakdown = (self.segment == StarlineSegment::Context)
            .then(|| runtime.context_breakdown())
            .flatten();

        let theme = host.theme();
        let border_style = theme.fg(self.border_token(&snap, breakdown.as_deref()));
        let title_style = theme.fg(ThemeToken::Accent).add_modifier(Modifier::BOLD);
        let bg = theme
            .resolve_color("customMessageBg")
            .unwrap_or(Color::Reset);
        let selected_bg = theme
            .bg(ThemeBgToken::SelectedBg)
            .unwrap_or(Color::DarkGray);
        let fill_style = Style::default().bg(bg);

        for y in area.y..area.bottom() {
            for x in area.x..area.right() {
                buf[(x, y)].set_symbol(" ").set_style(fill_style);
            }
        }

        let inner_w = usize::from(area.width.saturating_sub(2));
        let title_text = format!(" {} ", self.display_title(breakdown.as_deref()));
        let title_w = UnicodeWidthStr::width(title_text.as_str());
        let right_rule = inner_w.saturating_sub(title_w.saturating_add(1));

        // Top border: ╭─ Title ───────╮
        let top_line = Line::from(vec![
            Span::styled("╭─", border_style.bg(bg)),
            Span::styled(truncate_width(&title_text, inner_w), title_style.bg(bg)),
            Span::styled(format!("{}╮", "─".repeat(right_rule)), border_style.bg(bg)),
        ]);
        paint_line(buf, area.x, area.y, area.width, &top_line);

        // Content rows
        let body_rows = usize::from(area.height.saturating_sub(2));
        let (lines, pinned_footer, activity_rows) = if is_activity_segment(self.segment) {
            let rows = self.ui_state.activities_snapshot();
            let sel = self.effective_activity_selection(&rows);
            let list_lines = build_activity_list_lines(&rows, sel, host);
            let mut preview = sel
                .and_then(|i| rows.get(i))
                .map(|row| build_activity_preview_lines(row, host, inner_w))
                .unwrap_or_default();
            // Keep at least 1 scrollable row above the pinned preview footer.
            if body_rows <= 2 || preview.len() >= body_rows {
                preview.clear();
            }
            (list_lines, preview, Some(rows))
        } else {
            (
                self.build_lines(host, inner_w, &snap, breakdown.as_deref()),
                Vec::new(),
                None,
            )
        };
        let list_rows = body_rows.saturating_sub(pinned_footer.len());
        self.last_list_visible
            .store(list_rows.max(1), Ordering::Relaxed);
        let max_scroll = lines.len().saturating_sub(list_rows);
        self.last_max_scroll.store(max_scroll, Ordering::Relaxed);
        let start = self.scroll.min(max_scroll);

        for row_idx in 0..body_rows {
            let y = area.y + 1 + row_idx as u16;
            buf.set_string(area.x, y, "│", border_style.bg(bg));
            buf.set_string(area.right() - 1, y, "│", border_style.bg(bg));
            let row_content: Option<(&Line<'static>, bool)> = if row_idx < list_rows {
                lines.get(start + row_idx).map(|(l, sel)| (l, *sel))
            } else {
                pinned_footer.get(row_idx - list_rows).map(|l| (l, false))
            };
            if let Some((line, is_selected)) = row_content {
                let inner_x = area.x + 1;
                let content_w = area.width.saturating_sub(2);
                let row_bg = if is_selected { selected_bg } else { bg };
                if is_selected {
                    let hi = Style::default().bg(selected_bg);
                    for x in inner_x..inner_x + content_w {
                        buf[(x, y)].set_symbol(" ").set_style(hi);
                    }
                }
                paint_line_with_bg(
                    buf,
                    inner_x,
                    y,
                    content_w,
                    line,
                    (row_bg != Color::Reset).then_some(row_bg),
                );
            }
        }

        // Bottom border: ╰── hint ──╯
        let close_hint = if is_picker_segment(self.segment) {
            " ↑/↓ enter · click · esc "
        } else if let Some(rows) = activity_rows.as_deref() {
            let sel = self
                .effective_activity_selection(rows)
                .and_then(|i| rows.get(i));
            match sel {
                Some(row) if matches!(row.kind.as_str(), "shell" | "codemode") => {
                    " ↑/↓ · x stop · Enter log · esc "
                }
                Some(row) if row.kind == "subagent" => " ↑/↓ · p/r pause/resume · x stop · esc ",
                Some(_) => " ↑/↓ select · esc ",
                None => " esc to close ",
            }
        } else if max_scroll > 0 {
            " ↑/↓ scroll · esc "
        } else {
            " esc to close "
        };
        let hint_w = UnicodeWidthStr::width(close_hint);
        let bottom_line = if inner_w >= hint_w + 2 {
            let left = inner_w - hint_w - 1;
            Line::from(vec![
                Span::styled(format!("╰{}", "─".repeat(left)), border_style.bg(bg)),
                Span::styled(close_hint, theme.fg(ThemeToken::Dim).bg(bg)),
                Span::styled("─╯", border_style.bg(bg)),
            ])
        } else {
            Line::from(Span::styled(
                format!("╰{}╯", "─".repeat(inner_w)),
                border_style.bg(bg),
            ))
        };
        paint_line(buf, area.x, area.bottom() - 1, area.width, &bottom_line);
    }

    fn handle_key(&mut self, key: TuiKeyEvent, area: Rect) -> TuiOverlayUpdate<Self::Output> {
        let visible = if area.height >= 3 {
            usize::from(area.height.saturating_sub(2))
        } else {
            12
        };

        if is_activity_segment(self.segment) {
            let rows = self.ui_state.activities_snapshot();
            let list_visible = self
                .last_list_visible
                .load(Ordering::Relaxed)
                .min(visible.max(1))
                .max(1);
            if rows.is_empty() {
                return match key.code {
                    TuiKeyCode::Esc | TuiKeyCode::Char('q') | TuiKeyCode::Enter => {
                        TuiOverlayUpdate::Complete(())
                    }
                    _ => TuiOverlayUpdate::Ignored,
                };
            }
            let current = self.effective_activity_selection(&rows).unwrap_or(0);
            self.selected = Some(current);
            return match key.code {
                TuiKeyCode::Esc | TuiKeyCode::Char('q') => TuiOverlayUpdate::Complete(()),
                TuiKeyCode::Up | TuiKeyCode::Char('k') => {
                    let next = (current + rows.len() - 1) % rows.len();
                    self.selected = Some(next);
                    if next < self.scroll {
                        self.scroll = next;
                    }
                    if next >= self.scroll + list_visible {
                        self.scroll = next + 1 - list_visible;
                    }
                    TuiOverlayUpdate::Handled
                }
                TuiKeyCode::Down | TuiKeyCode::Char('j') => {
                    let next = (current + 1) % rows.len();
                    self.selected = Some(next);
                    if next < self.scroll {
                        self.scroll = next;
                    }
                    if next >= self.scroll + list_visible {
                        self.scroll = next + 1 - list_visible;
                    }
                    TuiOverlayUpdate::Handled
                }
                code => {
                    if let Some(row) = rows.get(current)
                        && let Some(action) = activity_row_action(row, code)
                    {
                        return self.execute_action(action);
                    }
                    if code == TuiKeyCode::Enter {
                        TuiOverlayUpdate::Complete(())
                    } else {
                        TuiOverlayUpdate::Ignored
                    }
                }
            };
        }

        let picker = self.picker_rows();
        let selectable: Vec<usize> = picker
            .iter()
            .enumerate()
            .filter_map(|(idx, row)| row.action.as_ref().map(|_| idx))
            .collect();

        if !selectable.is_empty() {
            match key.code {
                TuiKeyCode::Esc | TuiKeyCode::Char('q') => TuiOverlayUpdate::Complete(()),
                TuiKeyCode::Up | TuiKeyCode::Char('k') => {
                    let next = match self
                        .selected
                        .and_then(|sel| selectable.iter().position(|&i| i == sel))
                    {
                        Some(pos) => selectable[(pos + selectable.len() - 1) % selectable.len()],
                        None => *selectable.last().unwrap_or(&0),
                    };
                    self.selected = Some(next);
                    if next < self.scroll {
                        self.scroll = next;
                    }
                    if next >= self.scroll + visible {
                        self.scroll = next + 1 - visible;
                    }
                    TuiOverlayUpdate::Handled
                }
                TuiKeyCode::Down | TuiKeyCode::Char('j') => {
                    let next = match self
                        .selected
                        .and_then(|sel| selectable.iter().position(|&i| i == sel))
                    {
                        Some(pos) => selectable[(pos + 1) % selectable.len()],
                        None => selectable[0],
                    };
                    self.selected = Some(next);
                    if next < self.scroll {
                        self.scroll = next;
                    }
                    if next >= self.scroll + visible {
                        self.scroll = next + 1 - visible;
                    }
                    TuiOverlayUpdate::Handled
                }
                TuiKeyCode::Enter => {
                    if let Some(sel) = self.selected
                        && let Some(row) = picker.get(sel)
                        && let Some(action) = row.action.clone()
                    {
                        return self.execute_action(action);
                    }
                    TuiOverlayUpdate::Complete(())
                }
                _ => TuiOverlayUpdate::Ignored,
            }
        } else {
            let max_scroll = self.last_max_scroll.load(Ordering::Relaxed);
            match key.code {
                TuiKeyCode::Esc | TuiKeyCode::Char('q') | TuiKeyCode::Enter => {
                    TuiOverlayUpdate::Complete(())
                }
                TuiKeyCode::Up | TuiKeyCode::Char('k') => {
                    self.scroll = self.scroll.min(max_scroll).saturating_sub(1);
                    TuiOverlayUpdate::Handled
                }
                TuiKeyCode::Down | TuiKeyCode::Char('j') => {
                    self.scroll = self
                        .scroll
                        .min(max_scroll)
                        .saturating_add(1)
                        .min(max_scroll);
                    TuiOverlayUpdate::Handled
                }
                _ => TuiOverlayUpdate::Ignored,
            }
        }
    }

    fn handle_mouse(&mut self, mouse: TuiMouseEvent, area: Rect) -> TuiOverlayUpdate<Self::Output> {
        let picker = self.picker_rows();
        let body_rows = usize::from(area.height.saturating_sub(2));
        let row_at = |y: i32| -> Option<usize> {
            let local_y = u16::try_from(y).ok()?;
            if body_rows == 0 || local_y < 1 || local_y >= area.height.saturating_sub(1) {
                return None;
            }
            Some(self.scroll + usize::from(local_y - 1))
        };

        match mouse.kind {
            TuiMouseEventKind::Wheel => {
                if let Some(delta) = mouse.wheel_delta {
                    let max_scroll = if !picker.is_empty() {
                        picker.len().saturating_sub(body_rows.max(1))
                    } else {
                        self.last_max_scroll.load(Ordering::Relaxed)
                    };
                    if delta < 0 {
                        self.scroll = self.scroll.min(max_scroll).saturating_sub(1);
                    } else if delta > 0 {
                        self.scroll = self
                            .scroll
                            .min(max_scroll)
                            .saturating_add(1)
                            .min(max_scroll);
                    }
                    return TuiOverlayUpdate::Handled;
                }
                TuiOverlayUpdate::Ignored
            }
            TuiMouseEventKind::Move => {
                if is_activity_segment(self.segment) {
                    let rows = self.ui_state.activities_snapshot();
                    let list_visible = self.last_list_visible.load(Ordering::Relaxed);
                    if let Ok(local_y) = u16::try_from(mouse.y)
                        && local_y >= 1
                        && usize::from(local_y - 1) < list_visible
                        && let Some(idx) = row_at(mouse.y)
                        && idx < rows.len()
                        && self.selected != Some(idx)
                    {
                        self.selected = Some(idx);
                        return TuiOverlayUpdate::Handled;
                    }
                    return TuiOverlayUpdate::Ignored;
                }
                if !picker.is_empty()
                    && let Some(idx) = row_at(mouse.y)
                    && picker.get(idx).is_some_and(|row| row.action.is_some())
                    && self.selected != Some(idx)
                {
                    self.selected = Some(idx);
                    return TuiOverlayUpdate::Handled;
                }
                TuiOverlayUpdate::Ignored
            }
            TuiMouseEventKind::Press if mouse.button == TuiMouseButton::Left => {
                if is_activity_segment(self.segment) {
                    let rows = self.ui_state.activities_snapshot();
                    let list_visible = self.last_list_visible.load(Ordering::Relaxed);
                    if let Ok(local_y) = u16::try_from(mouse.y)
                        && local_y >= 1
                        && usize::from(local_y - 1) < list_visible
                        && let Some(idx) = row_at(mouse.y)
                        && let Some(row) = rows.get(idx)
                    {
                        self.selected = Some(idx);
                        if let Some(action) = activity_row_action(row, TuiKeyCode::Enter) {
                            return self.execute_action(action);
                        }
                        return TuiOverlayUpdate::Handled;
                    }
                    return TuiOverlayUpdate::Effect(TuiEffect::Handled);
                }
                if !picker.is_empty()
                    && let Some(idx) = row_at(mouse.y)
                    && let Some(row) = picker.get(idx)
                    && let Some(action) = row.action.clone()
                {
                    self.selected = Some(idx);
                    return self.execute_action(action);
                }
                TuiOverlayUpdate::Effect(TuiEffect::Handled)
            }
            TuiMouseEventKind::Press => TuiOverlayUpdate::Effect(TuiEffect::Handled),
            _ => TuiOverlayUpdate::Ignored,
        }
    }

    fn hover_cursor(&self, mouse: TuiMouseEvent, area: Rect) -> TuiCursor {
        let body_rows = usize::from(area.height.saturating_sub(2));
        let Ok(local_y) = u16::try_from(mouse.y) else {
            return TuiCursor::Default;
        };
        if body_rows == 0 || local_y < 1 || local_y >= area.height.saturating_sub(1) {
            return TuiCursor::Default;
        }
        let idx = self.scroll + usize::from(local_y - 1);
        if is_activity_segment(self.segment) {
            let list_visible = self.last_list_visible.load(Ordering::Relaxed);
            return if usize::from(local_y - 1) < list_visible
                && idx < self.ui_state.activities_snapshot().len()
            {
                TuiCursor::Pointer
            } else {
                TuiCursor::Default
            };
        }
        let picker = self.picker_rows();
        if picker.get(idx).is_some_and(|row| row.action.is_some()) {
            TuiCursor::Pointer
        } else {
            TuiCursor::Default
        }
    }
}
