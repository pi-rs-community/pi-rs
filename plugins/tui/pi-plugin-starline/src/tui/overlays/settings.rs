//! Live-preview `/starline` bottom-pane settings overlay.

use std::sync::Arc;

use pi_plugin::ratatui::buffer::Buffer;
use pi_plugin::ratatui::chrome::paint_line_with_bg;
use pi_plugin::ratatui::layout::Rect;
use pi_plugin::ratatui::style::{Color, Modifier, Style};
use pi_plugin::ratatui::text::{Line, Span};
use pi_plugin::ratatui::{
    ThemeBgToken, ThemeToken, TuiCursor, TuiHost, TuiKeyCode, TuiKeyEvent, TuiMouseButton,
    TuiMouseEvent, TuiMouseEventKind, TuiOverlay, TuiOverlayUpdate,
};

use crate::config::{StarlineConfig, StarlineConfigPatch, StarlineSegment};

use super::super::state::StarlineUiState;

use super::paint_line;

/// Outcome returned when saving [`StarlineSettingsOverlay`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StarlineSettingsOutcome {
    pub(crate) target_scope: Option<String>,
    pub(crate) patch: StarlineConfigPatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettingsRow {
    Enabled,
    IconMode,
    ProbeGit,
    ProbeRuntime,
    EditorHint,
    Segment(StarlineSegment),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettingsHeaderAction {
    Save,
    Cancel,
}

/// Interactive `/starline` settings panel with live footer preview and mouse selection.
pub(crate) struct StarlineSettingsOverlay {
    ui_state: Arc<StarlineUiState>,
    original: StarlineConfig,
    draft: StarlineConfig,
    target_scope: Option<String>,
    scope_label: String,
    selected: usize,
    scroll: usize,
    rows: Vec<SettingsRow>,
    hovered_action: Option<SettingsHeaderAction>,
}

impl StarlineSettingsOverlay {
    pub(crate) fn new(
        ui_state: Arc<StarlineUiState>,
        target_scope: Option<String>,
        scope_label: String,
    ) -> Self {
        let original = (*ui_state.config()).clone();
        let draft = original.clone();
        let rows = build_settings_rows(&draft);
        Self {
            ui_state,
            original,
            draft,
            target_scope,
            scope_label,
            selected: 0,
            scroll: 0,
            rows,
            hovered_action: None,
        }
    }

    fn save_outcome(&self) -> StarlineSettingsOutcome {
        let patch = StarlineConfigPatch::from_config_diff(&self.original, &self.draft);
        StarlineSettingsOutcome {
            target_scope: self.target_scope.clone(),
            patch,
        }
    }

    fn sync_preview(&mut self) {
        self.rows = build_settings_rows(&self.draft);
        if self.selected >= self.rows.len() {
            self.selected = self.rows.len().saturating_sub(1);
        }
        self.ui_state.set_config(self.draft.clone());
    }

    fn toggle_selected(&mut self) {
        let Some(row) = self.rows.get(self.selected).copied() else {
            return;
        };
        match row {
            SettingsRow::Enabled => self.draft.enabled = !self.draft.enabled,
            SettingsRow::IconMode => self.draft.icon_mode = self.draft.icon_mode.toggle(),
            SettingsRow::ProbeGit => self.draft.probes.git = !self.draft.probes.git,
            SettingsRow::ProbeRuntime => self.draft.probes.runtime = !self.draft.probes.runtime,
            SettingsRow::EditorHint => {
                self.draft.show_editor_hint = !self.draft.show_editor_hint;
            }
            SettingsRow::Segment(seg) => {
                if let Some(pos) = self.draft.segments.iter().position(|&s| s == seg) {
                    if self.draft.segments.len() > 1 {
                        self.draft.segments.remove(pos);
                    }
                } else {
                    self.draft.segments.push(seg);
                }
            }
        }
        self.sync_preview();
    }

    fn move_selected_segment(&mut self, delta: isize) {
        let Some(SettingsRow::Segment(seg)) = self.rows.get(self.selected).copied() else {
            return;
        };
        let Some(pos) = self.draft.segments.iter().position(|&s| s == seg) else {
            return;
        };
        let target = pos as isize + delta;
        if target < 0 || target as usize >= self.draft.segments.len() {
            return;
        }
        self.draft.segments.swap(pos, target as usize);
        self.sync_preview();
        if let Some(next_row) = self
            .rows
            .iter()
            .position(|&r| r == SettingsRow::Segment(seg))
        {
            self.selected = next_row;
        }
    }
}

fn build_settings_rows(config: &StarlineConfig) -> Vec<SettingsRow> {
    let mut rows = vec![
        SettingsRow::Enabled,
        SettingsRow::IconMode,
        SettingsRow::ProbeGit,
        SettingsRow::ProbeRuntime,
        SettingsRow::EditorHint,
    ];
    for &seg in &config.segments {
        rows.push(SettingsRow::Segment(seg));
    }
    for &seg in StarlineSegment::ALL {
        if !config.segments.contains(&seg) {
            rows.push(SettingsRow::Segment(seg));
        }
    }
    rows
}

impl TuiOverlay for StarlineSettingsOverlay {
    type Output = StarlineSettingsOutcome;

    fn title(&self) -> &str {
        "Starline Settings"
    }

    fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
        let wanted = (self.rows.len() as u16).saturating_add(5).min(18);
        wanted.min(max_height).max(6.min(max_height))
    }

    fn render(&self, area: Rect, buf: &mut Buffer, host: &dyn TuiHost) {
        if area.width < 8 || area.height < 4 {
            return;
        }
        let theme = host.theme();
        let border_style = theme.fg(ThemeToken::BorderAccent);
        let accent = theme.fg(ThemeToken::Accent).add_modifier(Modifier::BOLD);
        let text = theme.fg(ThemeToken::Text);
        let muted = theme.fg(ThemeToken::Muted);
        let dim = theme.fg(ThemeToken::Dim);
        let success = theme.fg(ThemeToken::Success);
        let error = theme.fg(ThemeToken::Error);
        let selected_bg = theme
            .bg(ThemeBgToken::SelectedBg)
            .unwrap_or(Color::DarkGray);

        // Top border
        let rule = "─".repeat(usize::from(area.width));
        buf.set_string(area.x, area.y, &rule, border_style);

        // Title line with clickable [Save] [Cancel] actions on the right.
        let header_buttons = settings_header_buttons(area.width);
        let title_budget = header_buttons
            .map(|((save_start, _), _)| save_start.saturating_sub(1))
            .unwrap_or(area.width);
        let title_line = Line::from(vec![
            Span::styled(" Starline Settings", accent),
            Span::styled(format!("  [{}]", self.scope_label), muted),
        ]);
        paint_line(buf, area.x, area.y + 1, title_budget, &title_line);
        if let Some(((save_start, _), (cancel_start, _))) = header_buttons {
            let save_style = if self.hovered_action == Some(SettingsHeaderAction::Save) {
                success.bg(selected_bg).add_modifier(Modifier::BOLD)
            } else {
                success
            };
            let cancel_style = if self.hovered_action == Some(SettingsHeaderAction::Cancel) {
                error.bg(selected_bg).add_modifier(Modifier::BOLD)
            } else {
                muted
            };
            buf.set_string(area.x + save_start, area.y + 1, "[Save]", save_style);
            buf.set_string(area.x + cancel_start, area.y + 1, "[Cancel]", cancel_style);
        }

        // Hint line
        let hint_line = Line::from(Span::styled(
            " ↑/↓ select · click/Space toggle · [/] reorder pill · Enter save · Esc cancel",
            dim,
        ));
        paint_line(buf, area.x, area.y + 2, area.width, &hint_line);

        let list_y = area.y + 3;
        let list_height = usize::from(area.height.saturating_sub(4));
        if list_height > 0 {
            let start = self.scroll.min(self.rows.len().saturating_sub(1));
            for (offset, idx) in (start..self.rows.len()).take(list_height).enumerate() {
                let row_y = list_y + offset as u16;
                let is_sel = idx == self.selected;
                let row_bg = if is_sel { selected_bg } else { Color::Reset };
                if is_sel {
                    let fill = Style::default().bg(selected_bg);
                    for x in area.x..area.right() {
                        buf[(x, row_y)].set_symbol(" ").set_style(fill);
                    }
                }
                let prefix = if is_sel { " ▸ " } else { "   " };
                let row = self.rows[idx];
                let (label, value, active) = match row {
                    SettingsRow::Enabled => (
                        "Enabled".to_string(),
                        if self.draft.enabled { "on" } else { "off" }.to_string(),
                        self.draft.enabled,
                    ),
                    SettingsRow::IconMode => (
                        "Icon mode".to_string(),
                        self.draft.icon_mode.as_str().to_string(),
                        true,
                    ),
                    SettingsRow::ProbeGit => (
                        "Git background probe".to_string(),
                        if self.draft.probes.git { "on" } else { "off" }.to_string(),
                        self.draft.probes.git,
                    ),
                    SettingsRow::ProbeRuntime => (
                        "Runtime background probe".to_string(),
                        if self.draft.probes.runtime {
                            "on"
                        } else {
                            "off"
                        }
                        .to_string(),
                        self.draft.probes.runtime,
                    ),
                    SettingsRow::EditorHint => (
                        "Composer top-border hint".to_string(),
                        if self.draft.show_editor_hint {
                            "on"
                        } else {
                            "off"
                        }
                        .to_string(),
                        self.draft.show_editor_hint,
                    ),
                    SettingsRow::Segment(seg) => {
                        let enabled = self.draft.segments.contains(&seg);
                        let order_tag = self
                            .draft
                            .segments
                            .iter()
                            .position(|&s| s == seg)
                            .map(|p| format!("#{} ", p + 1))
                            .unwrap_or_else(|| "   ".to_string());
                        (
                            format!("Pill {order_tag}{}", seg.label()),
                            if enabled { "shown" } else { "hidden" }.to_string(),
                            enabled,
                        )
                    }
                };
                let label_style = if is_sel {
                    accent
                } else if active {
                    text
                } else {
                    muted
                };
                let val_style = if active { success } else { dim };
                let line = Line::from(vec![
                    Span::styled(prefix, if is_sel { accent } else { dim }),
                    Span::styled(format!("{label:<28}"), label_style),
                    Span::styled(value, val_style),
                ]);
                paint_line_with_bg(
                    buf,
                    area.x,
                    row_y,
                    area.width,
                    &line,
                    (row_bg != Color::Reset).then_some(row_bg),
                );
            }
        }

        // Bottom border
        if area.height >= 4 {
            buf.set_string(area.x, area.bottom() - 1, &rule, border_style);
        }
    }

    fn handle_key(&mut self, key: TuiKeyEvent, area: Rect) -> TuiOverlayUpdate<Self::Output> {
        let visible_rows = if area.height >= 5 {
            usize::from(area.height.saturating_sub(4))
        } else {
            12
        };
        match key.code {
            TuiKeyCode::Esc => {
                self.ui_state.set_config(self.original.clone());
                TuiOverlayUpdate::Cancel
            }
            TuiKeyCode::Char('s') if key.modifiers.ctrl => {
                TuiOverlayUpdate::Complete(self.save_outcome())
            }
            TuiKeyCode::Enter => TuiOverlayUpdate::Complete(self.save_outcome()),
            TuiKeyCode::Up | TuiKeyCode::Char('k') => {
                self.hovered_action = None;
                if self.selected > 0 {
                    self.selected -= 1;
                    if self.selected < self.scroll {
                        self.scroll = self.selected;
                    }
                }
                TuiOverlayUpdate::Handled
            }
            TuiKeyCode::Down | TuiKeyCode::Char('j') => {
                self.hovered_action = None;
                if self.selected + 1 < self.rows.len() {
                    self.selected += 1;
                    let visible = visible_rows.max(1);
                    if self.selected >= self.scroll + visible {
                        self.scroll = self.selected + 1 - visible;
                    }
                }
                TuiOverlayUpdate::Handled
            }
            TuiKeyCode::Char(' ') | TuiKeyCode::Left | TuiKeyCode::Right => {
                self.toggle_selected();
                TuiOverlayUpdate::Handled
            }
            TuiKeyCode::Char('[') | TuiKeyCode::Char('<') => {
                self.move_selected_segment(-1);
                TuiOverlayUpdate::Handled
            }
            TuiKeyCode::Char(']') | TuiKeyCode::Char('>') => {
                self.move_selected_segment(1);
                TuiOverlayUpdate::Handled
            }
            _ => TuiOverlayUpdate::Ignored,
        }
    }

    fn handle_mouse(&mut self, mouse: TuiMouseEvent, area: Rect) -> TuiOverlayUpdate<Self::Output> {
        let (Ok(local_x), Ok(local_y)) = (u16::try_from(mouse.x), u16::try_from(mouse.y)) else {
            return TuiOverlayUpdate::Ignored;
        };
        let list_height = usize::from(area.height.saturating_sub(4));
        let max_scroll = self.rows.len().saturating_sub(list_height.max(1));

        match mouse.kind {
            TuiMouseEventKind::Wheel => {
                let Some(delta) = mouse.wheel_delta else {
                    return TuiOverlayUpdate::Ignored;
                };
                if delta < 0 {
                    self.scroll = self.scroll.saturating_sub(1);
                } else if delta > 0 {
                    self.scroll = (self.scroll + 1).min(max_scroll);
                }
                if list_height > 0 {
                    if self.selected < self.scroll {
                        self.selected = self.scroll;
                    } else if self.selected >= self.scroll + list_height {
                        self.selected =
                            (self.scroll + list_height - 1).min(self.rows.len().saturating_sub(1));
                    }
                }
                TuiOverlayUpdate::Handled
            }
            TuiMouseEventKind::Move => {
                let prev_hover = self.hovered_action;
                let prev_selected = self.selected;

                let mut next_hover = None;
                if local_y == 1
                    && let Some(((save_start, save_end), (cancel_start, cancel_end))) =
                        settings_header_buttons(area.width)
                {
                    if local_x >= save_start && local_x < save_end {
                        next_hover = Some(SettingsHeaderAction::Save);
                    } else if local_x >= cancel_start && local_x < cancel_end {
                        next_hover = Some(SettingsHeaderAction::Cancel);
                    }
                }
                self.hovered_action = next_hover;
                if next_hover.is_none()
                    && list_height > 0
                    && local_y >= 3
                    && local_y < area.height.saturating_sub(1)
                {
                    let idx = self.scroll + usize::from(local_y - 3);
                    if idx < self.rows.len() {
                        self.selected = idx;
                    }
                }

                if self.hovered_action != prev_hover || self.selected != prev_selected {
                    TuiOverlayUpdate::Handled
                } else {
                    TuiOverlayUpdate::Ignored
                }
            }
            TuiMouseEventKind::Press if mouse.button == TuiMouseButton::Left => {
                if local_y == 1
                    && let Some(((save_start, save_end), (cancel_start, cancel_end))) =
                        settings_header_buttons(area.width)
                {
                    if local_x >= save_start && local_x < save_end {
                        return TuiOverlayUpdate::Complete(self.save_outcome());
                    }
                    if local_x >= cancel_start && local_x < cancel_end {
                        self.ui_state.set_config(self.original.clone());
                        return TuiOverlayUpdate::Cancel;
                    }
                }
                if list_height > 0 && local_y >= 3 && local_y < area.height.saturating_sub(1) {
                    let idx = self.scroll + usize::from(local_y - 3);
                    if idx < self.rows.len() {
                        self.selected = idx;
                        self.toggle_selected();
                        return TuiOverlayUpdate::Handled;
                    }
                }
                TuiOverlayUpdate::Handled
            }
            _ => TuiOverlayUpdate::Ignored,
        }
    }

    fn hover_cursor(&self, mouse: TuiMouseEvent, area: Rect) -> TuiCursor {
        let (Ok(local_x), Ok(local_y)) = (u16::try_from(mouse.x), u16::try_from(mouse.y)) else {
            return TuiCursor::Default;
        };
        if local_y == 1
            && let Some(((save_start, save_end), (cancel_start, cancel_end))) =
                settings_header_buttons(area.width)
            && ((local_x >= save_start && local_x < save_end)
                || (local_x >= cancel_start && local_x < cancel_end))
        {
            return TuiCursor::Pointer;
        }
        let list_height = usize::from(area.height.saturating_sub(4));
        if list_height > 0 && local_y >= 3 && local_y < area.height.saturating_sub(1) {
            let idx = self.scroll + usize::from(local_y - 3);
            if idx < self.rows.len() {
                return TuiCursor::Pointer;
            }
        }
        TuiCursor::Default
    }

    fn on_cancel(&mut self) {
        self.ui_state.set_config(self.original.clone());
    }
}

fn settings_header_buttons(width: u16) -> Option<((u16, u16), (u16, u16))> {
    if width < 38 {
        return None;
    }
    let cancel_end = width.saturating_sub(1);
    let cancel_start = cancel_end.saturating_sub(8); // "[Cancel]"
    let save_end = cancel_start.saturating_sub(1);
    let save_start = save_end.saturating_sub(6); // "[Save]"
    Some(((save_start, save_end), (cancel_start, cancel_end)))
}
