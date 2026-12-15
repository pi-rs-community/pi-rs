use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::{List, ListItem, ListState};

/// Selection and viewport state for a one-line-per-item selector.
///
/// Tracks wrap-around cursor navigation and optional semantic rows without allocating
/// placeholder `Line`s when callers only track index bounds via [`Self::reconcile_len`].
pub(in crate::tui) struct SelectionList {
    len: usize,
    selected: usize,
    rows: Vec<Line<'static>>,
    highlight_marker: &'static str,
    highlight_style: Style,
}

impl Default for SelectionList {
    fn default() -> Self {
        Self {
            len: 0,
            selected: 0,
            rows: Vec::new(),
            highlight_marker: "",
            highlight_style: Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        }
    }
}

impl SelectionList {
    pub(in crate::tui) fn set_highlight_marker(&mut self, marker: &'static str) {
        self.highlight_marker = marker;
    }

    pub(in crate::tui) fn set_highlight_style(&mut self, style: Style) {
        self.highlight_style = style;
    }

    pub(in crate::tui) fn set_rows(&mut self, rows: Vec<Line<'static>>) {
        self.len = rows.len();
        self.rows = rows;
        self.clamp_selected();
    }

    pub(in crate::tui) fn reconcile_len(&mut self, len: usize) {
        self.len = len;
        if !self.rows.is_empty() && self.rows.len() != len {
            self.rows.clear();
        }
        self.clamp_selected();
    }

    fn clamp_selected(&mut self) {
        if self.len == 0 {
            self.selected = 0;
        } else if self.selected >= self.len {
            self.selected = self.len - 1;
        }
    }

    pub(in crate::tui) fn selected(&self) -> Option<usize> {
        if self.len == 0 {
            return None;
        }
        Some(self.selected.min(self.len - 1))
    }

    pub(in crate::tui) fn reset(&mut self) {
        self.select(0);
    }

    pub(in crate::tui) fn select(&mut self, index: usize) {
        if self.len == 0 {
            self.selected = 0;
        } else {
            self.selected = index.min(self.len - 1);
        }
    }

    pub(in crate::tui) fn previous(&mut self) {
        if self.len == 0 {
            self.selected = 0;
            return;
        }
        self.selected = self
            .selected
            .checked_sub(1)
            .unwrap_or_else(|| self.len.saturating_sub(1));
    }

    pub(in crate::tui) fn next(&mut self) {
        if self.len == 0 {
            self.selected = 0;
            return;
        }
        self.selected = (self.selected + 1) % self.len;
    }

    pub(in crate::tui) fn view(&mut self, frame: &mut Frame<'_>, area: Rect) {
        const SCROLL_PADDING: usize = 2;

        if area.is_empty() || self.rows.is_empty() {
            return;
        }
        let selected = self.selected().unwrap_or_default();
        let viewport_len = usize::from(area.height);
        let start = selected
            .saturating_sub(SCROLL_PADDING)
            .min(self.rows.len().saturating_sub(viewport_len));
        let items = self
            .rows
            .iter()
            .skip(start)
            .take(viewport_len)
            .cloned()
            .map(ListItem::new)
            .collect::<Vec<_>>();
        let mut list = List::new(items).highlight_style(self.highlight_style);
        if !self.highlight_marker.is_empty() {
            list = list.highlight_symbol(self.highlight_marker);
        }
        let mut state = ListState::default();
        state.select(Some(selected.saturating_sub(start)));
        frame.render_stateful_widget(list, area, &mut state);
    }
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::layout::Rect;
    use ratatui::text::Line;

    use super::SelectionList;

    #[test]
    fn selection_wraps_and_is_clamped_when_rows_change() {
        let mut list = SelectionList::default();
        list.reconcile_len(3);

        list.previous();
        assert_eq!(list.selected(), Some(2));
        list.next();
        assert_eq!(list.selected(), Some(0));

        list.select(2);
        list.reconcile_len(1);
        assert_eq!(list.selected(), Some(0));

        list.reconcile_len(0);
        assert_eq!(list.selected(), None);
    }

    #[test]
    fn view_renders_scrolled_window_with_highlight_marker() {
        let mut list = SelectionList::default();
        list.set_highlight_marker("> ");
        list.set_rows((0..6).map(|idx| Line::from(format!("row {idx}"))).collect());
        list.select(4);

        let mut terminal = Terminal::new(TestBackend::new(16, 3)).unwrap();
        terminal
            .draw(|frame| list.view(frame, Rect::new(0, 0, 16, 3)))
            .unwrap();
        let buf = terminal.backend().buffer();
        let rendered = (0..3)
            .map(|y| {
                (0..16)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
                    .trim_end()
                    .to_string()
            })
            .collect::<Vec<_>>();
        assert_eq!(rendered, vec!["  row 2", "  row 3", "> row 4"]);
    }
}
