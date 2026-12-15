//! Ratatui rendering for all bottom-pane modal selectors and overlays.

use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthStr;

use super::filter::{
    filtered_forks, filtered_hotkeys, filtered_login_providers, filtered_logout_providers,
    filtered_models, filtered_scoped_models, filtered_sessions, filtered_setting_rows,
    filtered_themes, flattened_tree_rows,
};
use super::{BottomPaneView, supports_search};
use crate::tui::components::selector_chrome::{
    arrow_select_row, centered_window, chevron_highlight_row, dynamic_border_line, key_hints_line,
    scroll_counter_line, search_input_line,
};
use crate::tui::session_catalog::{compact_path, format_session_age, unix_time_ms};
use crate::tui::state::App;
use crate::tui::terminal::UiPalette;
use crate::tui::theme::{self, FgToken, Theme};
use crate::tui::transcript::truncate_end;

// ============================================================================
// Rendering (`DynamicBorder` + Search + Arrow / Chevron-SelectedBg Rows)
// ============================================================================

pub(in crate::tui) fn draw_bottom_pane_view(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    view: BottomPaneView,
    palette: UiPalette,
) {
    if area.is_empty() {
        return;
    }
    let active_theme = app.active_theme(palette.terminal_appearance);
    let width = usize::from(area.width.max(1));
    if view == BottomPaneView::LoginDialog {
        if let Some(dialog) = &app.modal.login_dialog {
            let (lines, link_rect) =
                dialog.render(area, app.viewport.animation_frame, &active_theme);
            if let Some((url, rect)) = link_rect
                && crate::tui::terminal::supports_osc8_hyperlinks()
            {
                app.host.extension_surface.record_link(&url, rect);
            }
            frame.render_widget(Paragraph::new(lines), area);
        }
        return;
    }
    if view == BottomPaneView::PluginOverlay {
        if let Some(overlay) = &app.host.plugin_overlay {
            app.host.last_plugin_bottom_pane_area.set(area);
            let appearance = palette.terminal_appearance;
            let md_app = app.effective_markdown_appearance(appearance);
            let host = crate::tui::ratatui_host::CliTuiHost::new(
                app,
                &active_theme,
                appearance,
                md_app,
                None,
            );
            overlay.render(area, frame.buffer_mut(), &host);
            app.host.extension_surface.occlude_graphics(area);
        }
        return;
    }
    let lines = match view {
        BottomPaneView::Trust => render_trust_selector(app, area, &active_theme),
        BottomPaneView::Tree => render_tree_selector(app, area, &active_theme),
        BottomPaneView::Resume => render_resume_selector(app, area, &active_theme),
        BottomPaneView::Model => render_model_selector(app, area, &active_theme),
        BottomPaneView::Settings => render_settings_selector(app, area, &active_theme),
        BottomPaneView::ScopedModels => render_scoped_models_selector(app, area, &active_theme),
        _ => render_standard_selector(app, view, area, width, &active_theme),
    };
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_trust_selector(app: &App, area: Rect, theme: &Theme) -> Vec<Line<'static>> {
    let width = usize::from(area.width.max(1));
    let border = dynamic_border_line(area.width, FgToken::Border, theme);
    let mut lines = vec![border.clone()];
    if let Some(prompt) = &app.modal.trust_prompt {
        let accent = theme.fg(FgToken::Accent);
        let muted = theme.fg(FgToken::Muted);
        let text = theme.fg(FgToken::Text);
        lines.push(Line::from(Span::styled(
            " Project trust",
            accent.add_modifier(Modifier::BOLD),
        )));
        lines.push(Line::from(Span::styled(
            format!(" {}", compact_path(&prompt.cwd.to_string_lossy())),
            muted,
        )));
        lines.push(Line::default());
        lines.push(Line::from(Span::styled(
            format!(
                " Current session: {}",
                if app.host.ui_settings.project_trusted {
                    "trusted"
                } else {
                    "untrusted"
                }
            ),
            muted,
        )));
        lines.push(Line::default());
        for (idx, option) in prompt.options.iter().enumerate() {
            let selected = idx == prompt.selected.min(prompt.options.len().saturating_sub(1));
            let prefix = if selected { " → " } else { "   " };
            lines.push(Line::from(vec![
                Span::styled(prefix, if selected { accent } else { text }),
                Span::styled(
                    truncate_end(&option.label, width.saturating_sub(4)),
                    if selected { accent } else { text },
                ),
            ]));
        }
        lines.push(Line::default());
        lines.push(key_hints_line(
            &[("↑↓/jk", "navigate"), ("enter", "save"), ("esc", "cancel")],
            theme,
        ));
    }
    lines.push(border);
    lines
}

fn render_model_selector(app: &App, area: Rect, theme: &Theme) -> Vec<Line<'static>> {
    let width = usize::from(area.width.max(1));
    let border = dynamic_border_line(area.width, FgToken::Border, theme);
    let items = filtered_models(app);
    let mut selection = app.modal.selection().borrow_mut();
    selection.reconcile_len(items.len());
    let selected = selection.selected().unwrap_or_default();
    drop(selection);

    let mut lines = vec![border.clone()];
    let scope_line = if app.host.ui_settings.enabled_models.is_some() {
        let (all_st, scoped_st) = if app.modal.selector().model_scope_all {
            (theme.fg(FgToken::Accent), theme.fg(FgToken::Muted))
        } else {
            (theme.fg(FgToken::Muted), theme.fg(FgToken::Accent))
        };
        Line::from(vec![
            Span::styled(" Scope: ", theme.fg(FgToken::Muted)),
            Span::styled("all", all_st),
            Span::styled(" | ", theme.fg(FgToken::Muted)),
            Span::styled("scoped", scoped_st),
            Span::styled("  (tab to toggle)", theme.fg(FgToken::Dim)),
        ])
    } else {
        Line::from(Span::styled(
            " Select model (type to filter)",
            theme.fg(FgToken::Muted),
        ))
    };
    lines.push(scope_line);
    lines.push(search_input_line(
        &app.modal.selector().query,
        "Search models...",
        width,
        theme,
    ));

    let list_budget = usize::from(area.height.saturating_sub(7)).clamp(1, 10);
    if items.is_empty() {
        lines.push(Line::from(Span::styled(
            "  No matching models",
            theme.fg(FgToken::Muted),
        )));
    } else {
        let (start, end) = centered_window(selected, items.len(), list_budget);
        let primary_w = width.saturating_sub(24).clamp(18, 42);
        for (idx, (_, model)) in items.iter().enumerate().take(end).skip(start) {
            let is_current = model.provider.as_str() == app.session.provider
                && model.id.as_str() == app.session.model;
            let key = format!("{}/{}", model.provider, model.id);
            let right = if model.reasoning {
                format!("{} · reasoning", model.name)
            } else {
                model.name.clone()
            };
            lines.push(arrow_select_row(
                idx == selected,
                is_current.then_some("✓ "),
                &key,
                &right,
                primary_w,
                width,
                theme,
            ));
        }
        if items.len() > list_budget {
            lines.push(scroll_counter_line(selected, items.len(), theme));
        }
        if let Some((_, model)) = items.get(selected) {
            lines.push(Line::from(vec![
                Span::styled(" Model Name: ", theme.fg(FgToken::Muted)),
                Span::styled(
                    truncate_end(&model.name, width.saturating_sub(14)),
                    theme.fg(FgToken::Text),
                ),
            ]));
        }
    }
    let save_key = app
        .host
        .keybindings
        .first_key_text(crate::tui::keybindings::AppAction::ModelsSave);
    let mut hints: Vec<(&str, &str)> = vec![("enter", "select")];
    if let Some(key) = save_key.as_deref() {
        hints.push((key, "set default"));
    }
    hints.push(("tab", "scope"));
    hints.push(("esc", "cancel"));
    lines.push(key_hints_line(&hints, theme));
    lines.push(border);
    lines
}

fn render_resume_selector(app: &App, area: Rect, theme: &Theme) -> Vec<Line<'static>> {
    let width = usize::from(area.width.max(1));
    let border = dynamic_border_line(area.width, FgToken::Accent, theme);
    let rows = filtered_sessions(app);
    let mut selection = app.modal.selection().borrow_mut();
    selection.reconcile_len(rows.len());
    let selected = selection.selected().unwrap_or_default();
    drop(selection);

    let mut lines = vec![border.clone()];
    let scope_label = match app.session.active_workspace_preset.as_deref() {
        Some(preset) => format!("Workspace: {preset}"),
        None => "Current Folder".to_string(),
    };
    let title = if app.modal.selector().resume_all_folders {
        "Resume Session (All)".to_string()
    } else {
        format!("Resume Session ({scope_label})")
    };
    let scope_spans = if app.modal.selector().resume_all_folders {
        vec![
            Span::styled(format!("○ {scope_label} | "), theme.fg(FgToken::Muted)),
            Span::styled("◉ All", theme.fg(FgToken::Accent)),
        ]
    } else {
        vec![
            Span::styled(format!("◉ {scope_label}"), theme.fg(FgToken::Accent)),
            Span::styled(" | ○ All", theme.fg(FgToken::Muted)),
        ]
    };
    let mut header = vec![Span::styled(
        format!(" {title}  "),
        theme.fg(FgToken::Text).add_modifier(Modifier::BOLD),
    )];
    header.extend(scope_spans);
    header.push(Span::styled("  Name: ", theme.fg(FgToken::Muted)));
    header.push(Span::styled(
        if app.modal.selector().resume_named_only {
            "Named"
        } else {
            "All"
        },
        theme.fg(FgToken::Accent),
    ));
    header.push(Span::styled("  Sort: ", theme.fg(FgToken::Muted)));
    header.push(Span::styled(
        app.modal.selector().resume_sort.label(),
        theme.fg(FgToken::Accent),
    ));
    lines.push(Line::from(header));

    if let Some((_, draft)) = &app.modal.selector().resume_renaming {
        lines.push(search_input_line(
            draft,
            "New session name...",
            width,
            theme,
        ));
    } else if app.modal.selector().resume_confirm_delete.is_some() {
        lines.push(Line::from(Span::styled(
            " Delete session? enter confirm · esc cancel",
            theme.fg(FgToken::Error),
        )));
    } else {
        lines.push(search_input_line(
            &app.modal.selector().query,
            "Search sessions (re:regex or \"phrase\")...",
            width,
            theme,
        ));
    }

    let now_ms = unix_time_ms();
    let list_budget = usize::from(area.height.saturating_sub(7)).clamp(1, 10);
    if rows.is_empty() {
        let empty = if app.host.session_scan_loading {
            "  Loading sessions…"
        } else {
            "  No matching sessions"
        };
        lines.push(Line::from(Span::styled(empty, theme.fg(FgToken::Muted))));
    } else {
        let (start, end) = centered_window(selected, rows.len(), list_budget);
        for (idx, row) in rows.iter().enumerate().take(end).skip(start) {
            let is_selected = idx == selected;
            let choice = row.choice;
            let name_display = choice.name.as_deref().unwrap_or(&choice.first_message);
            let current_suffix = if choice.current { " (current)" } else { "" };
            let age = format_session_age(choice.modified_at_ms, now_ms);
            let meta = if app.modal.selector().resume_all_folders
                || app.modal.selector().resume_show_path
            {
                let location = compact_path(&choice.cwd.to_string_lossy());
                match choice.workspace_preset.as_deref() {
                    Some(preset) => format!(
                        "[{preset}] {location} · {}m · {}",
                        choice.message_count, age
                    ),
                    None => format!("{location} · {}m · {}", choice.message_count, age),
                }
            } else {
                format!("{} msgs · {}", choice.message_count, age)
            };
            let meta_w = UnicodeWidthStr::width(meta.as_str());
            let prefix_w = UnicodeWidthStr::width(row.prefix.as_str());
            let label_budget = width.saturating_sub(4 + prefix_w + meta_w).max(8);
            let title_text = truncate_end(&format!("{name_display}{current_suffix}"), label_budget);
            let pad = width.saturating_sub(
                2 + prefix_w + UnicodeWidthStr::width(title_text.as_str()) + meta_w,
            );
            let mut body = Vec::new();
            if !row.prefix.is_empty() {
                body.push(Span::styled(row.prefix.clone(), theme.fg(FgToken::Muted)));
            }
            body.push(Span::styled(title_text, theme.fg(FgToken::Text)));
            if pad > 0 {
                body.push(Span::raw(" ".repeat(pad)));
            }
            body.push(Span::styled(meta, theme.fg(FgToken::Dim)));
            lines.push(chevron_highlight_row(is_selected, body, width, theme));
        }
        if rows.len() > list_budget {
            lines.push(scroll_counter_line(selected, rows.len(), theme));
        }
    }
    let sort_key = app
        .host
        .keybindings
        .first_key_text(crate::tui::keybindings::AppAction::SessionToggleSort);
    let named_key = app
        .host
        .keybindings
        .first_key_text(crate::tui::keybindings::AppAction::SessionToggleNamedFilter);
    let rename_key = app
        .host
        .keybindings
        .first_key_text(crate::tui::keybindings::AppAction::SessionRename);
    let delete_key = app
        .host
        .keybindings
        .first_key_text(crate::tui::keybindings::AppAction::SessionDelete);
    let mut hints: Vec<(&str, &str)> = vec![("enter", "resume"), ("tab", "scope")];
    if let Some(key) = sort_key.as_deref() {
        hints.push((key, "sort"));
    }
    if let Some(key) = named_key.as_deref() {
        hints.push((key, "named"));
    }
    if let Some(key) = rename_key.as_deref() {
        hints.push((key, "rename"));
    }
    if let Some(key) = delete_key.as_deref() {
        hints.push((key, "delete"));
    }
    hints.push(("esc", "cancel"));
    lines.push(key_hints_line(&hints, theme));
    lines.push(border);
    lines
}

fn render_tree_selector(app: &App, area: Rect, theme: &Theme) -> Vec<Line<'static>> {
    let width = usize::from(area.width.max(1));
    let border = dynamic_border_line(area.width, FgToken::Border, theme);
    let rows = flattened_tree_rows(app);
    let mut selection = app.modal.selection().borrow_mut();
    selection.reconcile_len(rows.len());
    let selected = selection.selected().unwrap_or_default();
    drop(selection);

    let mut lines = vec![border.clone()];
    let filter_label = app.modal.selector().tree_filter.as_str();
    lines.push(Line::from(vec![
        Span::styled(
            " Session Tree  ",
            theme.fg(FgToken::Text).add_modifier(Modifier::BOLD),
        ),
        Span::styled("Filter: ", theme.fg(FgToken::Muted)),
        Span::styled(filter_label, theme.fg(FgToken::Accent)),
        Span::styled(
            format!("  ({} entries)", rows.len()),
            theme.fg(FgToken::Dim),
        ),
    ]));
    if let Some((_, draft)) = &app.modal.selector().tree_editing_label {
        lines.push(search_input_line(
            draft,
            "Enter label (empty clears)...",
            width,
            theme,
        ));
    } else {
        lines.push(search_input_line(
            &app.modal.selector().query,
            "Type to search...",
            width,
            theme,
        ));
    }
    lines.push(border.clone());

    let list_budget = usize::from(area.height.saturating_sub(7)).clamp(1, 20);
    if rows.is_empty() {
        lines.push(Line::from(Span::styled(
            "  No matching entries",
            theme.fg(FgToken::Muted),
        )));
    } else {
        let (start, end) = centered_window(selected, rows.len(), list_budget);
        let h_scroll = app.modal.selector().tree_h_scroll;
        for (idx, row) in rows.iter().enumerate().take(end).skip(start) {
            let is_selected = idx == selected;
            let entry = row.choice;
            let active_dot = if entry.is_active_path { "• " } else { "  " };
            let fold_glyph = if row.has_children {
                if row.folded { "⊞ " } else { "⊟ " }
            } else {
                ""
            };
            let (role_label, role_style) = match entry.role.as_str() {
                "user" => ("user: ", theme.fg(FgToken::Accent)),
                "assistant" => ("assistant: ", theme.fg(FgToken::Success)),
                "tool" => ("tool: ", theme.fg(FgToken::Muted)),
                "compaction" => ("[compaction] ", theme.fg(FgToken::CustomMessageLabel)),
                "branch" => ("[branch] ", theme.fg(FgToken::CustomMessageLabel)),
                _ => ("", theme.fg(FgToken::Muted)),
            };
            let mut body_spans = Vec::new();
            let prefix_text = format!("{}{}{}", row.connector_prefix, active_dot, fold_glyph);
            let trimmed_prefix = skip_display_cols(&prefix_text, h_scroll);
            let consumed_prefix = UnicodeWidthStr::width(prefix_text.as_str())
                .saturating_sub(UnicodeWidthStr::width(trimmed_prefix.as_str()));
            let mut remaining_skip = h_scroll.saturating_sub(consumed_prefix);

            if !trimmed_prefix.is_empty() {
                body_spans.push(Span::styled(
                    trimmed_prefix,
                    if entry.is_active_path {
                        theme.fg(FgToken::Accent)
                    } else {
                        theme.fg(FgToken::Muted)
                    },
                ));
            }
            if let Some(tag) = &entry.label_tag {
                let tag_text = format!("[{tag}] ");
                let shown = skip_display_cols(&tag_text, remaining_skip);
                let consumed = UnicodeWidthStr::width(tag_text.as_str())
                    .saturating_sub(UnicodeWidthStr::width(shown.as_str()));
                remaining_skip = remaining_skip.saturating_sub(consumed);
                if !shown.is_empty() {
                    body_spans.push(Span::styled(shown, theme.fg(FgToken::Warning)));
                }
            }
            if !role_label.is_empty() {
                let shown = skip_display_cols(role_label, remaining_skip);
                let consumed = UnicodeWidthStr::width(role_label)
                    .saturating_sub(UnicodeWidthStr::width(shown.as_str()));
                remaining_skip = remaining_skip.saturating_sub(consumed);
                if !shown.is_empty() {
                    body_spans.push(Span::styled(shown, role_style));
                }
            }
            let flat_label = entry.label.replace('\n', " ");
            let shown_label = skip_display_cols(&flat_label, remaining_skip);
            let used_w: usize = body_spans
                .iter()
                .map(|s| UnicodeWidthStr::width(s.content.as_ref()))
                .sum();
            let avail = width.saturating_sub(2 + used_w);
            body_spans.push(Span::styled(
                truncate_end(&shown_label, avail),
                theme.fg(FgToken::Text),
            ));
            lines.push(chevron_highlight_row(is_selected, body_spans, width, theme));
        }
        if rows.len() > list_budget {
            lines.push(scroll_counter_line(selected, rows.len(), theme));
        }
    }
    lines.push(key_hints_line(
        &[
            ("enter", "jump"),
            ("tab", "filter"),
            ("space", "fold"),
            ("l", "label"),
            ("←→", "pan"),
            ("esc", "cancel"),
        ],
        theme,
    ));
    lines.push(border);
    lines
}

fn skip_display_cols(text: &str, skip_cols: usize) -> String {
    if skip_cols == 0 {
        return text.to_string();
    }
    let mut skipped = 0usize;
    let mut out = String::new();
    for ch in text.chars() {
        let w = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
        if skipped < skip_cols {
            skipped += w;
            continue;
        }
        out.push(ch);
    }
    out
}

fn render_settings_selector(app: &App, area: Rect, theme: &Theme) -> Vec<Line<'static>> {
    let width = usize::from(area.width.max(1));
    let border = dynamic_border_line(area.width, FgToken::Border, theme);
    let rows = filtered_setting_rows(app);
    let mut selection = app.modal.selection().borrow_mut();
    selection.reconcile_len(rows.len());
    let selected = selection.selected().unwrap_or_default();
    drop(selection);

    let mut lines = vec![border.clone()];
    lines.push(search_input_line(
        &app.modal.selector().query,
        "Search settings...",
        width,
        theme,
    ));
    let list_budget = usize::from(area.height.saturating_sub(7)).clamp(1, 10);
    if rows.is_empty() {
        lines.push(Line::from(Span::styled(
            "  No matching settings",
            theme.fg(FgToken::Muted),
        )));
    } else {
        let (start, end) = centered_window(selected, rows.len(), list_budget);
        let label_col = rows
            .iter()
            .map(|r| UnicodeWidthStr::width(r.label()))
            .max()
            .unwrap_or(20)
            .min(36)
            .min(width.saturating_sub(14).max(10));
        for (idx, row) in rows.iter().enumerate().take(end).skip(start) {
            let val = app
                .host
                .ui_settings
                .value_label(*row, &app.session.thinking);
            lines.push(arrow_select_row(
                idx == selected,
                None,
                row.label(),
                &val,
                label_col,
                width,
                theme,
            ));
        }
        if rows.len() > list_budget {
            lines.push(scroll_counter_line(selected, rows.len(), theme));
        }
        if let Some(row) = rows.get(selected) {
            lines.push(Line::from(Span::styled(
                format!(
                    " {}",
                    truncate_end(row.description(), width.saturating_sub(2))
                ),
                theme.fg(FgToken::Dim),
            )));
        }
    }
    lines.push(key_hints_line(
        &[
            ("↑↓", "select"),
            ("enter/space", "toggle"),
            ("esc", "close"),
        ],
        theme,
    ));
    lines.push(border);
    lines
}

fn render_scoped_models_selector(app: &App, area: Rect, theme: &Theme) -> Vec<Line<'static>> {
    let width = usize::from(area.width.max(1));
    let border = dynamic_border_line(area.width, FgToken::Border, theme);
    let rows = filtered_scoped_models(app);
    let mut selection = app.modal.selection().borrow_mut();
    selection.reconcile_len(rows.len());
    let selected = selection.selected().unwrap_or_default();
    drop(selection);

    let mut lines = vec![border.clone()];
    let enabled = app.modal.scoped_models_picker.enabled_count();
    let total = app.modal.scoped_models_picker.items.len();
    let unsaved = if app.modal.scoped_models_picker.dirty {
        " (unsaved)"
    } else {
        ""
    };
    lines.push(Line::from(vec![
        Span::styled(
            " Scoped Models  ",
            theme.fg(FgToken::Text).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!("{enabled}/{total} enabled{unsaved}"),
            theme.fg(FgToken::Accent),
        ),
    ]));
    lines.push(search_input_line(
        &app.modal.selector().query,
        "Filter models...",
        width,
        theme,
    ));
    let list_budget = usize::from(area.height.saturating_sub(7)).clamp(1, 10);
    if rows.is_empty() {
        lines.push(Line::from(Span::styled(
            "  No matching models",
            theme.fg(FgToken::Muted),
        )));
    } else {
        let (start, end) = centered_window(selected, rows.len(), list_budget);
        let primary_w = width.saturating_sub(20).clamp(18, 42);
        for (idx, (_, (key, name, checked))) in rows.iter().enumerate().take(end).skip(start) {
            let mark = if *checked { "[✓] " } else { "[ ] " };
            lines.push(arrow_select_row(
                idx == selected,
                Some(mark),
                key,
                name,
                primary_w,
                width,
                theme,
            ));
        }
        if rows.len() > list_budget {
            lines.push(scroll_counter_line(selected, rows.len(), theme));
        }
    }
    let provider_key = app
        .host
        .keybindings
        .first_key_text(crate::tui::keybindings::AppAction::ModelsToggleProvider);
    let reorder_key = app.host.keybindings.compact_up_down_hint(
        crate::tui::keybindings::AppAction::ModelsReorderUp,
        crate::tui::keybindings::AppAction::ModelsReorderDown,
    );
    let save_key = app
        .host
        .keybindings
        .first_key_text(crate::tui::keybindings::AppAction::ModelsSave);
    let mut hints: Vec<(&str, &str)> = vec![("space", "toggle")];
    if let Some(key) = provider_key.as_deref() {
        hints.push((key, "provider"));
    }
    if let Some(key) = reorder_key.as_deref() {
        hints.push((key, "reorder"));
    }
    if let Some(key) = save_key.as_deref() {
        hints.push((key, "save"));
    }
    hints.push(("esc", "cancel"));
    lines.push(key_hints_line(&hints, theme));
    lines.push(border);
    lines
}

fn render_standard_selector(
    app: &App,
    view: BottomPaneView,
    area: Rect,
    width: usize,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let border = dynamic_border_line(area.width, FgToken::Border, theme);
    let descriptor = view.descriptor(app);
    let mut selection = app.modal.selection().borrow_mut();
    selection.reconcile_len(descriptor.item_count);
    let selected = selection.selected().unwrap_or_default();
    drop(selection);

    let mut lines = vec![border.clone()];
    lines.push(Line::from(Span::styled(
        format!(" {}", descriptor.title),
        theme.fg(FgToken::Accent).add_modifier(Modifier::BOLD),
    )));
    if supports_search(view) {
        lines.push(search_input_line(
            &app.modal.selector().query,
            "Type to filter...",
            width,
            theme,
        ));
    }

    let list_budget = usize::from(area.height.saturating_sub(6)).clamp(1, 10);
    let primary_w = width.saturating_sub(24).clamp(16, 38);

    let mut rendered_rows: Vec<Line<'static>> = Vec::new();
    let total = descriptor.item_count;
    let (start, end) = centered_window(selected, total, list_budget);

    match view {
        BottomPaneView::Thinking => {
            let choices = app.thinking_choices();
            for (idx, choice) in choices.iter().enumerate().take(end).skip(start) {
                let current = choice.level.as_str() == app.session.thinking;
                rendered_rows.push(arrow_select_row(
                    idx == selected,
                    current.then_some("✓ "),
                    choice.level.as_str(),
                    choice.description,
                    primary_w,
                    width,
                    theme,
                ));
            }
        }
        BottomPaneView::Fork => {
            let forks = filtered_forks(app);
            for (idx, choice) in forks.iter().enumerate().take(end).skip(start) {
                rendered_rows.push(arrow_select_row(
                    idx == selected,
                    None,
                    &choice.label,
                    &choice.description,
                    primary_w,
                    width,
                    theme,
                ));
            }
        }
        BottomPaneView::Login => {
            let providers = filtered_login_providers(app);
            for (idx, provider) in providers.iter().enumerate().take(end).skip(start) {
                let badge = if provider.supports_oauth {
                    "[subscription/API key]"
                } else {
                    "[API key]"
                };
                let status = provider
                    .stored_kind
                    .map(|kind| format!("✓ {kind} configured"))
                    .unwrap_or_else(|| "• not configured".to_string());
                rendered_rows.push(arrow_select_row(
                    idx == selected,
                    provider.stored_kind.map(|_| "✓ "),
                    &format!("{} {badge}", provider.id),
                    &status,
                    primary_w,
                    width,
                    theme,
                ));
            }
        }
        BottomPaneView::Logout => {
            let providers = filtered_logout_providers(app);
            for (idx, provider) in providers.iter().enumerate().take(end).skip(start) {
                rendered_rows.push(arrow_select_row(
                    idx == selected,
                    None,
                    &provider.id,
                    &format!("stored {}", provider.stored_kind.unwrap_or("credential")),
                    primary_w,
                    width,
                    theme,
                ));
            }
        }
        BottomPaneView::Theme => {
            let themes = filtered_themes(app);
            for (idx, name) in themes.iter().enumerate().take(end).skip(start) {
                let is_current = name.eq_ignore_ascii_case(&app.host.ui_settings.theme_name);
                let desc = if name.as_str() == theme::SYSTEM_THEME_NAME {
                    "Follow terminal appearance"
                } else {
                    "Theme preset"
                };
                rendered_rows.push(arrow_select_row(
                    idx == selected,
                    is_current.then_some("✓ "),
                    name,
                    desc,
                    primary_w,
                    width,
                    theme,
                ));
            }
        }
        BottomPaneView::Hotkeys => {
            let rows = filtered_hotkeys(app);
            for (idx, (keys, desc)) in rows.iter().enumerate().take(end).skip(start) {
                rendered_rows.push(arrow_select_row(
                    idx == selected,
                    None,
                    keys,
                    desc,
                    22.min(width / 2),
                    width,
                    theme,
                ));
            }
        }
        _ => {}
    }

    if rendered_rows.is_empty() {
        lines.push(Line::from(Span::styled(
            descriptor.empty_message,
            theme.fg(FgToken::Muted),
        )));
    } else {
        lines.extend(rendered_rows);
        if total > list_budget {
            lines.push(scroll_counter_line(selected, total, theme));
        }
    }
    lines.push(key_hints_line(
        &[("↑↓", "select"), ("enter", "confirm"), ("esc", "cancel")],
        theme,
    ));
    lines.push(border);
    lines
}
