//! Cached startup banner, logo, key hints, and discovered resource inventory rendering.

use pi_settings::QuietStartupSetting;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};

use crate::tui::pi_logo::{pi_logo_spans, pi_wordmark_spans, supports_pi_logo};
use crate::tui::session_catalog::compact_path;
use crate::tui::state::App;
use crate::tui::terminal::UiPalette;
use crate::tui::theme;

#[allow(clippy::too_many_arguments)]
pub(in crate::tui) fn draw_startup_header(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    app: &App,
    _gutter: u16,
    palette: UiPalette,
    height: usize,
    scroll: usize,
    viewport_end: usize,
) {
    let visible_start = scroll.min(height);
    let visible_end = viewport_end.min(height);
    if visible_start >= visible_end {
        return;
    }

    let effective_appearance = app
        .host
        .theme_override
        .as_ref()
        .map_or(palette.terminal_appearance, |theme| theme.appearance);
    let active_theme = app.active_theme(effective_appearance);
    let lines = cached_startup_header_lines(app, usize::from(area.width), &active_theme);
    let end = visible_end.min(lines.len());
    if visible_start >= end {
        return;
    }
    let visible_slice = &lines[visible_start..end];
    let visible_height = u16::try_from(visible_slice.len())
        .unwrap_or(u16::MAX)
        .min(area.height);
    let buf = frame.buffer_mut();
    for (row_offset, line) in visible_slice
        .iter()
        .take(usize::from(visible_height))
        .enumerate()
    {
        let y = area.y.saturating_add(row_offset as u16);
        ratatui::widgets::Widget::render(line, Rect::new(area.x, y, area.width, 1), buf);
    }
}

pub(super) fn cached_startup_header_lines(
    app: &App,
    width: usize,
    theme: &theme::Theme,
) -> std::sync::Arc<Vec<Line<'static>>> {
    let key = crate::tui::state::StartupHeaderCacheKey {
        width: width.max(1),
        quiet_startup: app.host.ui_settings.quiet_startup,
        tools_expanded: app.transcript.tools_expanded,
        quantize_256: app.viewport.quantize_256,
        keybindings_fingerprint: app.host.keybindings.fingerprint(),
        styles: [
            theme.fg(theme::FgToken::Dim),
            theme.fg(theme::FgToken::Muted),
            theme.fg(theme::FgToken::MdHeading),
            theme.fg(theme::FgToken::Accent),
            theme.fg(theme::FgToken::MdLink),
            theme.fg(theme::FgToken::Warning),
            theme.fg(theme::FgToken::Success),
        ],
        registered_plugins: app.session.registered_plugins.clone(),
    };
    if let Some((cached_key, cached_lines)) = app.caches.startup_header.borrow().entry.as_ref()
        && *cached_key == key
    {
        return std::sync::Arc::clone(cached_lines);
    }
    let lines = std::sync::Arc::new(startup_header_lines(app, width, theme));
    app.caches.startup_header.borrow_mut().entry = Some((key, std::sync::Arc::clone(&lines)));
    lines
}

fn key_hint_spans(key: &str, desc: &str, theme: &theme::Theme) -> Vec<Span<'static>> {
    vec![
        Span::styled(key.to_string(), theme.fg(theme::FgToken::Dim)),
        Span::styled(format!(" {desc}"), theme.fg(theme::FgToken::Muted)),
    ]
}

pub(super) fn startup_header_lines(
    app: &App,
    width: usize,
    theme: &theme::Theme,
) -> Vec<Line<'static>> {
    let quiet = app.host.ui_settings.quiet_startup;
    let show_header = quiet == QuietStartupSetting::Off;
    let show_resources = quiet != QuietStartupSetting::All;
    let expanded = app.transcript.tools_expanded;
    let width = width.max(1);
    let mut lines: Vec<Line<'static>> = Vec::new();

    if show_header {
        lines.push(Line::default());
        let version = format!("v{}", env!("CARGO_PKG_VERSION"));
        let show_logo = supports_pi_logo();
        let expand_key = app.expand_key_hint();
        let dim = theme.fg(theme::FgToken::Dim);
        let muted = theme.fg(theme::FgToken::Muted);

        let mut header_lines: Vec<Line<'static>> = Vec::new();
        if expanded {
            let kb = &app.host.keybindings;
            let mut expanded_hints: Vec<(String, &'static str)> = Vec::new();
            let push_action = |hints: &mut Vec<(String, &'static str)>,
                               action: crate::tui::keybindings::AppAction,
                               desc: &'static str| {
                if let Some(key) = kb.all_keys_text(action) {
                    hints.push((key, desc));
                }
            };
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::Interrupt,
                "to interrupt",
            );
            if let Some(clear) = kb.first_key_text(crate::tui::keybindings::AppAction::Clear) {
                expanded_hints.push((clear.clone(), "to clear"));
                expanded_hints.push((format!("{clear} twice"), "to exit"));
            }
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::Exit,
                "to exit (empty)",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::Suspend,
                "to suspend",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::EditorDeleteToLineEnd,
                "to delete to end",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::ThinkingCycle,
                "to cycle thinking level",
            );
            match (
                kb.first_key_text(crate::tui::keybindings::AppAction::ModelCycleForward),
                kb.first_key_text(crate::tui::keybindings::AppAction::ModelCycleBackward),
            ) {
                (Some(fwd), Some(bwd)) => {
                    expanded_hints.push((format!("{fwd}/{bwd}"), "to cycle models"));
                }
                (Some(only), None) | (None, Some(only)) => {
                    expanded_hints.push((only, "to cycle models"));
                }
                (None, None) => {}
            }
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::ModelSelect,
                "to select model",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::ToolsExpand,
                "to expand tools",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::ThinkingToggle,
                "to expand thinking",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::ExternalEditor,
                "for external editor",
            );
            expanded_hints.push(("/".to_string(), "for commands"));
            expanded_hints.push(("!".to_string(), "to run bash"));
            expanded_hints.push(("!!".to_string(), "to run bash (no context)"));
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::FollowUp,
                "to queue follow-up",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::Dequeue,
                "to edit all queued messages",
            );
            push_action(
                &mut expanded_hints,
                crate::tui::keybindings::AppAction::PasteImage,
                "to paste files on macOS, images, or text",
            );
            expanded_hints.push(("drop files".to_string(), "to attach"));
            if show_logo {
                let [top_logo, bottom_logo] = pi_logo_spans(app.viewport.quantize_256);
                let mut first = top_logo;
                first.push(Span::raw(" "));
                first.push(Span::styled(version, dim));
                header_lines.push(Line::from(first));

                let mut second = bottom_logo;
                if let Some((first_key, first_desc)) = expanded_hints.first() {
                    second.push(Span::raw(" "));
                    second.extend(key_hint_spans(first_key, first_desc, theme));
                }
                header_lines.push(Line::from(second));
                for (key, desc) in expanded_hints.iter().skip(1) {
                    header_lines.push(Line::from(key_hint_spans(key, desc, theme)));
                }
            } else {
                let mut first = pi_wordmark_spans(app.viewport.quantize_256);
                first.push(Span::raw(" "));
                first.push(Span::styled(version, dim));
                header_lines.push(Line::from(first));
                for (key, desc) in &expanded_hints {
                    header_lines.push(Line::from(key_hint_spans(key, desc, theme)));
                }
            }
        } else {
            let kb = &app.host.keybindings;
            let mut compact_hints = Vec::new();
            let mut pairs: Vec<(String, &'static str)> = Vec::new();
            if let Some(interrupt) =
                kb.first_key_text(crate::tui::keybindings::AppAction::Interrupt)
            {
                pairs.push((interrupt, "interrupt"));
            }
            match (
                kb.first_key_text(crate::tui::keybindings::AppAction::Clear),
                kb.first_key_text(crate::tui::keybindings::AppAction::Exit),
            ) {
                (Some(clear), Some(exit)) => pairs.push((format!("{clear}/{exit}"), "clear/exit")),
                (Some(clear), None) => pairs.push((clear, "clear")),
                (None, Some(exit)) => pairs.push((exit, "exit")),
                (None, None) => {}
            }
            pairs.push(("/".to_string(), "commands"));
            pairs.push(("!".to_string(), "bash"));
            if let Some(expand) = kb.first_key_text(crate::tui::keybindings::AppAction::ToolsExpand)
            {
                pairs.push((expand, "more"));
            }
            for (idx, (key, desc)) in pairs.iter().enumerate() {
                if idx > 0 {
                    compact_hints.push(Span::styled(" · ", muted));
                }
                compact_hints.extend(key_hint_spans(key, desc, theme));
            }
            if show_logo {
                let [top_logo, bottom_logo] = pi_logo_spans(app.viewport.quantize_256);
                let mut first = top_logo;
                first.push(Span::raw(" "));
                first.push(Span::styled(version, dim));
                header_lines.push(Line::from(first));

                let mut second = bottom_logo;
                second.push(Span::raw(" "));
                second.extend(compact_hints);
                header_lines.push(Line::from(second));
            } else {
                let mut first = pi_wordmark_spans(app.viewport.quantize_256);
                first.push(Span::raw(" "));
                first.push(Span::styled(version, dim));
                header_lines.push(Line::from(first));
                header_lines.push(Line::from(compact_hints));
            }
            let suffix = if show_resources {
                " and loaded resources"
            } else {
                ""
            };
            header_lines.push(Line::from(Span::styled(
                format!("Press {expand_key} to show full startup help{suffix}."),
                dim,
            )));
        }
        header_lines.push(Line::default());
        header_lines.push(Line::from(Span::styled(
            "Pi can explain its own features and look up its docs. Ask it how to use or extend Pi.",
            dim,
        )));

        lines.extend(crate::markdown::render::wrap_lines_with_padding(
            header_lines,
            width,
            1,
        ));
        lines.push(Line::default());
    }

    if show_resources && app.session.registered_plugins.has_resources() {
        let heading_style = theme.fg(theme::FgToken::MdHeading);
        let dim = theme.fg(theme::FgToken::Dim);
        let accent = theme.fg(theme::FgToken::Accent);
        let link = theme.fg(theme::FgToken::MdLink);

        let mut push_section = |title: &str, section_lines: Vec<Line<'static>>| {
            let mut block = Vec::with_capacity(section_lines.len() + 1);
            block.push(Line::from(Span::styled(
                format!("[{title}]"),
                heading_style,
            )));
            block.extend(section_lines);
            lines.extend(crate::markdown::render::wrap_lines_with_padding(
                block, width, 0,
            ));
            lines.push(Line::default());
        };

        if !app.session.registered_plugins.context_files.is_empty() {
            let body = if expanded {
                app.session
                    .registered_plugins
                    .context_files
                    .iter()
                    .map(|entry| {
                        Line::from(Span::styled(
                            format!("  {}", compact_path(&entry.path)),
                            dim,
                        ))
                    })
                    .collect()
            } else {
                let compact = app
                    .session
                    .registered_plugins
                    .context_files
                    .iter()
                    .map(|entry| entry.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                vec![Line::from(Span::styled(format!("  {compact}"), dim))]
            };
            push_section("Context", body);
        }

        if !app.session.registered_plugins.skills.is_empty() {
            let body = if expanded {
                format_scoped_resource_lines(
                    &app.session.registered_plugins.skills,
                    accent,
                    link,
                    dim,
                    true,
                )
            } else {
                let mut names: Vec<&str> = app
                    .session
                    .registered_plugins
                    .skills
                    .iter()
                    .map(|entry| entry.name.as_str())
                    .collect();
                names.sort_unstable();
                vec![Line::from(Span::styled(
                    format!("  {}", names.join(", ")),
                    dim,
                ))]
            };
            push_section("Skills", body);
        }

        if !app.session.registered_plugins.prompts.is_empty() {
            let body = if expanded {
                format_scoped_resource_lines(
                    &app.session.registered_plugins.prompts,
                    accent,
                    link,
                    dim,
                    false,
                )
            } else {
                let mut names: Vec<&str> = app
                    .session
                    .registered_plugins
                    .prompts
                    .iter()
                    .map(|entry| entry.name.as_str())
                    .collect();
                names.sort_unstable();
                vec![Line::from(Span::styled(
                    format!("  {}", names.join(", ")),
                    dim,
                ))]
            };
            push_section("Prompts", body);
        }

        if !app.session.registered_plugins.js_extensions.is_empty() {
            let body = if expanded {
                app.session
                    .registered_plugins
                    .js_extensions
                    .iter()
                    .map(|item| Line::from(Span::styled(format!("  {item}"), dim)))
                    .collect()
            } else {
                vec![Line::from(Span::styled(
                    format!(
                        "  {}",
                        app.session.registered_plugins.js_extensions.join(", ")
                    ),
                    dim,
                ))]
            };
            push_section("Extensions", body);
        }

        if !app.session.registered_plugins.rust_plugins.is_empty() {
            let body = if expanded {
                app.session
                    .registered_plugins
                    .rust_plugins
                    .iter()
                    .map(|item| Line::from(Span::styled(format!("  {item}"), dim)))
                    .collect()
            } else {
                vec![Line::from(Span::styled(
                    format!(
                        "  {}",
                        app.session.registered_plugins.rust_plugins.join(", ")
                    ),
                    dim,
                ))]
            };
            push_section("Rust plugins", body);
        }
    }

    if !app.session.registered_plugins.diagnostics.is_empty() {
        let warning = theme.fg(theme::FgToken::Warning);
        let success = theme.fg(theme::FgToken::Success);
        let dim = theme.fg(theme::FgToken::Dim);
        let mut by_category: std::collections::BTreeMap<
            &str,
            Vec<&pi_session::StartupResourceDiagnostic>,
        > = std::collections::BTreeMap::new();
        for diag in &app.session.registered_plugins.diagnostics {
            by_category
                .entry(diag.category.as_str())
                .or_default()
                .push(diag);
        }
        for (category, items) in by_category {
            let mut block = Vec::new();
            block.push(Line::from(Span::styled(format!("[{category}]"), warning)));
            for diag in items {
                if let (Some(winner), Some(loser)) = (&diag.winner, &diag.loser) {
                    block.push(Line::from(Span::styled(
                        format!("  {}", diag.message),
                        warning,
                    )));
                    block.push(Line::from(vec![
                        Span::raw("    "),
                        Span::styled("✓ ", success),
                        Span::styled(compact_path(winner), dim),
                    ]));
                    let loser_label = if category == "Skill warnings" {
                        format!("{} (skipped)", compact_path(loser))
                    } else {
                        compact_path(loser)
                    };
                    block.push(Line::from(vec![
                        Span::raw("    "),
                        Span::styled("✗ ", warning),
                        Span::styled(loser_label, dim),
                    ]));
                } else {
                    let suffix = diag
                        .loser
                        .as_deref()
                        .filter(|path| {
                            !diag.message.contains(path)
                                && !diag.message.contains(&compact_path(path))
                        })
                        .map(|path| format!(" ({})", compact_path(path)))
                        .unwrap_or_default();
                    block.push(Line::from(Span::styled(
                        format!("  {}{suffix}", diag.message),
                        warning,
                    )));
                }
            }
            lines.extend(crate::markdown::render::wrap_lines_with_padding(
                block, width, 0,
            ));
            lines.push(Line::default());
        }
    }

    lines
}

fn format_scoped_resource_lines(
    entries: &[pi_session::StartupResourceEntry],
    accent: Style,
    link: Style,
    dim: Style,
    show_path: bool,
) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for scope in ["project", "user", "path", "package"] {
        let matching: Vec<&pi_session::StartupResourceEntry> = entries
            .iter()
            .filter(|entry| entry.scope == scope)
            .collect();
        if matching.is_empty() {
            continue;
        }
        lines.push(Line::from(Span::styled(format!("  {scope}"), accent)));
        for entry in matching {
            if let Some(source) = &entry.source {
                lines.push(Line::from(Span::styled(format!("    {source}"), link)));
            }
            let text = if show_path {
                compact_path(&entry.path)
            } else {
                entry.name.clone()
            };
            lines.push(Line::from(Span::styled(format!("    {text}"), dim)));
        }
    }
    lines
}
