//! Rich transcript item renderers (assistant Markdown/thinking, tools, shell, summaries, custom cards).

use ratatui::style::{Color, Modifier};
use ratatui::text::{Line, Span};

use crate::tui::state::App;
use crate::tui::terminal::TerminalAppearance;
use crate::tui::transcript::{ToolState, TranscriptItem};
use crate::tui::{presentation, theme, tool_renderers};

#[cfg(test)]
pub(in crate::tui) fn transcript_lines(items: &[TranscriptItem]) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            lines.push(Line::default());
        }
        lines.extend(transcript_item_lines(
            item,
            TerminalAppearance::Dark,
            0,
            false,
            0,
        ));
    }
    lines
}

pub(in crate::tui) struct RenderedTranscriptItem {
    pub(in crate::tui) lines: Vec<Line<'static>>,
    pub(in crate::tui) background: Option<Color>,
    pub(in crate::tui) links: Vec<crate::markdown::RenderedLink>,
    pub(in crate::tui) images: Vec<crate::markdown::RenderedImage>,
    pub(in crate::tui) tui_spots: Vec<pi_plugin::ratatui::TuiSpot>,
    pub(in crate::tui) scroll_regions: Vec<pi_plugin::ratatui::TuiScrollRegion>,
}

impl RenderedTranscriptItem {
    pub(in crate::tui) fn plain(lines: Vec<Line<'static>>, background: Option<Color>) -> Self {
        Self {
            lines,
            background,
            links: Vec::new(),
            images: Vec::new(),
            tui_spots: Vec::new(),
            scroll_regions: Vec::new(),
        }
    }
}

fn is_blank_line(line: &Line<'_>) -> bool {
    line.spans.iter().all(|s| s.content.trim().is_empty())
}

fn trim_blank_line_edges(mut lines: Vec<Line<'static>>) -> Vec<Line<'static>> {
    let start = lines.iter().take_while(|l| is_blank_line(l)).count();
    if start > 0 {
        lines.drain(..start);
    }
    while lines.last().is_some_and(is_blank_line) {
        lines.pop();
    }
    lines
}

#[allow(clippy::too_many_arguments)]
pub(in crate::tui) fn render_rich_transcript_item(
    app: &App,
    index: usize,
    item: &TranscriptItem,
    width: u16,
    appearance: TerminalAppearance,
    markdown_appearance: crate::markdown::Appearance,
    theme: &theme::Theme,
    _working_elapsed_seconds: u64,
) -> RenderedTranscriptItem {
    let pad = usize::from(app.host.ui_settings.output_pad);
    let width_usize = usize::from(width.max(1));
    let expand_hint = app.expand_key_hint();
    let md_theme = crate::markdown::MarkdownTheme::from_theme(theme);
    let hyperlinks = crate::tui::terminal::supports_osc8_hyperlinks();
    let code_indent = app.host.ui_settings.code_block_indent.as_str();
    let mermaid_mode = app.host.ui_settings.mermaid_mode;
    let show_images = app.host.ui_settings.show_images
        && crate::tui::extensions::ExtensionSurface::image_protocol_supported();
    match item {
        TranscriptItem::User(text) => {
            let has_md_mw = app.host.tui_registry.has_markdown_middleware();
            let tui_host = has_md_mw.then(|| {
                crate::tui::ratatui_host::CliTuiHost::new(
                    app,
                    theme,
                    appearance,
                    markdown_appearance,
                    None,
                )
            });
            let chip_prefix = format!("user:{index}");
            let rendered = crate::markdown::render_with_options(
                text,
                false,
                md_theme,
                crate::markdown::MarkdownRenderOptions {
                    width: Some(width_usize),
                    padding_x: pad,
                    padding_y: 1,
                    code_block_indent: code_indent,
                    default_style: Some(theme.fg(theme::FgToken::UserMessageText)),
                    hyperlinks,
                    mermaid_mode,
                    allow_mermaid: true,
                    show_images,
                    quantize_256: app.viewport.quantize_256,
                    ascii_only: app.host.ui_settings.presentation_icon_set
                        == pi_settings::PresentationIconSetSetting::Ascii,
                    tui_registry: has_md_mw.then_some(app.host.tui_registry.as_ref()),
                    tui_host: tui_host
                        .as_ref()
                        .map(|h| h as &dyn pi_plugin::ratatui::TuiHost),
                    chip_prefix: &chip_prefix,
                    ..Default::default()
                },
            );
            let lines = if rendered.lines.is_empty() {
                vec![Line::default(), Line::default(), Line::default()]
            } else {
                rendered.lines
            };
            RenderedTranscriptItem {
                lines,
                background: theme.bg_color(theme::BgToken::UserMessageBg),
                links: rendered.links,
                images: rendered.images,
                tui_spots: rendered.tui_spots,
                scroll_regions: Vec::new(),
            }
        }
        TranscriptItem::Notice(text)
        | TranscriptItem::Custom {
            fallback: text,
            message: false,
            ..
        } => {
            let mut lines = Vec::new();
            for raw in text.lines() {
                lines.push(Line::from(Span::styled(
                    raw.to_string(),
                    theme.fg(theme::FgToken::Dim),
                )));
            }
            if lines.is_empty() && !text.is_empty() {
                lines.push(Line::from(Span::styled(
                    text.clone(),
                    theme.fg(theme::FgToken::Dim),
                )));
            }
            let wrapped = crate::markdown::render::wrap_lines_with_padding(lines, width_usize, pad);
            RenderedTranscriptItem::plain(wrapped, None)
        }
        TranscriptItem::Tool { .. } => {
            let expanded = app.item_expanded(index);
            if app.host.tui_registry.has_tool_widget_renderers()
                && let Some(rendered) = crate::tui::ratatui_host::render_tool_via_registry(
                    app,
                    index,
                    width_usize,
                    expanded,
                    false,
                    appearance,
                    markdown_appearance,
                    theme,
                )
            {
                return rendered;
            }
            render_stock_tool_item(app, index, width_usize, expanded, false, theme)
        }
        TranscriptItem::Shell {
            command,
            output,
            excluded_from_context,
            state,
        } => {
            let interrupt_hint = app.interrupt_key_hint();
            let card = tool_renderers::render_interactive_shell_card(
                command,
                output,
                *excluded_from_context,
                state,
                app.item_expanded(index),
                &expand_hint,
                &interrupt_hint,
                pad,
                Some(width),
                app.viewport.animation_frame,
                theme,
            );
            RenderedTranscriptItem::plain(card.lines, card.background)
        }
        TranscriptItem::CompactionSummary {
            tokens_before,
            summary,
        } => render_custom_box_card(
            "[compaction]",
            &format!(
                "Compacted from {} tokens",
                format_with_commas(*tokens_before)
            ),
            Some(&format!(
                "**Compacted from {} tokens**\n\n{summary}",
                format_with_commas(*tokens_before)
            )),
            app.item_expanded(index),
            &expand_hint,
            pad,
            width_usize,
            code_indent,
            hyperlinks,
            mermaid_mode,
            show_images,
            theme,
        ),
        TranscriptItem::BranchSummary { summary } => render_custom_box_card(
            "[branch]",
            "Branch summary",
            Some(&format!("**Branch Summary**\n\n{summary}")),
            app.item_expanded(index),
            &expand_hint,
            pad,
            width_usize,
            code_indent,
            hyperlinks,
            mermaid_mode,
            show_images,
            theme,
        ),
        TranscriptItem::SkillInvocation { name, content } => render_skill_box_card(
            name,
            content,
            app.item_expanded(index),
            &expand_hint,
            pad,
            width_usize,
            code_indent,
            hyperlinks,
            show_images,
            theme,
        ),
        TranscriptItem::Custom { message: true, .. } => {
            if app.host.tui_registry.has_message_widget_renderers()
                && let Some(rendered) = crate::tui::ratatui_host::render_message_via_registry(
                    app,
                    index,
                    width_usize,
                    appearance,
                    markdown_appearance,
                    theme,
                )
            {
                return rendered;
            }
            render_stock_custom_message_item(app, index, width_usize, theme)
        }
        TranscriptItem::Assistant {
            text,
            thinking,
            segments,
            streaming,
            error,
        } => render_assistant_with_thinking_impl(
            Some((app, index, appearance, markdown_appearance)),
            text,
            thinking,
            segments,
            *streaming,
            error.as_deref(),
            app.thinking_hidden(index),
            &app.host.ui_settings.hidden_thinking_label,
            pad,
            Some(width_usize),
            code_indent,
            hyperlinks,
            mermaid_mode,
            show_images,
            theme,
            app.viewport.animation_frame,
        ),
    }
}

/// Stock tool renderer (presentation IR registry -> built-in card renderer), supporting both
/// framed transcript items and unframed inline bodies.
pub(in crate::tui) fn render_stock_tool_item(
    app: &App,
    index: usize,
    width: usize,
    expanded: bool,
    unframed: bool,
    theme: &theme::Theme,
) -> RenderedTranscriptItem {
    let Some(TranscriptItem::Tool {
        id,
        name,
        detail,
        input,
        output,
        render_result,
        state,
    }) = app.transcript.items.get(index)
    else {
        return RenderedTranscriptItem::plain(Vec::new(), None);
    };
    let pad = if unframed {
        0
    } else {
        usize::from(app.host.ui_settings.output_pad)
    };
    let expand_hint = app.expand_key_hint();
    let hyperlinks = crate::tui::terminal::supports_osc8_hyperlinks();
    let code_indent = app.host.ui_settings.code_block_indent.as_str();
    let mermaid_mode = app.host.ui_settings.mermaid_mode;
    let show_images = app.host.ui_settings.show_images
        && crate::tui::extensions::ExtensionSurface::image_protocol_supported();
    let parsed_args = input
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    let elapsed_ms = app
        .transcript
        .tool_started_at
        .get(id)
        .map(|started| started.elapsed().as_secs_f64() * 1_000.0);

    if app.host.presenters.has_tool_presenter(name) {
        let is_pending = matches!(state, ToolState::Pending);
        let is_running = matches!(state, ToolState::Running);
        let is_error = matches!(state, ToolState::Failed(_));
        let error_message = match state {
            ToolState::Failed(msg) => Some(msg.as_str()),
            _ => None,
        };
        let duration_ms = render_result
            .as_ref()
            .and_then(|r| r.get("durationMs"))
            .and_then(serde_json::Value::as_f64)
            .or(elapsed_ms);
        let preview_value = app
            .transcript
            .tool_edit_previews
            .get(id)
            .and_then(|entry| entry.preview.as_ref())
            .map(|res| match res {
                Ok(diff) => serde_json::json!({ "diff": diff }),
                Err(err) => serde_json::json!({ "error": err }),
            });
        let preferences = app.host.ui_settings.presentation_preferences();
        let pres_ctx = pi_plugin::ToolPresentationContext {
            tool_call_id: id,
            tool_name: name,
            args: &parsed_args,
            fallback_detail: detail.as_deref(),
            fallback_output: output.as_deref(),
            render_result: render_result.as_ref(),
            preview: preview_value.as_ref(),
            is_pending,
            is_running,
            is_error,
            error_message,
            duration_ms,
            cwd: &app.session.cwd,
            expanded,
            expand_hint: &expand_hint,
            width,
            activities: &app.session.activities,
            preferences,
        };
        if let Some(mut doc) = app.host.presenters.present_tool(&pres_ctx) {
            if unframed {
                doc.frame = pi_plugin::FrameStyle::Plain;
                doc.icon = None;
            }
            let scroll_spec = if expanded && !unframed {
                app.effective_expanded_tool_max_lines().map(|max_rows| {
                    presentation::StockScrollViewportSpec {
                        key: index as u64,
                        offset: app.tool_scroll_offset(index as u64),
                        max_rows,
                        quantize_256: app.viewport.quantize_256,
                    }
                })
            } else {
                None
            };
            let mut rendered = presentation::render_presentation_with_scroll(
                &doc,
                &presentation::PresentationRenderCtx {
                    pad,
                    width: width.max(1),
                    expand_hint: &expand_hint,
                    code_indent,
                    hyperlinks,
                    mermaid_mode,
                    show_images,
                    animation_frame: app.viewport.animation_frame,
                    preferences,
                    theme,
                },
                scroll_spec,
            );
            if unframed {
                let leading_blank = rendered
                    .lines
                    .iter()
                    .take_while(|l| is_blank_line(l))
                    .count();
                rendered.lines = trim_blank_line_edges(rendered.lines);
                if leading_blank > 0 {
                    for link in &mut rendered.links {
                        link.line = link.line.saturating_sub(leading_blank);
                    }
                    for img in &mut rendered.images {
                        img.line = img.line.saturating_sub(leading_blank);
                    }
                    for spot in &mut rendered.tui_spots {
                        spot.line = spot.line.saturating_sub(leading_blank);
                    }
                }
                rendered.background = None;
            }
            return rendered;
        }
    }

    let width_u16 = u16::try_from(width.max(1)).unwrap_or(u16::MAX);
    let card = tool_renderers::render_tool_card_with_images(
        tool_renderers::ToolRenderInput {
            name,
            args: &parsed_args,
            fallback_output: output.as_deref(),
            render_result: render_result.as_ref(),
            state,
            expanded,
            expand_key_hint: &expand_hint,
            output_pad: pad,
            max_width: Some(width_u16),
            theme,
        },
        show_images,
    );
    if unframed {
        RenderedTranscriptItem {
            lines: trim_blank_line_edges(card.lines),
            background: None,
            links: Vec::new(),
            images: card.images,
            tui_spots: Vec::new(),
            scroll_regions: Vec::new(),
        }
    } else {
        let rendered = RenderedTranscriptItem {
            lines: card.lines,
            background: card.background,
            links: Vec::new(),
            images: card.images,
            tui_spots: Vec::new(),
            scroll_regions: Vec::new(),
        };
        if expanded && let Some(max_rows) = app.effective_expanded_tool_max_lines() {
            let ascii = app.host.ui_settings.presentation_icon_set
                == pi_settings::PresentationIconSetSetting::Ascii;
            presentation::clip_stock_item_body(
                rendered,
                2,
                1,
                width,
                pad,
                ascii,
                theme,
                presentation::StockScrollViewportSpec {
                    key: index as u64,
                    offset: app.tool_scroll_offset(index as u64),
                    max_rows,
                    quantize_256: app.viewport.quantize_256,
                },
            )
        } else {
            rendered
        }
    }
}

/// Stock custom-message renderer (presentation IR registry -> built-in box card).
pub(in crate::tui) fn render_stock_custom_message_item(
    app: &App,
    index: usize,
    width: usize,
    theme: &theme::Theme,
) -> RenderedTranscriptItem {
    let Some(TranscriptItem::Custom {
        entry,
        fallback,
        message: true,
    }) = app.transcript.items.get(index)
    else {
        return RenderedTranscriptItem::plain(Vec::new(), None);
    };
    let pad = usize::from(app.host.ui_settings.output_pad);
    let expand_hint = app.expand_key_hint();
    let hyperlinks = crate::tui::terminal::supports_osc8_hyperlinks();
    let code_indent = app.host.ui_settings.code_block_indent.as_str();
    let mermaid_mode = app.host.ui_settings.mermaid_mode;
    let show_images = app.host.ui_settings.show_images
        && crate::tui::extensions::ExtensionSurface::image_protocol_supported();
    let custom_type = entry
        .get("customType")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("custom");
    if app.host.presenters.has_message_presenter(custom_type) {
        let preferences = app.host.ui_settings.presentation_preferences();
        let pres_ctx = pi_plugin::MessagePresentationContext {
            custom_type,
            entry,
            fallback,
            expanded: app.item_expanded(index),
            expand_hint: &expand_hint,
            width,
            activities: &app.session.activities,
            preferences,
        };
        if let Some(doc) = app.host.presenters.present_custom_message(&pres_ctx) {
            return presentation::render_presentation(
                &doc,
                &presentation::PresentationRenderCtx {
                    pad,
                    width: width.max(1),
                    expand_hint: &expand_hint,
                    code_indent,
                    hyperlinks,
                    mermaid_mode,
                    show_images,
                    animation_frame: app.viewport.animation_frame,
                    preferences,
                    theme,
                },
            );
        }
    }
    let body = fallback
        .strip_prefix(&format!("[{custom_type}]\n"))
        .unwrap_or(fallback);
    render_always_open_custom_card(
        &format!("[{custom_type}]"),
        body,
        pad,
        width,
        code_indent,
        hyperlinks,
        show_images,
        theme,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn render_assistant_with_thinking(
    text: &str,
    thinking: &str,
    segments: &[crate::tui::transcript::AssistantSegment],
    streaming: bool,
    error: Option<&str>,
    hide_thinking: bool,
    hidden_thinking_label: &str,
    pad: usize,
    width: Option<usize>,
    code_indent: &str,
    hyperlinks: bool,
    mermaid_mode: pi_settings::MermaidModeSetting,
    show_images: bool,
    theme: &theme::Theme,
    animation_frame: usize,
) -> RenderedTranscriptItem {
    render_assistant_with_thinking_impl(
        None,
        text,
        thinking,
        segments,
        streaming,
        error,
        hide_thinking,
        hidden_thinking_label,
        pad,
        width,
        code_indent,
        hyperlinks,
        mermaid_mode,
        show_images,
        theme,
        animation_frame,
    )
}

#[allow(clippy::too_many_arguments)]
fn render_assistant_with_thinking_impl(
    app_ctx: Option<(&App, usize, TerminalAppearance, crate::markdown::Appearance)>,
    text: &str,
    thinking: &str,
    segments: &[crate::tui::transcript::AssistantSegment],
    streaming: bool,
    error: Option<&str>,
    hide_thinking: bool,
    hidden_thinking_label: &str,
    pad: usize,
    width: Option<usize>,
    code_indent: &str,
    hyperlinks: bool,
    mermaid_mode: pi_settings::MermaidModeSetting,
    show_images: bool,
    theme: &theme::Theme,
    animation_frame: usize,
) -> RenderedTranscriptItem {
    use crate::tui::transcript::AssistantSegment;
    let md_theme = crate::markdown::MarkdownTheme::from_theme(theme);
    let thinking_style = theme
        .fg(theme::FgToken::ThinkingText)
        .add_modifier(Modifier::ITALIC);
    let pad_str = " ".repeat(pad);

    let fallback_segments;
    let ordered: &[AssistantSegment] = if !segments.is_empty() {
        segments
    } else {
        let mut built = Vec::new();
        if !thinking.trim().is_empty() {
            built.push(AssistantSegment::Thinking(thinking.trim().to_string()));
        }
        if !text.trim().is_empty() {
            built.push(AssistantSegment::Text(text.trim().to_string()));
        }
        fallback_segments = built;
        &fallback_segments
    };

    let mut lines: Vec<Line<'static>> = Vec::new();
    let mut links: Vec<crate::markdown::RenderedLink> = Vec::new();
    let mut images: Vec<crate::markdown::RenderedImage> = Vec::new();
    let mut tui_spots: Vec<pi_plugin::ratatui::TuiSpot> = Vec::new();

    for (seg_idx, segment) in ordered.iter().enumerate() {
        match segment {
            AssistantSegment::Thinking(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if hide_thinking {
                    let label = hidden_thinking_label.trim();
                    if label.is_empty() {
                        continue;
                    }
                    if !lines.is_empty() {
                        lines.push(Line::default());
                    }
                    lines.push(Line::from(vec![
                        Span::raw(pad_str.clone()),
                        Span::styled(label.to_string(), thinking_style),
                    ]));
                } else {
                    if !lines.is_empty() {
                        lines.push(Line::default());
                    }
                    let offset = lines.len();
                    let render_opts = crate::markdown::MarkdownRenderOptions {
                        width,
                        padding_x: pad,
                        padding_y: 0,
                        code_block_indent: code_indent,
                        default_style: Some(thinking_style),
                        hyperlinks,
                        mermaid_mode: pi_settings::MermaidModeSetting::Off,
                        allow_mermaid: false,
                        show_images: false,
                        ascii_only: app_ctx.is_some_and(|(app, ..)| {
                            app.host.ui_settings.presentation_icon_set
                                == pi_settings::PresentationIconSetSetting::Ascii
                        }),
                        ..Default::default()
                    };
                    let rendered = if streaming && let Some((app, idx, ..)) = app_ctx {
                        let key = format!("think:{idx}:{seg_idx}");
                        app.render_streaming_markdown(&key, trimmed, md_theme, render_opts)
                    } else {
                        crate::markdown::render_with_options(
                            trimmed,
                            streaming,
                            md_theme,
                            render_opts,
                        )
                    };
                    for mut link in rendered.links {
                        link.line += offset;
                        links.push(link);
                    }
                    for mut image in rendered.images {
                        image.line += offset;
                        images.push(image);
                    }
                    lines.extend(rendered.lines);
                }
            }
            AssistantSegment::Text(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if !lines.is_empty() {
                    lines.push(Line::default());
                }
                let offset = lines.len();
                let (tui_registry, tui_host, quantize_256, chip_prefix) =
                    if let Some((app, idx, appearance, md_app)) = app_ctx {
                        let has_md = app.host.tui_registry.has_markdown_middleware();
                        (
                            has_md.then_some(app.host.tui_registry.as_ref()),
                            has_md.then(|| {
                                crate::tui::ratatui_host::CliTuiHost::new(
                                    app, theme, appearance, md_app, None,
                                )
                            }),
                            app.viewport.quantize_256,
                            format!("msg:{idx}"),
                        )
                    } else {
                        (None, None, false, "md".to_string())
                    };
                let render_opts = crate::markdown::MarkdownRenderOptions {
                    width,
                    padding_x: pad,
                    padding_y: 0,
                    code_block_indent: code_indent,
                    default_style: None,
                    hyperlinks,
                    mermaid_mode,
                    allow_mermaid: true,
                    show_images,
                    quantize_256,
                    ascii_only: app_ctx.is_some_and(|(app, ..)| {
                        app.host.ui_settings.presentation_icon_set
                            == pi_settings::PresentationIconSetSetting::Ascii
                    }),
                    tui_registry,
                    tui_host: tui_host
                        .as_ref()
                        .map(|h| h as &dyn pi_plugin::ratatui::TuiHost),
                    chip_prefix: &chip_prefix,
                    ..Default::default()
                };
                let rendered = if streaming && let Some((app, idx, ..)) = app_ctx {
                    let key = format!("text:{idx}:{seg_idx}");
                    app.render_streaming_markdown(&key, trimmed, md_theme, render_opts)
                } else {
                    crate::markdown::render_with_options(trimmed, streaming, md_theme, render_opts)
                };
                for mut link in rendered.links {
                    link.line += offset;
                    links.push(link);
                }
                for mut image in rendered.images {
                    image.line += offset;
                    images.push(image);
                }
                for mut spot in rendered.tui_spots {
                    spot.line += offset;
                    tui_spots.push(spot);
                }
                lines.extend(rendered.lines);
            }
        }
    }

    if lines.is_empty() && streaming && error.is_none() {
        lines.push(working_status_line(theme, animation_frame, pad));
    }

    if let Some(err) = error {
        if !lines.is_empty() {
            lines.push(Line::default());
        }
        let err_lines = vec![Line::from(Span::styled(
            err.to_string(),
            theme.fg(theme::FgToken::Error),
        ))];
        if let Some(w) = width {
            lines.extend(crate::markdown::render::wrap_lines_with_padding(
                err_lines, w, pad,
            ));
        } else {
            lines.push(Line::from(vec![
                Span::raw(pad_str),
                Span::styled(err.to_string(), theme.fg(theme::FgToken::Error)),
            ]));
        }
    }

    RenderedTranscriptItem {
        lines,
        background: None,
        links,
        images,
        tui_spots,
        scroll_regions: Vec::new(),
    }
}

#[allow(clippy::too_many_arguments)]
fn render_custom_box_card(
    badge: &str,
    collapsed_summary: &str,
    expanded_markdown: Option<&str>,
    expanded: bool,
    expand_hint: &str,
    pad: usize,
    width: usize,
    code_indent: &str,
    hyperlinks: bool,
    mermaid_mode: pi_settings::MermaidModeSetting,
    show_images: bool,
    theme: &theme::Theme,
) -> RenderedTranscriptItem {
    let pad_str = " ".repeat(pad);
    let md_theme = crate::markdown::MarkdownTheme::from_theme(theme);
    let mut lines = vec![
        Line::default(),
        Line::from(vec![
            Span::raw(pad_str.clone()),
            Span::styled(
                badge.to_string(),
                theme
                    .fg(theme::FgToken::CustomMessageLabel)
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::default(),
    ];
    let mut links = Vec::new();
    let mut images = Vec::new();
    if expanded && let Some(md) = expanded_markdown {
        let offset = lines.len();
        let rendered = crate::markdown::render_with_options(
            md,
            false,
            md_theme,
            crate::markdown::MarkdownRenderOptions {
                width: Some(width),
                padding_x: pad,
                padding_y: 0,
                code_block_indent: code_indent,
                default_style: Some(theme.fg(theme::FgToken::CustomMessageText)),
                hyperlinks,
                mermaid_mode,
                allow_mermaid: true,
                show_images,
                ..Default::default()
            },
        );
        for mut link in rendered.links {
            link.line += offset;
            links.push(link);
        }
        for mut image in rendered.images {
            image.line += offset;
            images.push(image);
        }
        lines.extend(rendered.lines);
    } else {
        let collapsed = vec![Line::from(vec![
            Span::styled(
                format!("{collapsed_summary} ("),
                theme.fg(theme::FgToken::CustomMessageText),
            ),
            Span::styled(expand_hint.to_string(), theme.fg(theme::FgToken::Dim)),
            Span::styled(" to expand)", theme.fg(theme::FgToken::CustomMessageText)),
        ])];
        lines.extend(crate::markdown::render::wrap_lines_with_padding(
            collapsed, width, pad,
        ));
    }
    lines.push(Line::default());
    RenderedTranscriptItem {
        lines,
        background: theme.bg_color(theme::BgToken::CustomMessageBg),
        links,
        images,
        tui_spots: Vec::new(),
        scroll_regions: Vec::new(),
    }
}

#[allow(clippy::too_many_arguments)]
fn render_skill_box_card(
    name: &str,
    content: &str,
    expanded: bool,
    expand_hint: &str,
    pad: usize,
    width: usize,
    code_indent: &str,
    hyperlinks: bool,
    show_images: bool,
    theme: &theme::Theme,
) -> RenderedTranscriptItem {
    let pad_str = " ".repeat(pad);
    let md_theme = crate::markdown::MarkdownTheme::from_theme(theme);
    let mut lines = vec![Line::default()];
    let mut links = Vec::new();
    let mut images = Vec::new();
    if expanded {
        lines.push(Line::from(vec![
            Span::raw(pad_str),
            Span::styled(
                "[skill]",
                theme
                    .fg(theme::FgToken::CustomMessageLabel)
                    .add_modifier(Modifier::BOLD),
            ),
        ]));
        let md = format!("**{name}**\n\n{content}");
        let offset = lines.len();
        let rendered = crate::markdown::render_with_options(
            &md,
            false,
            md_theme,
            crate::markdown::MarkdownRenderOptions {
                width: Some(width),
                padding_x: pad,
                padding_y: 0,
                code_block_indent: code_indent,
                default_style: Some(theme.fg(theme::FgToken::CustomMessageText)),
                hyperlinks,
                show_images,
                ..Default::default()
            },
        );
        for mut link in rendered.links {
            link.line += offset;
            links.push(link);
        }
        for mut image in rendered.images {
            image.line += offset;
            images.push(image);
        }
        lines.extend(rendered.lines);
    } else {
        let collapsed = vec![Line::from(vec![
            Span::styled(
                "[skill] ",
                theme
                    .fg(theme::FgToken::CustomMessageLabel)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                name.to_string(),
                theme.fg(theme::FgToken::CustomMessageText),
            ),
            Span::styled(
                format!(" ({expand_hint} to expand)"),
                theme.fg(theme::FgToken::Dim),
            ),
        ])];
        lines.extend(crate::markdown::render::wrap_lines_with_padding(
            collapsed, width, pad,
        ));
    }
    lines.push(Line::default());
    RenderedTranscriptItem {
        lines,
        background: theme.bg_color(theme::BgToken::CustomMessageBg),
        links,
        images,
        tui_spots: Vec::new(),
        scroll_regions: Vec::new(),
    }
}

#[allow(clippy::too_many_arguments)]
fn render_always_open_custom_card(
    badge: &str,
    body: &str,
    pad: usize,
    width: usize,
    code_indent: &str,
    hyperlinks: bool,
    show_images: bool,
    theme: &theme::Theme,
) -> RenderedTranscriptItem {
    let pad_str = " ".repeat(pad);
    let md_theme = crate::markdown::MarkdownTheme::from_theme(theme);
    let mut lines = vec![
        Line::default(),
        Line::from(vec![
            Span::raw(pad_str),
            Span::styled(
                badge.to_string(),
                theme
                    .fg(theme::FgToken::CustomMessageLabel)
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
    ];
    let mut links = Vec::new();
    let mut images = Vec::new();
    if !body.trim().is_empty() {
        lines.push(Line::default());
        let offset = lines.len();
        let rendered = crate::markdown::render_with_options(
            body,
            false,
            md_theme,
            crate::markdown::MarkdownRenderOptions {
                width: Some(width),
                padding_x: pad,
                padding_y: 0,
                code_block_indent: code_indent,
                default_style: Some(theme.fg(theme::FgToken::CustomMessageText)),
                hyperlinks,
                show_images,
                ..Default::default()
            },
        );
        for mut link in rendered.links {
            link.line += offset;
            links.push(link);
        }
        for mut image in rendered.images {
            image.line += offset;
            images.push(image);
        }
        lines.extend(rendered.lines);
    }
    lines.push(Line::default());
    RenderedTranscriptItem {
        lines,
        background: theme.bg_color(theme::BgToken::CustomMessageBg),
        links,
        images,
        tui_spots: Vec::new(),
        scroll_regions: Vec::new(),
    }
}

fn format_with_commas(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (idx, ch) in digits.chars().enumerate() {
        if idx > 0 && (digits.len() - idx).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
pub(in crate::tui) fn transcript_item_lines(
    item: &TranscriptItem,
    terminal_appearance: TerminalAppearance,
    animation_frame: usize,
    tools_expanded: bool,
    working_elapsed_seconds: u64,
) -> Vec<Line<'static>> {
    let mut app = crate::tui::tests::demo_app();
    app.host.presenters = std::sync::Arc::new(pi_coding::builtin_tool_presenters());
    app.transcript.items.clear();
    app.transcript.items.push(item.clone());
    app.viewport.animation_frame = animation_frame;
    app.transcript.tools_expanded = tools_expanded;
    app.viewport.appearance.set(terminal_appearance);
    let theme = theme::Theme::system(terminal_appearance);
    let md_app = app.effective_markdown_appearance(terminal_appearance);
    render_rich_transcript_item(
        &app,
        0,
        item,
        80,
        terminal_appearance,
        md_app,
        &theme,
        working_elapsed_seconds,
    )
    .lines
}

#[cfg(test)]
pub(in crate::tui) fn render_assistant_markdown(
    text: &str,
    streaming: bool,
    terminal_appearance: TerminalAppearance,
    animation_frame: usize,
) -> Vec<Line<'static>> {
    let theme = theme::Theme::system(terminal_appearance);
    render_assistant_with_thinking(
        text,
        "",
        &[],
        streaming,
        None,
        false,
        "Thinking...",
        1,
        None,
        "  ",
        false,
        pi_settings::MermaidModeSetting::Off,
        false,
        &theme,
        animation_frame,
    )
    .lines
}

pub(in crate::tui) fn working_status_line(
    theme: &theme::Theme,
    animation_frame: usize,
    pad: usize,
) -> Line<'static> {
    const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
    let spinner = SPINNER[animation_frame % SPINNER.len()];
    let mut spans = Vec::new();
    if pad > 0 {
        spans.push(Span::raw(" ".repeat(pad)));
    }
    spans.push(Span::styled(
        format!("{spinner} "),
        theme.fg(theme::FgToken::Accent),
    ));
    spans.push(Span::styled("Working", theme.fg(theme::FgToken::Muted)));
    Line::from(spans)
}

pub(super) fn working_status_line_for_app(
    app: &App,
    theme: &theme::Theme,
    pad: usize,
) -> Line<'static> {
    let mut line = working_status_line(theme, app.viewport.animation_frame, pad);
    if let Some(summary) = app.session.activities.active_border_summary(2) {
        let word = summary.kind_word();
        line.spans.push(Span::styled(
            format!(" · {} {word} ({})", summary.count, summary.detail),
            theme.fg(theme::FgToken::Dim),
        ));
    }
    line
}

pub(in crate::tui) fn format_elapsed_compact(elapsed_seconds: u64) -> String {
    if elapsed_seconds < 60 {
        return format!("{elapsed_seconds}s");
    }
    if elapsed_seconds < 3600 {
        return format!("{}m {:02}s", elapsed_seconds / 60, elapsed_seconds % 60);
    }
    format!(
        "{}h {:02}m {:02}s",
        elapsed_seconds / 3600,
        (elapsed_seconds % 3600) / 60,
        elapsed_seconds % 60
    )
}
