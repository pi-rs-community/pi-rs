//! Incremental measurement and multi-key layout cache for scrollable Ratatui transcripts.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use ratatui::style::Color;
use ratatui::text::Line;
use ratatui::widgets::{Paragraph, Wrap};

use crate::tui::state::App;
use crate::tui::terminal::TerminalAppearance;
use crate::tui::transcript::{ToolState, TranscriptItem};
use crate::tui::view::{
    composer_embeds_working, format_elapsed_compact, render_rich_transcript_item,
    startup_header_height,
};

#[derive(Debug, Clone)]
pub(in crate::tui) struct CachedTranscriptBlock {
    pub(in crate::tui) transcript_index: Option<usize>,
    pub(in crate::tui) extension_index: Option<usize>,
    pub(in crate::tui) tool_group_key: Option<String>,
    pub(in crate::tui) lines: Arc<Vec<Line<'static>>>,
    pub(in crate::tui) links: Arc<Vec<crate::markdown::RenderedLink>>,
    pub(in crate::tui) images: Arc<Vec<crate::markdown::RenderedImage>>,
    pub(in crate::tui) tui_spots: Arc<Vec<pi_plugin::ratatui::TuiSpot>>,
    pub(in crate::tui) is_prompt_boundary: bool,
    pub(in crate::tui) working: bool,
    pub(in crate::tui) start: usize,
    pub(in crate::tui) height: usize,
    pub(in crate::tui) background_spans: Arc<Vec<(usize, usize, Color)>>,
    /// Visual row start offset for each logical line in `lines`, populated only when at least
    /// one logical line wraps across multiple visual rows. `None` guarantees 1:1 logical-to-visual
    /// row mapping so `draw_transcript` can slice and paint visible lines directly in O(viewport).
    pub(in crate::tui) wrapped_row_starts: Option<Arc<Vec<usize>>>,
}

#[derive(Debug)]
struct CachedTranscriptItemRender {
    item_version: u64,
    meta_version: u64,
    dynamic_stamp: u64,
    /// Outer `None` means lazily deferred until a middleware requests `render_entry_default`;
    /// outer `Some(inner)` holds the cached block (which may itself be `None` for hidden items).
    block: std::cell::RefCell<Option<Option<CachedTranscriptBlock>>>,
    /// Secondary cached render at a narrowed width (e.g. inside an open turn rail), keeping
    /// `TuiHost::render_entry_default(index, narrowed_w)` O(1) across streaming updates.
    narrow_block: std::cell::RefCell<Option<(u16, Option<CachedTranscriptBlock>)>>,
}

#[derive(Debug)]
pub(in crate::tui) struct CachedTranscriptLayout {
    pub(in crate::tui) blocks: Vec<CachedTranscriptBlock>,
    pub(in crate::tui) startup_height: usize,
    pub(in crate::tui) line_count: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TranscriptLayoutKey {
    width: u16,
    gutter: u16,
    appearance: TerminalAppearance,
    markdown_appearance: crate::markdown::Appearance,
    working_elapsed_width: usize,
    tools_expanded: bool,
    hide_thinking: bool,
    output_pad: u8,
    theme_revision: u64,
    overrides_revision: u64,
    hide_working: bool,
    extension_revision: u64,
    display_settings_hash: u64,
}

fn hash_display_settings(app: &App) -> u64 {
    let mut hasher = DefaultHasher::new();
    app.host.ui_settings.hidden_thinking_label.hash(&mut hasher);
    app.host.ui_settings.code_block_indent.hash(&mut hasher);
    app.host.ui_settings.mermaid_mode.as_str().hash(&mut hasher);
    app.host.ui_settings.show_images.hash(&mut hasher);
    app.host
        .ui_settings
        .presentation_density
        .as_str()
        .hash(&mut hasher);
    app.host
        .ui_settings
        .presentation_icon_set
        .as_str()
        .hash(&mut hasher);
    std::mem::discriminant(&app.host.ui_settings.quiet_startup).hash(&mut hasher);
    hasher.finish()
}

fn item_dynamic_stamp(
    app: &App,
    index: usize,
    item: &TranscriptItem,
    mw_entries: Option<&[pi_plugin::ratatui::TranscriptEntry]>,
    mw_env: Option<&pi_plugin::ratatui::TuiLayoutEnv<'_>>,
) -> u64 {
    let mut meta_hasher = DefaultHasher::new();
    let mut has_stamp = false;
    if let (Some(entries), Some(env)) = (mw_entries, mw_env)
        && let Some(mw_stamp) = app
            .host
            .tui_registry
            .item_dynamic_stamp(entries, index, env)
    {
        4u8.hash(&mut meta_hasher);
        mw_stamp.hash(&mut meta_hasher);
        has_stamp = true;
    }
    if let Some(doc) = app.host.extension_surface.transcript_presentation(index) {
        if doc.contains_spinner() {
            3u8.hash(&mut meta_hasher);
            app.viewport.animation_frame.hash(&mut meta_hasher);
            return meta_hasher.finish().max(1);
        }
        return if has_stamp {
            meta_hasher.finish().max(1)
        } else {
            0
        };
    }
    match item {
        TranscriptItem::Tool {
            id, name, state, ..
        } if app.host.presenters.has_tool_presenter(name)
            || app.host.tui_registry.has_tool_widget_renderers() =>
        {
            let item_running = matches!(state, ToolState::Pending | ToolState::Running);
            let uses_activities = app.host.presenters.tool_presenter_uses_activities(name)
                || pi_plugin::ActivityLookup::by_tool_call(&app.session.activities, id).is_some();
            if !item_running && !uses_activities {
                return if has_stamp {
                    meta_hasher.finish().max(1)
                } else {
                    0
                };
            }
            let spinning =
                item_running || (uses_activities && app.session.activities.has_spinning());
            1u8.hash(&mut meta_hasher);
            if uses_activities {
                app.session.activities.revision().hash(&mut meta_hasher);
            }
            if item_running {
                let elapsed_secs = app
                    .transcript
                    .tool_started_at
                    .get(id)
                    .map(|started| started.elapsed().as_secs())
                    .unwrap_or(0);
                elapsed_secs.hash(&mut meta_hasher);
            }
            if spinning {
                app.viewport.animation_frame.hash(&mut meta_hasher);
                if uses_activities {
                    app.session
                        .activities
                        .max_running_elapsed_secs()
                        .hash(&mut meta_hasher);
                }
            }
            meta_hasher.finish().max(1)
        }
        TranscriptItem::Custom {
            entry,
            message: true,
            ..
        } => {
            let custom_type = entry
                .get("customType")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            if !app
                .host
                .presenters
                .message_presenter_uses_activities(custom_type)
            {
                return if has_stamp {
                    meta_hasher.finish().max(1)
                } else {
                    0
                };
            }
            let spinning = app.session.activities.has_spinning();
            2u8.hash(&mut meta_hasher);
            app.session.activities.revision().hash(&mut meta_hasher);
            if spinning {
                app.viewport.animation_frame.hash(&mut meta_hasher);
                app.session
                    .activities
                    .max_running_elapsed_secs()
                    .hash(&mut meta_hasher);
            }
            meta_hasher.finish().max(1)
        }
        _ => {
            if has_stamp {
                meta_hasher.finish().max(1)
            } else {
                0
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::tui) struct TranscriptLayoutEntry {
    key: TranscriptLayoutKey,
    tui_revision: u64,
    transcript_generation: u64,
    transcript_meta_generation: u64,
    show_startup_header: bool,
    show_working_placeholder: bool,
    working_activity_stamp: u64,
    dynamic_indices: Vec<usize>,
    items: Vec<CachedTranscriptItemRender>,
    mw_entries: Vec<pi_plugin::ratatui::TranscriptEntry>,
    working_block: Option<CachedTranscriptBlock>,
    pub(in crate::tui) layout: Arc<CachedTranscriptLayout>,
}

#[derive(Debug, Default)]
pub(in crate::tui) struct TranscriptLayoutCache {
    pub(in crate::tui) entries: Vec<TranscriptLayoutEntry>,
}

fn render_transcript_block(
    app: &App,
    index: usize,
    item: &TranscriptItem,
    width: u16,
    appearance: TerminalAppearance,
    markdown_appearance: crate::markdown::Appearance,
    working_elapsed_seconds: u64,
) -> Option<CachedTranscriptBlock> {
    let ext_presentation = app.host.extension_surface.transcript_presentation(index);
    let rendered = ext_presentation
        .is_none()
        .then(|| app.host.extension_surface.transcript_lines(index))
        .flatten();
    let extension_index = rendered.as_ref().map(|_| index);
    if matches!(item, TranscriptItem::Custom { message: false, .. })
        && ext_presentation.is_none()
        && rendered.is_none()
    {
        return None;
    }
    if rendered.as_ref().is_some_and(Vec::is_empty) {
        return None;
    }
    if (app.host.extension_surface.hide_working() || composer_embeds_working(app))
        && ext_presentation.is_none()
        && rendered.is_none()
        && matches!(
            item,
            TranscriptItem::Assistant {
                text,
                thinking,
                segments,
                streaming: true,
                error: None,
            } if text.is_empty() && thinking.is_empty() && segments.is_empty()
        )
    {
        return None;
    }
    let theme = app.active_theme(appearance);
    let working = ext_presentation.is_none()
        && rendered.is_none()
        && matches!(
            item,
            TranscriptItem::Assistant {
                text,
                thinking,
                segments,
                streaming: true,
                ..
            } if text.is_empty() && thinking.is_empty() && segments.is_empty()
        );
    let is_prompt_boundary = matches!(
        item,
        TranscriptItem::User(_) | TranscriptItem::Assistant { .. }
    );
    let transcript_index = (index < app.transcript.items.len()).then_some(index);
    let (lines, links, images, tui_spots, content_height, background_spans, wrapped_row_starts) =
        if let Some(doc) = ext_presentation {
            let expand_hint = app.expand_key_hint();
            let rendered_item = crate::tui::presentation::render_presentation(
                doc,
                &crate::tui::presentation::PresentationRenderCtx {
                    pad: usize::from(app.host.ui_settings.output_pad),
                    width: usize::from(width.max(1)),
                    expand_hint: &expand_hint,
                    code_indent: &app.host.ui_settings.code_block_indent,
                    hyperlinks: crate::tui::terminal::supports_osc8_hyperlinks(),
                    mermaid_mode: app.host.ui_settings.mermaid_mode,
                    show_images: app.host.ui_settings.show_images,
                    animation_frame: app.viewport.animation_frame,
                    preferences: app.host.ui_settings.presentation_preferences(),
                    theme: &theme,
                },
            );
            if rendered_item.lines.is_empty() {
                return None;
            }
            let (content_height, mut spans, row_starts) =
                measure_wrapped_lines_detailed(&rendered_item.lines, width.max(1));
            if let Some(card_bg) = rendered_item.background {
                spans = vec![(0, content_height, card_bg)];
            }
            (
                Arc::new(rendered_item.lines),
                Arc::new(rendered_item.links),
                Arc::new(rendered_item.images),
                Arc::new(rendered_item.tui_spots),
                content_height,
                Arc::new(spans),
                row_starts.map(Arc::new),
            )
        } else if let Some(lines) = rendered {
            let (height, spans, row_starts) = measure_wrapped_lines_detailed(&lines, width.max(1));
            (
                Arc::new(lines),
                Arc::new(Vec::new()),
                Arc::new(Vec::new()),
                Arc::new(Vec::new()),
                height,
                Arc::new(spans),
                row_starts.map(Arc::new),
            )
        } else {
            let rendered_item = render_rich_transcript_item(
                app,
                index,
                item,
                width,
                appearance,
                markdown_appearance,
                &theme,
                working_elapsed_seconds,
            );
            if rendered_item.lines.is_empty() {
                return None;
            }
            let (content_height, mut spans, row_starts) =
                measure_wrapped_lines_detailed(&rendered_item.lines, width.max(1));
            if let Some(card_bg) = rendered_item.background {
                spans = vec![(0, content_height, card_bg)];
            }
            (
                Arc::new(rendered_item.lines),
                Arc::new(rendered_item.links),
                Arc::new(rendered_item.images),
                Arc::new(rendered_item.tui_spots),
                content_height,
                Arc::new(spans),
                row_starts.map(Arc::new),
            )
        };
    let height = content_height;
    Some(CachedTranscriptBlock {
        transcript_index,
        extension_index,
        tool_group_key: None,
        lines,
        links,
        images,
        tui_spots,
        is_prompt_boundary,
        working,
        start: 0,
        height,
        background_spans,
        wrapped_row_starts,
    })
}

fn assemble_transcript_layout(
    app: &App,
    width: u16,
    appearance: TerminalAppearance,
    startup_height: usize,
    items: &[CachedTranscriptItemRender],
    working_block: Option<&CachedTranscriptBlock>,
    mw_entries: Option<&[pi_plugin::ratatui::TranscriptEntry]>,
) -> Arc<CachedTranscriptLayout> {
    if app.host.tui_registry.has_transcript_middleware() {
        return assemble_transcript_layout_with_middleware(
            app,
            width,
            appearance,
            startup_height,
            items,
            working_block,
            mw_entries,
        );
    }
    let mut next_start = startup_height;
    let mut blocks = Vec::with_capacity(
        items
            .len()
            .saturating_add(usize::from(working_block.is_some())),
    );
    let push_positioned = |blocks: &mut Vec<CachedTranscriptBlock>,
                           next_start: &mut usize,
                           block: &CachedTranscriptBlock| {
        if *next_start > 0 {
            *next_start = next_start.saturating_add(1);
        }
        let mut positioned = block.clone();
        positioned.start = *next_start;
        *next_start = next_start.saturating_add(positioned.height);
        blocks.push(positioned);
    };
    for item in items {
        if let Some(Some(block)) = item.block.borrow().as_ref() {
            push_positioned(&mut blocks, &mut next_start, block);
        }
    }
    if let Some(working) = working_block {
        push_positioned(&mut blocks, &mut next_start, working);
    }
    let line_count = next_start.saturating_add(usize::from(next_start > 0));
    Arc::new(CachedTranscriptLayout {
        blocks,
        startup_height,
        line_count,
    })
}

fn cached_to_rendered_block(block: &CachedTranscriptBlock) -> pi_plugin::ratatui::RenderedBlock {
    let attachments = crate::tui::ratatui_host::HostBlockAttachments {
        links: Arc::clone(&block.links),
        images: Arc::clone(&block.images),
    };
    pi_plugin::ratatui::RenderedBlock {
        transcript_index: block.transcript_index,
        extension_index: block.extension_index,
        group_key: block.tool_group_key.clone(),
        lines: Arc::clone(&block.lines),
        spots: Arc::clone(&block.tui_spots),
        background_spans: Arc::clone(&block.background_spans),
        is_prompt_boundary: block.is_prompt_boundary,
        working: block.working,
        gap_before: None,
        host_attachments: Some(Arc::new(attachments)),
    }
}

fn assemble_transcript_layout_with_middleware(
    app: &App,
    width: u16,
    appearance: TerminalAppearance,
    startup_height: usize,
    items: &[CachedTranscriptItemRender],
    working_block: Option<&CachedTranscriptBlock>,
    precomputed_entries: Option<&[pi_plugin::ratatui::TranscriptEntry]>,
) -> Arc<CachedTranscriptLayout> {
    let theme = app.active_theme(appearance);
    let md_appearance = app.effective_markdown_appearance(appearance);
    let working_secs = app.working_elapsed_seconds();
    let owned_entries;
    let entries: &[pi_plugin::ratatui::TranscriptEntry] = match precomputed_entries {
        Some(slice) => slice,
        None => {
            owned_entries = crate::tui::ratatui_host::build_transcript_entries(app);
            &owned_entries
        }
    };
    let expand_hint = app.expand_key_hint();
    let env = crate::tui::ratatui_host::build_layout_env(
        app,
        usize::from(width),
        usize::from(app.host.ui_settings.output_pad),
        &expand_hint,
    );
    let entry_renderer =
        |index: usize, req_width: usize| -> Option<pi_plugin::ratatui::RenderedBlock> {
            let cached = items.get(index)?;
            let source = app.transcript.items.get(index)?;
            let req_u16 = u16::try_from(req_width.max(1)).unwrap_or(u16::MAX);
            if req_u16 == width {
                if let Some(opt_block) = cached.block.borrow().as_ref() {
                    return opt_block.as_ref().map(cached_to_rendered_block);
                }
                let rendered = render_transcript_block(
                    app,
                    index,
                    source,
                    width,
                    appearance,
                    md_appearance,
                    working_secs,
                );
                let out = rendered.as_ref().map(cached_to_rendered_block);
                *cached.block.borrow_mut() = Some(rendered);
                return out;
            }
            if let Some((cached_w, opt_block)) = cached.narrow_block.borrow().as_ref()
                && *cached_w == req_u16
            {
                return opt_block.as_ref().map(cached_to_rendered_block);
            }
            let rendered = render_transcript_block(
                app,
                index,
                source,
                req_u16,
                appearance,
                md_appearance,
                working_secs,
            );
            let out = rendered.as_ref().map(cached_to_rendered_block);
            *cached.narrow_block.borrow_mut() = Some((req_u16, rendered));
            out
        };
    let host = crate::tui::ratatui_host::CliTuiHost::new(
        app,
        &theme,
        appearance,
        md_appearance,
        Some(&entry_renderer),
    );
    let stock_next = |_entries: &[pi_plugin::ratatui::TranscriptEntry],
                      _env: &pi_plugin::ratatui::TuiLayoutEnv<'_>,
                      host: &dyn pi_plugin::ratatui::TuiHost| {
        let blocks = (0..items.len())
            .filter_map(|index| host.render_entry_default(index, usize::from(width)))
            .collect();
        pi_plugin::ratatui::TranscriptLayout {
            blocks,
            next_repaint_in_ms: None,
        }
    };
    let result = app
        .host
        .tui_registry
        .run_transcript_middleware(entries, &env, &host, &stock_next);
    app.host.tui_next_repaint_at.set(
        result
            .next_repaint_in_ms
            .map(|ms| std::time::Instant::now() + std::time::Duration::from_millis(ms)),
    );
    let mut next_start = startup_height;
    let mut blocks = Vec::with_capacity(
        result
            .blocks
            .len()
            .saturating_add(usize::from(working_block.is_some())),
    );
    for rb in result.blocks {
        let gap = rb.gap_before.unwrap_or(1);
        if next_start > 0 && gap > 0 {
            next_start = next_start.saturating_add(gap);
        }
        let (links, images) = crate::tui::ratatui_host::extract_attachments(&rb.host_attachments);
        let (height, measured_bgs, row_starts) =
            measure_wrapped_lines_detailed(&rb.lines, width.max(1));
        let background_spans = if rb.background_spans.is_empty() {
            Arc::new(measured_bgs)
        } else {
            rb.background_spans
        };
        let start = next_start;
        next_start = next_start.saturating_add(height);
        blocks.push(CachedTranscriptBlock {
            transcript_index: rb.transcript_index,
            extension_index: rb.extension_index,
            tool_group_key: rb.group_key,
            lines: rb.lines,
            links,
            images,
            tui_spots: rb.spots,
            is_prompt_boundary: rb.is_prompt_boundary,
            working: rb.working,
            start,
            height,
            background_spans,
            wrapped_row_starts: row_starts.map(Arc::new),
        });
    }
    if let Some(working) = working_block {
        if next_start > 0 {
            next_start = next_start.saturating_add(1);
        }
        let mut positioned = working.clone();
        positioned.start = next_start;
        next_start = next_start.saturating_add(positioned.height);
        blocks.push(positioned);
    }
    let line_count = next_start.saturating_add(usize::from(next_start > 0));
    Arc::new(CachedTranscriptLayout {
        blocks,
        startup_height,
        line_count,
    })
}

pub(in crate::tui) fn cached_transcript_layout(
    app: &App,
    width: u16,
    gutter: u16,
    appearance: TerminalAppearance,
) -> Arc<CachedTranscriptLayout> {
    let show_startup_header =
        app.transcript.show_startup_header && !app.host.extension_surface.has_header();
    let hide_transcript_working =
        app.host.extension_surface.hide_working() || composer_embeds_working(app);
    let show_working_placeholder = !hide_transcript_working
        && app.transcript.streaming_assistant.is_none()
        && !app.session.compacting
        && (app.transcript.working_started_at.is_some()
            || app.transcript.awaiting_assistant
            || app.status == "Working...");
    let appearance = app
        .host
        .theme_override
        .as_ref()
        .map_or(appearance, |theme| theme.appearance);
    let markdown_appearance = app.effective_markdown_appearance(appearance);
    let working_elapsed_seconds = app.working_elapsed_seconds();
    let tui_revision = {
        let mut h = DefaultHasher::new();
        app.host.transcript_ui_revision.hash(&mut h);
        app.host.tui_registry.transcript_revision().hash(&mut h);
        h.finish()
    };
    let transcript_generation = app.transcript.items.generation();
    let transcript_meta_generation = app.transcript.meta.generation();
    let key = TranscriptLayoutKey {
        width,
        gutter,
        appearance,
        markdown_appearance,
        working_elapsed_width: format_elapsed_compact(working_elapsed_seconds).len(),
        tools_expanded: app.transcript.tools_expanded,
        hide_thinking: app.transcript.hide_thinking_block,
        output_pad: app.host.ui_settings.output_pad,
        theme_revision: app.host.theme_revision,
        overrides_revision: app.transcript.overrides_revision,
        hide_working: hide_transcript_working,
        extension_revision: app.host.extension_surface.transcript_revision(),
        display_settings_hash: hash_display_settings(app),
    };
    let startup_height = if show_startup_header {
        usize::from(startup_header_height(app, width, gutter))
    } else {
        0
    };
    let working_activity_stamp = if show_working_placeholder {
        app.session.activities.revision()
    } else {
        0
    };
    let has_mw = app.host.tui_registry.has_transcript_middleware();
    let expand_hint = has_mw.then(|| app.expand_key_hint());
    let mw_env = expand_hint.as_deref().map(|hint| {
        crate::tui::ratatui_host::build_layout_env(
            app,
            usize::from(width),
            usize::from(app.host.ui_settings.output_pad),
            hint,
        )
    });
    {
        let mut cache = app.caches.transcript_layout.borrow_mut();
        if let Some(entry) = cache.entries.iter_mut().find(|entry| entry.key == key) {
            let mw_entries_ready = !has_mw || entry.mw_entries.len() == app.transcript.items.len();
            if entry.tui_revision == tui_revision
                && entry.transcript_generation == transcript_generation
                && entry.transcript_meta_generation == transcript_meta_generation
                && entry.show_startup_header == show_startup_header
                && entry.show_working_placeholder == show_working_placeholder
                && entry.working_activity_stamp == working_activity_stamp
                && entry.layout.startup_height == startup_height
                && entry.items.len() == app.transcript.items.len()
                && mw_entries_ready
                && entry.dynamic_indices.iter().all(|&index| {
                    let Some(current) = app.transcript.items.get(index) else {
                        return false;
                    };
                    entry.items[index].dynamic_stamp
                        == item_dynamic_stamp(
                            app,
                            index,
                            current,
                            has_mw.then_some(entry.mw_entries.as_slice()),
                            mw_env.as_ref(),
                        )
                })
            {
                return Arc::clone(&entry.layout);
            }
            let tui_rev_changed = entry.tui_revision != tui_revision;
            if entry.items.len() > app.transcript.items.len() {
                entry.items.truncate(app.transcript.items.len());
            }
            if has_mw {
                if entry.mw_entries.len() > app.transcript.items.len() {
                    entry.mw_entries.truncate(app.transcript.items.len());
                }
                for (index, current) in app.transcript.items.iter().enumerate() {
                    let item_version = app.transcript.items.version_at(index);
                    let meta_version = app.transcript.meta.version_at(index);
                    let needs_refresh = index >= entry.mw_entries.len()
                        || index >= entry.items.len()
                        || entry.items[index].item_version != item_version
                        || entry.items[index].meta_version != meta_version
                        || matches!(
                            current,
                            TranscriptItem::Tool {
                                state: ToolState::Pending | ToolState::Running,
                                ..
                            }
                        );
                    if needs_refresh
                        && let Some(projected) =
                            crate::tui::ratatui_host::build_single_transcript_entry(app, index)
                    {
                        if index < entry.mw_entries.len() {
                            entry.mw_entries[index] = projected;
                        } else {
                            entry.mw_entries.push(projected);
                        }
                    }
                }
            } else {
                entry.mw_entries.clear();
            }
            let mw_slice = has_mw.then_some(entry.mw_entries.as_slice());
            entry.dynamic_indices.clear();
            for (index, current) in app.transcript.items.iter().enumerate() {
                let item_version = app.transcript.items.version_at(index);
                let meta_version = app.transcript.meta.version_at(index);
                let stamp = item_dynamic_stamp(app, index, current, mw_slice, mw_env.as_ref());
                if stamp != 0
                    || matches!(
                        current,
                        TranscriptItem::Tool {
                            state: ToolState::Pending | ToolState::Running,
                            ..
                        }
                    )
                {
                    entry.dynamic_indices.push(index);
                }
                if index < entry.items.len() {
                    let item_dirty = entry.items[index].item_version != item_version
                        || entry.items[index].meta_version != meta_version
                        || entry.items[index].dynamic_stamp != stamp
                        || tui_rev_changed;
                    if item_dirty {
                        if has_mw {
                            *entry.items[index].block.borrow_mut() = None;
                        } else {
                            let block = render_transcript_block(
                                app,
                                index,
                                current,
                                width,
                                appearance,
                                markdown_appearance,
                                working_elapsed_seconds,
                            );
                            *entry.items[index].block.borrow_mut() = Some(block);
                        }
                        entry.items[index].item_version = item_version;
                        entry.items[index].meta_version = meta_version;
                        entry.items[index].dynamic_stamp = stamp;
                        *entry.items[index].narrow_block.borrow_mut() = None;
                    }
                } else {
                    let block = if has_mw {
                        None
                    } else {
                        Some(render_transcript_block(
                            app,
                            index,
                            current,
                            width,
                            appearance,
                            markdown_appearance,
                            working_elapsed_seconds,
                        ))
                    };
                    entry.items.push(CachedTranscriptItemRender {
                        item_version,
                        meta_version,
                        dynamic_stamp: stamp,
                        block: std::cell::RefCell::new(block),
                        narrow_block: std::cell::RefCell::new(None),
                    });
                }
            }
            entry.working_block = show_working_placeholder
                .then(|| {
                    let placeholder = TranscriptItem::Assistant {
                        thinking: String::new(),
                        text: String::new(),
                        segments: Vec::new(),
                        streaming: true,
                        error: None,
                    };
                    render_transcript_block(
                        app,
                        app.transcript.items.len(),
                        &placeholder,
                        width,
                        appearance,
                        markdown_appearance,
                        working_elapsed_seconds,
                    )
                })
                .flatten();
            entry.tui_revision = tui_revision;
            entry.transcript_generation = transcript_generation;
            entry.transcript_meta_generation = transcript_meta_generation;
            entry.show_startup_header = show_startup_header;
            entry.show_working_placeholder = show_working_placeholder;
            entry.working_activity_stamp = working_activity_stamp;
            entry.layout = assemble_transcript_layout(
                app,
                width,
                appearance,
                startup_height,
                &entry.items,
                entry.working_block.as_ref(),
                has_mw.then_some(entry.mw_entries.as_slice()),
            );
            return Arc::clone(&entry.layout);
        }
    }

    let mw_entries = if has_mw {
        crate::tui::ratatui_host::build_transcript_entries(app)
    } else {
        Vec::new()
    };
    let mw_slice = has_mw.then_some(mw_entries.as_slice());
    let mut items = Vec::with_capacity(app.transcript.items.len());
    let mut dynamic_indices = Vec::new();
    for (index, current) in app.transcript.items.iter().enumerate() {
        let item_version = app.transcript.items.version_at(index);
        let meta_version = app.transcript.meta.version_at(index);
        let stamp = item_dynamic_stamp(app, index, current, mw_slice, mw_env.as_ref());
        if stamp != 0
            || matches!(
                current,
                TranscriptItem::Tool {
                    state: ToolState::Pending | ToolState::Running,
                    ..
                }
            )
        {
            dynamic_indices.push(index);
        }
        let block = if has_mw {
            None
        } else {
            Some(render_transcript_block(
                app,
                index,
                current,
                width,
                appearance,
                markdown_appearance,
                working_elapsed_seconds,
            ))
        };
        items.push(CachedTranscriptItemRender {
            item_version,
            meta_version,
            dynamic_stamp: stamp,
            block: std::cell::RefCell::new(block),
            narrow_block: std::cell::RefCell::new(None),
        });
    }
    let working_block = show_working_placeholder
        .then(|| {
            let placeholder = TranscriptItem::Assistant {
                thinking: String::new(),
                text: String::new(),
                segments: Vec::new(),
                streaming: true,
                error: None,
            };
            render_transcript_block(
                app,
                app.transcript.items.len(),
                &placeholder,
                width,
                appearance,
                markdown_appearance,
                working_elapsed_seconds,
            )
        })
        .flatten();
    let layout = assemble_transcript_layout(
        app,
        width,
        appearance,
        startup_height,
        &items,
        working_block.as_ref(),
        mw_slice,
    );
    let mut cache = app.caches.transcript_layout.borrow_mut();
    if cache.entries.len() >= 8 {
        cache.entries.remove(0);
    }
    cache.entries.push(TranscriptLayoutEntry {
        key,
        tui_revision,
        transcript_generation,
        transcript_meta_generation,
        show_startup_header,
        show_working_placeholder,
        working_activity_stamp,
        dynamic_indices,
        items,
        mw_entries,
        working_block,
        layout: Arc::clone(&layout),
    });
    layout
}

pub(in crate::tui) fn desired_transcript_height(app: &App, width: u16, gutter: u16) -> u16 {
    let height =
        cached_transcript_layout(app, width, gutter, app.effective_appearance()).line_count;
    u16::try_from(height).unwrap_or(u16::MAX)
}

fn line_fits_single_row(line: &Line<'_>, max_width: usize) -> bool {
    let mut total = 0usize;
    for span in &line.spans {
        let text = span.content.as_ref();
        if text.is_ascii() {
            if text.bytes().any(|b| b < 0x20) {
                return false;
            }
            total += text.len();
        } else {
            if text.chars().any(char::is_control) {
                return false;
            }
            total += unicode_width::UnicodeWidthStr::width(text);
        }
        if total > max_width {
            return false;
        }
    }
    true
}

pub(in crate::tui) fn measure_wrapped_lines_and_backgrounds(
    lines: &[Line<'_>],
    width: u16,
) -> (usize, Vec<(usize, usize, Color)>) {
    let (height, ranges, _) = measure_wrapped_lines_detailed(lines, width);
    (height, ranges)
}

pub(in crate::tui) type BackgroundSpan = (usize, usize, Color);
type MeasuredWrappedLines = (usize, Vec<BackgroundSpan>, Option<Vec<usize>>);

fn measure_wrapped_lines_detailed(lines: &[Line<'_>], width: u16) -> MeasuredWrappedLines {
    let width = width.max(1);
    let max_width = usize::from(width);
    if lines
        .iter()
        .all(|line| line_fits_single_row(line, max_width))
    {
        let mut ranges: Vec<(usize, usize, Color)> = Vec::new();
        for (row, line) in lines.iter().enumerate() {
            if let Some(bg) = line.style.bg {
                let end = row + 1;
                if let Some((_, previous_end, prev_bg)) = ranges.last_mut()
                    && *previous_end == row
                    && *prev_bg == bg
                {
                    *previous_end = end;
                } else {
                    ranges.push((row, end, bg));
                }
            }
        }
        return (lines.len().max(1), ranges, None);
    }
    let mut ranges: Vec<(usize, usize, Color)> = Vec::new();
    let mut row_starts = Vec::with_capacity(lines.len());
    let mut row = 0usize;
    for line in lines {
        row_starts.push(row);
        let height = if line_fits_single_row(line, max_width) {
            1
        } else {
            Paragraph::new(line.clone())
                .wrap(Wrap { trim: false })
                .line_count(width)
                .max(1)
        };
        let end = row.saturating_add(height);
        if let Some(bg) = line.style.bg {
            if let Some((_, previous_end, prev_bg)) = ranges.last_mut()
                && *previous_end == row
                && *prev_bg == bg
            {
                *previous_end = end;
            } else {
                ranges.push((row, end, bg));
            }
        }
        row = end;
    }
    (row.max(1), ranges, Some(row_starts))
}
