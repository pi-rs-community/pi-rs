//! Self-contained Ratatui parity test suite for `pi-plugin-tidy` against a mock [`TuiHost`]
//! and [`Buffer`].

use pi_tui_sdk::TuiFrozenRegistriesExt;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use pi_contract::{
    ActivityId, ActivityLookup, ActivitySnapshot, ActivityStatus, Environment, Plugin,
    PrepareContext, PresentationDensity, PresentationIconSet, RegistriesBuilder,
};
use pi_core::{PluginId, TextPhase, ToolCallId};
use pi_tui_sdk::buffer::Buffer;
use pi_tui_sdk::layout::Rect;
use pi_tui_sdk::text::{Line, Span};
use pi_tui_sdk::{
    DefaultTuiTheme, DiffRenderRequest, MarkdownContext, MarkdownOpts, RenderedBlock, RenderedView,
    SharedToolArgs, ThemeToken, TranscriptAssistantSegment, TranscriptEntry, TranscriptEntryKind,
    TranscriptEntryMeta, TranscriptLayout, TranscriptRunOutcome, TranscriptRunSummary,
    TranscriptShellState, TranscriptToolState, TuiCopyRange, TuiEffect, TuiHost, TuiKeyCode,
    TuiKeyEvent, TuiLayoutEnv, TuiLifecycleEvent, TuiOverlay, TuiOverlayLauncher, TuiOverlayUpdate,
    TuiRegistry, TuiRegistryBuilder, TuiSpotEvent, TuiTheme,
};
use serde_json::json;

use crate::TidyPlugin;
use crate::config::{
    TidyAlign, TidyCollapseTurns, TidyConfig, TidyConfigPatch, TidyHeaderStyle, TidyStyle,
    TidySurfaceStyle,
};
use crate::tui::chrome::{ACTION_COPY_CHIP, ACTION_GROUP_HEADER, ACTION_NESTED_FOLD_ROW};
use crate::tui::settings_overlay::TidySettingsOverlay;

struct TestActivities(Vec<ActivitySnapshot>);

impl ActivityLookup for TestActivities {
    fn get(&self, id: &ActivityId) -> Option<&ActivitySnapshot> {
        self.0.iter().find(|a| &a.id == id)
    }

    fn by_tool_call(&self, tool_call_id: &ToolCallId) -> Option<&ActivitySnapshot> {
        self.0
            .iter()
            .find(|a| a.linked_tool_call_id.as_ref() == Some(tool_call_id))
    }

    fn all(&self) -> Vec<&ActivitySnapshot> {
        self.0.iter().collect()
    }
}

struct MockHost {
    theme: DefaultTuiTheme,
    registry: Arc<TuiRegistry>,
    entries: Vec<TranscriptEntry>,
    env_ref: Environment,
    now_ms: i64,
    is_running: bool,
    width: usize,
    pad: usize,
    icon_set: PresentationIconSet,
    expanded_tool_max_lines: Option<usize>,
    scroll_offsets: HashMap<u64, usize>,
    activities: TestActivities,
}

impl MockHost {
    fn new(registry: Arc<TuiRegistry>, entries: Vec<TranscriptEntry>) -> Self {
        Self {
            theme: DefaultTuiTheme::default(),
            registry,
            entries,
            env_ref: Environment::builder()
                .metadata("cwd", &"/workspace")
                .expect("cwd metadata")
                .build(),
            now_ms: 1_700_000_000_000,
            is_running: false,
            width: 80,
            pad: 1,
            icon_set: PresentationIconSet::Unicode,
            expanded_tool_max_lines: None,
            scroll_offsets: HashMap::new(),
            activities: TestActivities(Vec::new()),
        }
    }

    fn layout_env(&self) -> TuiLayoutEnv<'_> {
        TuiLayoutEnv {
            width: self.width,
            pad: self.pad,
            tools_expanded: false,
            hide_thinking: false,
            is_running: self.is_running,
            animation_frame: 0,
            now_ms: self.now_ms,
            activities: &self.activities,
            density: PresentationDensity::Comfortable,
            icon_set: self.icon_set,
            active_provider: "anthropic",
            active_model: "claude-sonnet-4",
            expand_hint: "ctrl+o",
            code_block_indent: "  ",
            hyperlinks: false,
            show_images: false,
            expanded_tool_max_lines: self.expanded_tool_max_lines,
            metrics: Default::default(),
            env: &self.env_ref,
        }
    }

    fn run_layout(&self) -> TranscriptLayout {
        let env = self.layout_env();
        let stock = |entries: &[TranscriptEntry], _env: &TuiLayoutEnv<'_>, host: &dyn TuiHost| {
            let blocks = entries
                .iter()
                .filter_map(|e| host.render_entry_default(e.index, self.width))
                .collect();
            TranscriptLayout {
                blocks,
                next_repaint_in_ms: None,
            }
        };
        self.registry
            .run_transcript_middleware(&self.entries, &env, self, &stock)
    }
}

impl TuiHost for MockHost {
    fn scroll_offset(&self, key: u64) -> usize {
        self.scroll_offsets.get(&key).copied().unwrap_or(0)
    }

    fn theme(&self) -> &dyn TuiTheme {
        &self.theme
    }

    fn render_entry_default(&self, index: usize, width: usize) -> Option<RenderedBlock> {
        let entry = self.entries.get(index)?;
        let env = self.layout_env();
        match &entry.kind {
            TranscriptEntryKind::Tool { name, expanded, .. } => {
                let stock = |e: &TranscriptEntry,
                             _w: usize,
                             _exp: bool,
                             _unframed: bool,
                             _env: &TuiLayoutEnv<'_>,
                             _host: &dyn TuiHost| {
                    let TranscriptEntryKind::Tool { name, output, .. } = &e.kind else {
                        return None;
                    };
                    let mut lines = vec![Line::from(format!("stock:{name}"))];
                    if let Some(out) = output {
                        lines.push(Line::from(out.to_string()));
                    }
                    Some(RenderedView::from_lines(lines))
                };
                let view = self
                    .registry
                    .render_tool_widget(entry, name, width, *expanded, false, &env, self, &stock)?;
                Some(RenderedBlock::from_view(Some(index), view))
            }
            TranscriptEntryKind::Custom {
                fallback,
                is_message: true,
                ..
            } => {
                let stock = |_e: &TranscriptEntry,
                             _w: usize,
                             _env: &TuiLayoutEnv<'_>,
                             _host: &dyn TuiHost| {
                    Some(RenderedView::from_lines(vec![Line::from(
                        fallback.to_string(),
                    )]))
                };
                let view = self
                    .registry
                    .render_message_widget(entry, width, &env, self, &stock)?;
                Some(RenderedBlock::from_view(Some(index), view))
            }
            TranscriptEntryKind::User { text } | TranscriptEntryKind::Notice { text } => {
                Some(RenderedBlock::from_view(
                    Some(index),
                    RenderedView::from_lines(vec![Line::from(text.to_string())]),
                ))
            }
            TranscriptEntryKind::Assistant { text, .. } => Some(RenderedBlock::from_view(
                Some(index),
                RenderedView::from_lines(vec![Line::from(text.to_string())]),
            )),
            _ => None,
        }
    }

    fn render_tool_body(
        &self,
        index: usize,
        width: usize,
        expanded: bool,
        unframed: bool,
    ) -> Option<RenderedView> {
        let entry = self.entries.get(index)?;
        let TranscriptEntryKind::Tool { name, .. } = &entry.kind else {
            return None;
        };
        let env = self.layout_env();
        let stock = |e: &TranscriptEntry,
                     _w: usize,
                     _exp: bool,
                     _unframed: bool,
                     _env: &TuiLayoutEnv<'_>,
                     _host: &dyn TuiHost| {
            let TranscriptEntryKind::Tool { name, output, .. } = &e.kind else {
                return None;
            };
            let mut lines = vec![Line::from(format!("stock:{name}"))];
            if let Some(out) = output {
                lines.push(Line::from(out.to_string()));
            }
            Some(RenderedView::from_lines(lines))
        };
        self.registry
            .render_tool_widget(entry, name, width, expanded, unframed, &env, self, &stock)
    }

    fn render_markdown(&self, source: &str, opts: MarkdownOpts<'_>) -> RenderedView {
        let mut owned = None;
        let ctx_base = MarkdownContext {
            width: opts.width,
            code_block_indent: opts.code_block_indent,
            chip_prefix: opts.chip_prefix.unwrap_or("md"),
            block_index: 0,
            nested: false,
            theme: &self.theme,
        };
        if opts.run_middleware
            && let Some(rewritten) = self.registry.preprocess_markdown(source, &ctx_base)
        {
            owned = Some(rewritten);
        }
        let text = owned.as_deref().unwrap_or(source);
        let style = opts
            .default_style
            .unwrap_or_else(|| self.theme.fg(ThemeToken::Text));
        let mut lines = Vec::new();
        let mut spots = Vec::new();
        let mut mock_links: Vec<MockLink> = Vec::new();
        let mut in_fence: Option<(String, Vec<String>)> = None;
        let mut code_idx = 0usize;
        let mut quote_idx = 0usize;

        for raw in text.split('\n') {
            if let Some((lang, mut body)) = in_fence.take() {
                if raw.trim_start().starts_with("```") {
                    let code = body.join("\n");
                    let ctx = MarkdownContext {
                        block_index: code_idx,
                        ..ctx_base
                    };
                    code_idx += 1;
                    if opts.run_middleware
                        && let Some(view) = self
                            .registry
                            .render_markdown_code_block(&lang, &code, &ctx, self)
                    {
                        let base = lines.len();
                        for mut s in view.spots {
                            s.line += base;
                            spots.push(s);
                        }
                        lines.extend(view.lines);
                    } else {
                        lines.push(Line::from(format!("```{lang}")));
                        for l in code.lines() {
                            lines.push(Line::from(l.to_string()));
                        }
                        lines.push(Line::from("```"));
                    }
                } else {
                    body.push(raw.to_string());
                    in_fence = Some((lang, body));
                }
                continue;
            }
            if let Some(rest) = raw.trim_start().strip_prefix("```") {
                in_fence = Some((rest.trim().to_string(), Vec::new()));
                continue;
            }
            if let Some(q) = raw.strip_prefix("> ") {
                let ctx = MarkdownContext {
                    block_index: quote_idx,
                    ..ctx_base
                };
                quote_idx += 1;
                let base_view = RenderedView::from_lines(vec![Line::from(vec![
                    Span::styled("│ ", self.theme.fg(ThemeToken::MdQuoteBorder)),
                    Span::styled(q.to_string(), self.theme.fg(ThemeToken::MdQuote)),
                ])]);
                let decorated = if opts.run_middleware {
                    self.registry
                        .decorate_markdown_blockquote(raw, base_view, &ctx, self)
                } else {
                    base_view
                };
                let base = lines.len();
                for mut s in decorated.spots {
                    s.line += base;
                    spots.push(s);
                }
                lines.extend(decorated.lines);
                continue;
            }
            let (plain_row, row_links) = parse_mock_markdown_links(raw, lines.len());
            let spans = if opts.run_middleware && row_links.is_empty() {
                self.registry
                    .transform_markdown_inline(vec![Span::styled(plain_row, style)], &ctx_base)
            } else {
                vec![Span::styled(plain_row, style)]
            };
            lines.push(Line::from(spans));
            mock_links.extend(row_links);
        }
        if opts.padding_x > 0 {
            let pad = " ".repeat(opts.padding_x);
            for line in &mut lines {
                line.spans.insert(0, Span::raw(pad.clone()));
            }
            for s in &mut spots {
                s.col_start += opts.padding_x;
                s.col_end += opts.padding_x;
            }
            for link in &mut mock_links {
                link.col_start += opts.padding_x;
                link.col_end += opts.padding_x;
            }
        }
        let host_attachments: Option<Arc<dyn std::any::Any + Send + Sync>> =
            (!mock_links.is_empty()).then(|| Arc::new(MockAttachments { links: mock_links }) as _);
        RenderedView {
            lines,
            spots,
            scroll_regions: Vec::new(),
            background_spans: Vec::new(),
            host_attachments,
        }
    }

    fn transform_attachments(
        &self,
        attachments: Option<Arc<dyn std::any::Any + Send + Sync>>,
        transform: pi_tui_sdk::AttachmentTransform,
    ) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        let any = attachments?;
        let mock = any.downcast_ref::<MockAttachments>()?;
        let mut out = Vec::new();
        for link in &mock.links {
            if link.line < transform.skip_rows {
                continue;
            }
            let rel_line = link.line - transform.skip_rows;
            if transform.max_rows.is_some_and(|max| rel_line >= max) {
                continue;
            }
            let col_start = link.col_start;
            let mut col_end = link.col_end;
            if let Some(max_cols) = transform.max_cols {
                if col_start >= max_cols {
                    continue;
                }
                col_end = col_end.min(max_cols);
            }
            if col_end <= col_start {
                continue;
            }
            out.push(MockLink {
                line: rel_line + transform.row_offset,
                col_start: col_start + transform.col_offset,
                col_end: col_end + transform.col_offset,
                url: link.url.clone(),
            });
        }
        (!out.is_empty()).then(|| Arc::new(MockAttachments { links: out }) as _)
    }

    fn merge_attachments(
        &self,
        attachments: Vec<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        let mut out = Vec::new();
        for any in attachments {
            if let Some(mock) = any.downcast_ref::<MockAttachments>() {
                out.extend(mock.links.iter().cloned());
            }
        }
        (!out.is_empty()).then(|| Arc::new(MockAttachments { links: out }) as _)
    }

    fn render_diff(&self, req: DiffRenderRequest<'_>) -> Option<Vec<Line<'static>>> {
        let mut out: Vec<Line<'static>> = req
            .diff
            .lines()
            .map(|l| {
                Line::from(Span::raw(if req.split {
                    format!("SPLIT|{l}")
                } else {
                    l.to_string()
                }))
            })
            .collect();
        if let Some(max) = req.max_lines
            && max > 0
            && out.len() > max
        {
            out.truncate(max);
        }
        Some(out)
    }

    fn highlight_code(&self, _lang: &str, source: &str) -> Vec<Line<'static>> {
        source
            .split('\n')
            .map(|l| {
                Line::from(Span::styled(
                    l.to_string(),
                    self.theme.fg(ThemeToken::MdCodeBlock),
                ))
            })
            .collect()
    }

    fn render_latex(&self, source: &str, _render_math: bool, _width: usize) -> Vec<Line<'static>> {
        source
            .lines()
            .map(|l| Line::from(format!("TEX:{l}")))
            .collect()
    }
}

fn build_tidy_registry(config: TidyConfig) -> (TidyPlugin, Arc<TuiRegistry>) {
    let plugin = TidyPlugin::new(config);
    let mut tui_builder = TuiRegistryBuilder::new();
    tui_builder
        .register_plugin(
            PluginId::new("tidy"),
            &plugin,
            TuiOverlayLauncher::unavailable(),
        )
        .unwrap();
    let mut regs = RegistriesBuilder::new();
    tui_builder.install_into(&mut regs);
    let frozen = regs.freeze();
    (plugin, frozen.tui_registry())
}

fn layout_text(layout: &TranscriptLayout) -> String {
    layout
        .blocks
        .iter()
        .flat_map(|b| b.lines.iter().map(Line::to_string))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn tidy_tool_renderer_wraps_builtin_mcp_and_nested_calls_with_collapsible_sections() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        group_tools: false,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("c-bash"),
                name: "bash".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"command": "cargo test"}))),
                output: Some("ok\n".into()),
                render_result: Some(Arc::new(json!({"durationMs": 250.0}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("c-code"),
                name: "codemode".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(
                    json!({"code": "const x = 1;\nreturn x;"}),
                )),
                output: Some("done".into()),
                render_result: Some(Arc::new(json!({
                    "content": [{"type": "text", "text": "done"}],
                    "details": {
                        "calls": [
                            {"id": "n1", "name": "read", "status": "ok", "durationMs": 5.0, "args": {"path": "src/lib.rs"}}
                        ]
                    }
                }))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let layout = host.run_layout();
    let text = layout_text(&layout);
    assert!(text.contains("╭─"), "{text}");
    assert!(text.contains("bash"), "{text}");
    assert!(text.contains("250ms"), "{text}");
    assert!(text.contains("codemode"), "{text}");
    assert!(text.contains("script"), "{text}");
    assert!(
        !text.contains("const x = 1;"),
        "script starts collapsed:\n{text}"
    );

    // Click the nested `script` fold spot to expand the script body.
    let script_spot = layout
        .blocks
        .iter()
        .flat_map(|b| b.spots.iter())
        .find(|s| s.action_id == ACTION_NESTED_FOLD_ROW && s.payload.ends_with("\nscript"))
        .expect("script fold spot")
        .clone();
    let env = host.layout_env();
    let eff = reg.dispatch_spot_event(&script_spot, TuiSpotEvent::Click, &host.entries, &env);
    assert_eq!(eff, TuiEffect::Handled);

    let after = layout_text(&host.run_layout());
    assert!(after.contains("const x = 1;"), "script expanded:\n{after}");
}

#[test]
fn tidy_user_message_hugs_aligns_copy_chip_and_skill_unifies() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        user_message_align: TidyAlign::Right,
        user_message_fill: false,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "hello".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_700_000_000_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::SkillInvocation {
                name: "review".into(),
                content: "Review body".into(),
            },
            meta: TranscriptEntryMeta {
                skill_has_trailing_user: true,
                expanded: false,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "check diff".into(),
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let layout = host.run_layout();
    // Trailing user message was adopted into SkillInvocation -> 2 blocks total, not 3.
    assert_eq!(layout.blocks.len(), 2);
    let text = layout_text(&layout);
    assert!(text.contains("/skill:review ▸"), "{text}");
    assert!(text.contains("check diff"), "{text}");
    assert!(!text.contains("Review body"), "{text}");

    // Clicking the user copy chip returns CopyToClipboard and flashes copied state.
    let copy_spot = layout.blocks[0]
        .spots
        .iter()
        .find(|s| s.action_id == ACTION_COPY_CHIP)
        .expect("user copy chip")
        .clone();
    let env = host.layout_env();
    let eff = reg.dispatch_spot_event(&copy_spot, TuiSpotEvent::Click, &host.entries, &env);
    assert!(matches!(
        eff,
        TuiEffect::CopyToClipboard { ref text, .. } if text == "hello"
    ));
    let after = host.run_layout();
    assert!(
        after.next_repaint_in_ms.is_some(),
        "copied flash schedules repaint timer"
    );
}

#[test]
fn tidy_dedupes_repeated_errors_and_frames_shell_and_summaries() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice {
                text: "Error: 429 rate limited".into(),
            },
            meta: TranscriptEntryMeta {
                is_error: true,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice {
                text: "Error: 429 rate limited".into(),
            },
            meta: TranscriptEntryMeta {
                is_error: true,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Shell {
                command: "echo hi".into(),
                output: "hi\n".into(),
                excluded_from_context: false,
                state: TranscriptShellState::Finished {
                    exit_code: Some(0),
                    cancelled: false,
                    timed_out: false,
                    truncated: false,
                },
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::CompactionSummary {
                tokens_before: 12000,
                summary: "Compacted history".into(),
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let text = layout_text(&host.run_layout());
    assert!(text.contains("error ×2"), "{text}");
    assert!(text.contains("! echo hi"), "{text}");
    assert!(text.contains("[compaction]"), "{text}");
    assert!(text.contains("12,000 tokens"), "{text}");
}

#[test]
fn tidy_tool_groups_three_levels_running_delay_and_pinned_joints() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::Off,
        group_tools: true,
        group_open: false,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t1"),
                name: "read".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"path": "a.rs"}))),
                output: Some("line1\nline2\n".into()),
                render_result: Some(Arc::new(json!({"durationMs": 120.0}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t2"),
                name: "bash".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"command": "sleep 2"}))),
                output: None,
                render_result: None,
                state: TranscriptToolState::Running,
                started_elapsed_ms: Some(250),
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let mut host = MockHost::new(Arc::clone(&reg), entries);
    host.is_running = true;

    // Level 0 folded: running < 1000ms hides running row and requests ~750ms repaint.
    let l0 = host.run_layout();
    let l0_text = layout_text(&l0);
    assert!(l0_text.contains("▸ 2 calls"), "{l0_text}");
    assert!(
        !l0_text.contains("sleep 2"),
        "running < 1000ms stays hidden:\n{l0_text}"
    );
    assert!(
        l0.next_repaint_in_ms.is_some_and(|ms| ms <= 750),
        "expected reveal timer <= 750ms, got {:?}",
        l0.next_repaint_in_ms
    );

    // Click group header -> Level 1 open.
    let header_spot = l0.blocks[0]
        .spots
        .iter()
        .find(|s| s.action_id == ACTION_GROUP_HEADER)
        .expect("group header spot")
        .clone();
    let env = host.layout_env();
    reg.dispatch_spot_event(&header_spot, TuiSpotEvent::Click, &host.entries, &env);
    let l1_text = layout_text(&host.run_layout());
    assert!(l1_text.contains("▾ 2 calls"), "{l1_text}");
    assert!(l1_text.contains("a.rs"), "{l1_text}");
    assert!(l1_text.contains("sleep 2"), "{l1_text}");
}

#[test]
fn tidy_turns_fold_persist_open_rail_and_frame_final_reply_with_transforms() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        message_header_style: TidyHeaderStyle::Split,
        reply_metrics: true,
        hex_swatches: true,
        code_blocks: true,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "Explain #ff00aa".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                entry_id: Some("entry-u1".into()),
                run_id: Some("run-1".into()),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "".into(),
                thinking: "checking file".into(),
                segments: vec![TranscriptAssistantSegment::Thinking("checking file".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(2_000),
                has_tool_calls: true,
                entry_id: Some("entry-a1".into()),
                run_id: Some("run-1".into()),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("tool-1"),
                name: "read".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"path": "a.rs"}))),
                output: Some("fn a() {}".into()),
                render_result: Some(Arc::new(json!({"durationMs": 500.0}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(3_000),
                duration_ms: Some(500),
                entry_id: Some("entry-t1".into()),
                run_id: Some("run-1".into()),
                tool_started_at_ms: Some(2_500),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Color #ff00aa\n> Quoted line\n```rs\nlet x = 1;\n```".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text(
                    "Color #ff00aa\n> Quoted line\n```rs\nlet x = 1;\n```".into(),
                )],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(5_000),
                provider: Some("anthropic".into()),
                model: Some("claude-sonnet-4".into()),
                duration_ms: Some(1_000),
                output_tokens: Some(100),
                entry_id: Some("entry-a2".into()),
                run_id: Some("run-1".into()),
                text_phase: Some(TextPhase::FinalAnswer),
                ..Default::default()
            },
        },
    ];

    // Simulate live turn start & settle backed by a durable `TranscriptRunSummary` (no custom entry persistence).
    let settled_run = TranscriptRunSummary {
        run_id: "run-1".into(),
        started_at_ms: 1_000,
        finished_at_ms: Some(6_000),
        outcome: TranscriptRunOutcome::Completed,
        entry_ids: vec![
            "entry-u1".into(),
            "entry-a1".into(),
            "entry-t1".into(),
            "entry-a2".into(),
        ],
        tool_start_times: BTreeMap::from([("tool-1".into(), 2_500)]),
    };
    reg.dispatch_tui_event(
        TuiLifecycleEvent::Agent(&pi_core::AgentEvent::TurnStart),
        1_000,
    );
    let effects = reg.dispatch_tui_event(
        TuiLifecycleEvent::AgentSettled {
            aborted: false,
            run_id: Some("run-1"),
            run: Some(&settled_run),
            entries: &entries,
        },
        6_000,
    );
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, TuiEffect::PersistCustomEntry { .. })),
        "tidy should rely on durable session runs instead of persisting custom turn entries: {effects:?}"
    );

    let host = MockHost::new(Arc::clone(&reg), entries);
    let layout = host.run_layout();
    let folded_text = layout_text(&layout);
    assert!(folded_text.contains("▸ took 5s"), "{folded_text}");
    assert!(folded_text.contains("● #ff00aa"), "{folded_text}");
    assert!(folded_text.contains("claude-sonnet-4"), "{folded_text}");
    assert!(folded_text.contains("100 tok/s"), "{folded_text}");
    assert!(
        folded_text.contains(&format!("╭─ rs {}", crate::icons::COPY_CHIP)),
        "{folded_text}"
    );
    assert!(folded_text.contains("│ let x = 1;"), "{folded_text}");
    assert!(folded_text.contains("╰─"), "{folded_text}");
    // Code blocks stay detached inside the closed reply frame (never welded into outer borders).
    assert!(!folded_text.contains("├─"), "{folded_text}");
    assert!(!folded_text.contains("─┤"), "{folded_text}");
    // Blockquote copy chip stays off the outer left border and sits cleanly after the quote text.
    assert!(
        !folded_text.contains(&format!("│{}", crate::icons::COPY_CHIP)),
        "{folded_text}"
    );
    assert!(
        folded_text.contains(&format!("│ Quoted line {}", crate::icons::COPY_CHIP)),
        "{folded_text}"
    );

    // Every line in the closed reply frame keeps equal outer width, unbroken `│ ... │` side walls,
    // muted inner code-block brackets, and accurately positioned copy-chip spots.
    let reply_block = layout.blocks.last().expect("final reply block");
    let frame_widths: Vec<usize> = reply_block
        .lines
        .iter()
        .map(crate::tui::chrome::line_width)
        .collect();
    assert!(
        frame_widths.iter().all(|&w| w == frame_widths[0]),
        "all closed-frame rows must share the same outer width: {frame_widths:?}\n{folded_text}"
    );
    for line in reply_block
        .lines
        .iter()
        .skip(1)
        .take(reply_block.lines.len().saturating_sub(2))
    {
        let plain: String = line.spans.iter().map(|s| s.content.as_ref()).collect();
        let trimmed = plain.trim();
        assert!(
            trimmed.starts_with("│ ") && trimmed.ends_with(" │"),
            "interior frame row must keep unbroken `│ ... │` walls: {plain:?}"
        );
    }
    let muted_border = host.theme().fg(pi_tui_sdk::ThemeToken::BorderMuted);
    assert!(
        reply_block.lines.iter().any(|line| {
            line.spans
                .iter()
                .any(|s| s.content == "╭─" && s.style == muted_border)
        }),
        "code block bracket must use BorderMuted"
    );
    let copy_spots: Vec<_> = reply_block
        .spots
        .iter()
        .filter(|s| s.action_id == ACTION_COPY_CHIP)
        .collect();
    assert_eq!(
        copy_spots.len(),
        3,
        "expected reply header + quote + code block copy chips: {copy_spots:?}"
    );
    for spot in copy_spots {
        let plain: String = reply_block.lines[spot.line]
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect();
        let mut col = 0usize;
        let mut found = String::new();
        for ch in plain.chars() {
            let w = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
            if col >= spot.col_start && col < spot.col_end {
                found.push(ch);
            }
            col += w;
        }
        assert_eq!(
            found,
            crate::icons::COPY_CHIP,
            "copy spot col range {:?}..{:?} must land on chip glyph in {plain:?}",
            spot.col_start,
            spot.col_end
        );
    }
}

#[test]
fn rail_final_reply_keeps_left_bracket_code_blocks_and_bottom_breathing_row() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Rail,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![TranscriptEntry {
        index: 0,
        item_version: 0,
        meta_version: 0,
        kind: TranscriptEntryKind::Assistant {
            text: "First paragraph.\n\n```bash\necho hi\n```\n\nClosing line.".into(),
            thinking: "".into(),
            segments: vec![TranscriptAssistantSegment::Text(
                "First paragraph.\n\n```bash\necho hi\n```\n\nClosing line.".into(),
            )],
            streaming: false,
            error: None,
        },
        meta: TranscriptEntryMeta {
            provider: Some("anthropic".into()),
            model: Some("claude-sonnet-4".into()),
            timestamp_ms: Some(1_700_000_000_000),
            ..Default::default()
        },
    }];

    let host = MockHost::new(Arc::clone(&reg), entries);
    let layout = host.run_layout();
    let reply_block = layout.blocks.last().expect("rail final reply block");
    let plain_lines: Vec<String> = reply_block
        .lines
        .iter()
        .map(|l| l.spans.iter().map(|s| s.content.as_ref()).collect())
        .collect();
    let joined = plain_lines.join("\n");

    // Code blocks keep the muted left-bracket style (`╭─ lang 󰆒` / `│ ...` / `╰─`).
    assert!(
        joined.contains(&format!("╭─ bash {}", crate::icons::COPY_CHIP)),
        "{joined}"
    );
    assert!(joined.contains("│ echo hi"), "{joined}");
    assert!(joined.contains("╰─"), "{joined}");

    // Rail reply keeps 0 blank rows at the top (prose starts immediately below top rule)
    // and 1 trailing blank row between the closing prose line and bottom horizontal rule.
    assert!(
        plain_lines[1].contains("First paragraph."),
        "rail reply should start prose on row 1:\n{joined}"
    );
    let last = plain_lines.len() - 1;
    assert!(
        plain_lines[last].trim().chars().all(|c| c == '─'),
        "last row must be bottom rail:\n{joined}"
    );
    assert!(
        plain_lines[last - 1].trim().is_empty(),
        "rail reply must leave one blank breathing row before bottom rule:\n{joined}"
    );
    assert!(
        plain_lines[last - 2].contains("Closing line."),
        "closing prose line must sit directly above the bottom breathing row:\n{joined}"
    );

    // Copy chip spots (reply header + bash code block) land precisely on `COPY_CHIP`.
    let copy_spots: Vec<_> = reply_block
        .spots
        .iter()
        .filter(|s| s.action_id == ACTION_COPY_CHIP)
        .collect();
    assert_eq!(copy_spots.len(), 2, "{copy_spots:?}\n{joined}");
    for spot in copy_spots {
        let plain = &plain_lines[spot.line];
        let mut col = 0usize;
        let mut found = String::new();
        for ch in plain.chars() {
            let w = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
            if col >= spot.col_start && col < spot.col_end {
                found.push(ch);
            }
            col += w;
        }
        assert_eq!(
            found,
            crate::icons::COPY_CHIP,
            "copy spot col range {:?}..{:?} must land on chip glyph in {plain:?}",
            spot.col_start,
            spot.col_end
        );
    }
}

#[test]
fn folded_reply_gap_inserts_blank_row_between_summary_and_reply_and_exposes_overlay_setting() {
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "check it".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "".into(),
                thinking: "checking".into(),
                segments: vec![TranscriptAssistantSegment::Thinking("checking".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_500),
                has_tool_calls: true,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t1"),
                name: "read".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"path": "src/lib.rs"}))),
                output: Some("ok".into()),
                render_result: Some(Arc::new(json!({"durationMs": 100.0}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "All done.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("All done.".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                provider: Some("anthropic".into()),
                model: Some("claude-sonnet-4".into()),
                timestamp_ms: Some(3_000),
                ..Default::default()
            },
        },
    ];

    // Default (`foldedReplyGap: false`): reply sits directly under folded summary (`gap_before == 0`).
    let (_default_plugin, default_reg) = build_tidy_registry(TidyConfig::default());
    let default_host = MockHost::new(Arc::clone(&default_reg), entries.clone());
    let default_layout = default_host.run_layout();
    let default_reply = default_layout.blocks.last().expect("default reply block");
    assert_eq!(default_reply.gap_before, Some(0));

    // With `"foldedReplyGap": true`: one blank row separates summary and reply (`gap_before == 1`).
    let gap_cfg = TidyConfig::from_settings(Some(&json!({
        "enabled": true,
        "foldedReplyGap": true
    })));
    let (gap_plugin, gap_reg) = build_tidy_registry(gap_cfg);
    let gap_host = MockHost::new(Arc::clone(&gap_reg), entries);
    let gap_layout = gap_host.run_layout();
    let gap_reply = gap_layout.blocks.last().expect("gap reply block");
    assert_eq!(gap_reply.gap_before, Some(1));

    // Settings overlay exposes `foldedReplyGap` and emits minimal JSON patch when toggled.
    let mut overlay = TidySettingsOverlay::new(Arc::clone(&gap_plugin.ui_state), None);
    let area = Rect::new(0, 0, 84, 18);
    for ch in "foldedReplyGap".chars() {
        assert_eq!(
            overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Char(ch)), area),
            TuiOverlayUpdate::Handled
        );
    }
    assert_eq!(
        overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Right), area),
        TuiOverlayUpdate::Handled
    );
    let outcome = match overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Enter), area) {
        TuiOverlayUpdate::Complete(out) => out,
        other => panic!("expected Complete, got {other:?}"),
    };
    assert_eq!(outcome.changed_keys, vec!["foldedReplyGap"]);
    assert_eq!(
        outcome.patch.to_json_patch(),
        json!({ "foldedReplyGap": false })
    );
}

#[test]
fn tidy_closed_frame_wrapped_blockquote_chip_falls_back_to_last_line_with_room() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![TranscriptEntry {
        index: 0,
        item_version: 0,
        meta_version: 0,
        kind: TranscriptEntryKind::Assistant {
            text: "> alpha beta gamma delta epsilon\n> tail".into(),
            thinking: "".into(),
            segments: vec![TranscriptAssistantSegment::Text(
                "> alpha beta gamma delta epsilon\n> tail".into(),
            )],
            streaming: false,
            error: None,
        },
        meta: TranscriptEntryMeta::default(),
    }];
    // `width = 40`, `pad = 1` -> `available = 38`, `content_w = 34`.
    // Line 0 is `"│ alpha beta gamma delta epsilon"` (32 chars + 2 = 34 -> 0 room left for chip).
    // Line 1 is `"│ tail"` (6 chars -> plenty of room for ` ❐`).
    let mut host = MockHost::new(Arc::clone(&reg), entries);
    host.width = 40;
    let layout = host.run_layout();
    let reply_block = layout.blocks.last().expect("reply block");
    let text = layout_text(&layout);
    assert!(
        text.contains(&format!("│ tail {}", crate::icons::COPY_CHIP)),
        "expected chip on second quote line when first line is full:\n{text}"
    );
    assert!(
        !text.contains(&format!("│{}", crate::icons::COPY_CHIP)),
        "quote chip must never touch outer frame border:\n{text}"
    );
    let widths: Vec<usize> = reply_block
        .lines
        .iter()
        .map(crate::tui::chrome::line_width)
        .collect();
    assert!(
        widths.iter().all(|&w| w == widths[0]),
        "all frame rows must stay aligned: {widths:?}\n{text}"
    );
}

#[test]
fn tidy_anchors_delegate_notices_through_codemode_and_counts_in_turn() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        collapse_turns: TidyCollapseTurns::AfterRun,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "delegate".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("parent-cm"),
                name: "codemode".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"code": "spawn()"}))),
                output: Some("launched".into()),
                render_result: Some(Arc::new(json!({
                    "details": { "calls": [{ "id": "child-sub", "name": "spawn_agent", "status": "ok" }] }
                }))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Custom {
                entry: Arc::new(json!({
                    "customType": "billion-context:delegate-notification",
                    "details": {
                        "version": 1,
                        "runs": [{ "runId": "r1", "status": "completed", "originToolCallId": "child-sub" }]
                    }
                })),
                fallback: "Subagent finished".into(),
                is_message: true,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(2_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "All set".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("All set".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(3_000),
                ..Default::default()
            },
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let text = layout_text(&host.run_layout());
    assert!(text.contains("sub-agents 1 completed"), "{text}");
    assert!(
        !text.contains("Subagent finished"),
        "anchored notice hidden from top level:\n{text}"
    );
}

#[test]
fn tidy_copy_filter_strips_frames_on_full_and_partial_drag() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig::default());
    let rows = [
        " ╭─ bash ──────────╮ ",
        " │ $ echo hello    │ ",
        " │ hello           │ ",
        " ╰─────────────────╯ ",
    ];
    let cleaned = reg.apply_copy_filters(
        "raw",
        &rows,
        TuiCopyRange {
            start_row: 0,
            start_col: 0,
            end_row: 3,
            end_col: 20,
        },
    );
    assert_eq!(cleaned, "$ echo hello\nhello");
}

#[test]
fn tidy_settings_overlay_renders_live_previews_cancels_and_commits_minimal_diff() {
    let (plugin, reg) = build_tidy_registry(TidyConfig::default());
    let host = MockHost::new(Arc::clone(&reg), Vec::new());

    // 1. Live preview edit + Esc restores original config.
    let mut overlay = TidySettingsOverlay::new(Arc::clone(&plugin.ui_state), None);
    let area = Rect::new(0, 0, 76, 18);
    let mut buf = Buffer::empty(area);
    overlay.render(area, &mut buf, &host);
    let rendered: String = (0..area.height)
        .map(|y| {
            (0..area.width)
                .map(|x| buf[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(rendered.contains("tidy settings"), "{rendered}");
    assert!(rendered.contains("collapseTurns"), "{rendered}");

    // Row 0 is collapseTurns: AfterRun -> Live live preview.
    let area = Rect::new(0, 0, 84, 18);
    assert_eq!(
        overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Right), area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        plugin.ui_state.config().collapse_turns,
        TidyCollapseTurns::Live
    );

    // Cancel restores AfterRun.
    assert_eq!(
        overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Esc), area),
        TuiOverlayUpdate::Cancel
    );
    overlay.on_cancel();
    assert_eq!(
        plugin.ui_state.config().collapse_turns,
        TidyCollapseTurns::AfterRun
    );

    // 2. Commit produces minimal diff with only changed keys.
    let mut overlay2 = TidySettingsOverlay::new(Arc::clone(&plugin.ui_state), None);
    overlay2.handle_key(TuiKeyEvent::plain(TuiKeyCode::Right), area); // collapseTurns -> Live
    let outcome = match overlay2.handle_key(TuiKeyEvent::plain(TuiKeyCode::Enter), area) {
        TuiOverlayUpdate::Complete(out) => out,
        other => panic!("expected Complete, got {other:?}"),
    };
    assert_eq!(outcome.changed_keys, vec!["collapseTurns"]);
    assert_eq!(
        outcome.patch,
        TidyConfigPatch {
            collapse_turns: Some(TidyCollapseTurns::Live),
            ..Default::default()
        }
    );
    assert_eq!(
        outcome.patch.to_json_patch(),
        json!({ "collapseTurns": "live" })
    );
}

#[test]
fn tidy_settings_overlay_tab_switches_scopes_transfers_edits_and_shows_overrides() {
    use crate::{InMemoryTidySettingsStore, TidySettingsScopeInfo, TidySettingsStore};

    let render_overlay = |overlay: &TidySettingsOverlay, host: &MockHost| -> String {
        let area = Rect::new(0, 0, 84, 18);
        let mut buf = Buffer::empty(area);
        overlay.render(area, &mut buf, host);
        (0..area.height)
            .map(|y| {
                (0..area.width)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    // 1. Project has no tidy section -> smart default selects global; Tab moves pending edit to project.
    let store_global_default = InMemoryTidySettingsStore::new()
        .with_scopes(vec![
            TidySettingsScopeInfo::writable("global", "global")
                .with_location("~/.pi/agent/settings.json")
                .with_default(true),
            TidySettingsScopeInfo::writable("project", "project")
                .with_location(".pi/settings.json"),
        ])
        .with_scoped_value("global", json!({ "enabled": true, "style": "frame" }));
    let resolved = crate::command::resolve_tidy_scopes(&store_global_default, None).unwrap();
    assert_eq!(resolved.active().info.id, "global");

    let initial_cfg =
        TidyConfig::from_settings(store_global_default.get_effective().unwrap().as_ref());
    let (plugin, reg) = build_tidy_registry(initial_cfg);
    let host = MockHost::new(Arc::clone(&reg), Vec::new());

    let mut overlay = TidySettingsOverlay::from_scopes(Arc::clone(&plugin.ui_state), resolved);
    let rendered = render_overlay(&overlay, &host);
    assert!(rendered.contains("[global]"), "{rendered}");
    assert!(rendered.contains("~/.pi/agent/settings.json"), "{rendered}");
    assert!(rendered.contains("Tab scope"), "{rendered}");

    // Edit row 0 (collapseTurns: AfterRun -> Live) then press Tab to switch save destination to project.
    let area = Rect::new(0, 0, 84, 18);
    overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Right), area);
    assert_eq!(
        plugin.ui_state.config().collapse_turns,
        TidyCollapseTurns::Live
    );
    overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Tab), area);
    let rendered_project = render_overlay(&overlay, &host);
    assert!(rendered_project.contains("[project]"), "{rendered_project}");
    assert!(
        rendered_project.contains(".pi/settings.json"),
        "{rendered_project}"
    );
    assert_eq!(
        plugin.ui_state.config().collapse_turns,
        TidyCollapseTurns::Live
    );

    let outcome = match overlay.handle_key(TuiKeyEvent::plain(TuiKeyCode::Enter), area) {
        TuiOverlayUpdate::Complete(out) => out,
        other => panic!("expected Complete, got {other:?}"),
    };
    assert_eq!(outcome.target_scope.as_deref(), Some("project"));
    assert_eq!(outcome.changed_keys, vec!["collapseTurns"]);
    assert_eq!(
        outcome.patch.to_json_patch(),
        json!({ "collapseTurns": "live" })
    );

    // 2. Project already defines tidy.style -> smart default picks project; Tab to global reveals
    //    global's base value, marks project override, and keeps live preview truthful.
    let store_project_override = InMemoryTidySettingsStore::new()
        .with_scopes(vec![
            TidySettingsScopeInfo::writable("global", "global")
                .with_location("~/.pi/agent/settings.json")
                .with_default(true),
            TidySettingsScopeInfo::writable("project", "project")
                .with_location(".pi/settings.json"),
        ])
        .with_scoped_value("global", json!({ "enabled": true, "style": "frame" }))
        .with_scoped_value("project", json!({ "style": "rail" }));

    let resolved2 = crate::command::resolve_tidy_scopes(&store_project_override, None).unwrap();
    assert_eq!(resolved2.active().info.id, "project");
    let effective_cfg =
        TidyConfig::from_settings(store_project_override.get_effective().unwrap().as_ref());
    assert_eq!(effective_cfg.style, TidyStyle::Rail);
    let (plugin2, reg2) = build_tidy_registry(effective_cfg);
    let host2 = MockHost::new(Arc::clone(&reg2), Vec::new());

    let mut overlay2 = TidySettingsOverlay::from_scopes(Arc::clone(&plugin2.ui_state), resolved2);
    let rendered_proj = render_overlay(&overlay2, &host2);
    assert!(rendered_proj.contains("[project]"), "{rendered_proj}");
    assert!(
        rendered_proj.contains(".pi/settings.json"),
        "{rendered_proj}"
    );

    // Tab switches to global: project overrides `style`, so status warns and live preview keeps rail.
    overlay2.handle_key(TuiKeyEvent::plain(TuiKeyCode::Tab), area);
    let rendered_glob = render_overlay(&overlay2, &host2);
    assert!(rendered_glob.contains("[global]"), "{rendered_glob}");
    assert!(
        rendered_glob.contains("project overrides 1"),
        "{rendered_glob}"
    );
    // Edit collapseTurns on global (not overridden by project) -> live preview updates collapseTurns
    // while preserving project's style=rail.
    overlay2.handle_key(TuiKeyEvent::plain(TuiKeyCode::Right), area);
    assert_eq!(
        plugin2.ui_state.config().collapse_turns,
        TidyCollapseTurns::Live
    );
    assert_eq!(plugin2.ui_state.config().style, TidyStyle::Rail);
    overlay2.on_cancel();
    assert_eq!(
        plugin2.ui_state.config().collapse_turns,
        TidyCollapseTurns::AfterRun
    );
    assert_eq!(plugin2.ui_state.config().style, TidyStyle::Rail);

    // 3. Untrusted project -> Tab cannot switch and surfaces the unavailable reason inline.
    let store_untrusted = InMemoryTidySettingsStore::new().with_scopes(vec![
        TidySettingsScopeInfo::writable("global", "global")
            .with_location("~/.pi/agent/settings.json")
            .with_default(true),
        TidySettingsScopeInfo::read_only(
            "project",
            "project",
            "Project settings require project trust; use /trust and /reload first",
        )
        .with_location(".pi/settings.json"),
    ]);
    let resolved3 = crate::command::resolve_tidy_scopes(&store_untrusted, None).unwrap();
    assert_eq!(resolved3.active().info.id, "global");
    let err = crate::command::resolve_tidy_scopes(&store_untrusted, Some("project")).unwrap_err();
    assert!(err.to_string().contains("project trust"), "{err}");

    let (plugin3, reg3) = build_tidy_registry(TidyConfig::default());
    let host3 = MockHost::new(Arc::clone(&reg3), Vec::new());
    let mut overlay3 = TidySettingsOverlay::from_scopes(Arc::clone(&plugin3.ui_state), resolved3);
    overlay3.handle_key(TuiKeyEvent::plain(TuiKeyCode::Tab), area);
    let rendered_blocked = render_overlay(&overlay3, &host3);
    assert!(rendered_blocked.contains("[global]"), "{rendered_blocked}");
    assert!(
        rendered_blocked.contains("project unavailable:"),
        "{rendered_blocked}"
    );
}

#[test]
fn tidy_prepare_reads_tidy_settings_store_and_defaults_disabled() {
    use crate::InMemoryTidySettingsStore;

    let empty_ctx = PrepareContext::default();
    let default_plugin = TidyPlugin::prepare(&empty_ctx, json!({})).unwrap().unwrap();
    assert!(!default_plugin.config().enabled);

    let store = Arc::new(InMemoryTidySettingsStore::new().with_value(json!({
        "enabled": true,
        "style": "frame",
        "diffContext": 9,
        "toolRowLines": 2,
        "userMessageStyle": "rail",
        "toolColors": {}
    })));
    let configured = TidyPlugin::from_store(store).unwrap();
    let cfg = configured.config();
    assert!(cfg.enabled);
    assert_eq!(cfg.style, TidyStyle::Frame);
    assert_eq!(cfg.diff_context, 4);
    assert_eq!(cfg.tool_row_lines, 2);
    assert_eq!(cfg.user_message_style, TidySurfaceStyle::Rail);
    assert!(cfg.tool_colors.is_empty());

    // FollowStyle emits null in JSON patch to clear explicit override.
    let patch = TidyConfigPatch {
        user_message_style: Some(TidySurfaceStyle::FollowStyle),
        ..Default::default()
    };
    assert_eq!(patch.to_json_patch(), json!({ "userMessageStyle": null }));
}

#[test]
fn tidy_block_cache_reuses_settled_blocks_and_copy_chips_use_span_range_hover() {
    use pi_tui_sdk::TuiHoverBand;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingHost<'a> {
        inner: &'a MockHost,
        markdown_calls: AtomicUsize,
    }

    impl TuiHost for CountingHost<'_> {
        fn theme(&self) -> &dyn TuiTheme {
            self.inner.theme()
        }

        fn render_entry_default(&self, index: usize, width: usize) -> Option<RenderedBlock> {
            self.inner.render_entry_default(index, width)
        }

        fn render_tool_body(
            &self,
            index: usize,
            width: usize,
            expanded: bool,
            unframed: bool,
        ) -> Option<RenderedView> {
            self.inner
                .render_tool_body(index, width, expanded, unframed)
        }

        fn render_markdown(&self, source: &str, opts: MarkdownOpts<'_>) -> RenderedView {
            self.markdown_calls.fetch_add(1, Ordering::Relaxed);
            self.inner.render_markdown(source, opts)
        }

        fn render_diff(&self, req: DiffRenderRequest<'_>) -> Option<Vec<Line<'static>>> {
            self.inner.render_diff(req)
        }

        fn highlight_code(&self, lang: &str, source: &str) -> Vec<Line<'static>> {
            self.inner.highlight_code(lang, source)
        }

        fn render_latex(
            &self,
            source: &str,
            render_math: bool,
            width: usize,
        ) -> Vec<Line<'static>> {
            self.inner.render_latex(source, render_math, width)
        }

        fn transform_attachments(
            &self,
            attachments: Option<Arc<dyn std::any::Any + Send + Sync>>,
            transform: pi_tui_sdk::AttachmentTransform,
        ) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
            self.inner.transform_attachments(attachments, transform)
        }

        fn merge_attachments(
            &self,
            attachments: Vec<Arc<dyn std::any::Any + Send + Sync>>,
        ) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
            self.inner.merge_attachments(attachments)
        }
    }

    let (plugin, reg) = build_tidy_registry(TidyConfig {
        enabled: true,
        style: TidyStyle::Rail,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "first question".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_700_000_000_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                thinking: "".into(),
                text: "First settled answer with `code`.".into(),
                segments: Vec::new(),
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "second question".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_700_000_005_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                thinking: "".into(),
                text: "Streaming reply".into(),
                segments: Vec::new(),
                streaming: true,
                error: None,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];

    let mut host = MockHost::new(Arc::clone(&reg), entries);
    host.is_running = true;

    let run = |host: &MockHost| -> (TranscriptLayout, usize) {
        let counter = CountingHost {
            inner: host,
            markdown_calls: AtomicUsize::new(0),
        };
        let env = host.layout_env();
        let stock = |entries: &[TranscriptEntry], _env: &TuiLayoutEnv<'_>, h: &dyn TuiHost| {
            let blocks = entries
                .iter()
                .filter_map(|e| h.render_entry_default(e.index, host.width))
                .collect();
            TranscriptLayout {
                blocks,
                next_repaint_in_ms: None,
            }
        };
        let layout = host
            .registry
            .run_transcript_middleware(&host.entries, &env, &counter, &stock);
        (layout, counter.markdown_calls.load(Ordering::Relaxed))
    };

    let (first, first_calls) = run(&host);
    assert!(first_calls >= 2, "expected initial markdown renders");

    // Every copy_chip spot uses TuiHoverBand::SpanRange so hover paints at draw time.
    let copy_spots: Vec<_> = first
        .blocks
        .iter()
        .flat_map(|block| block.spots.iter())
        .filter(|spot| spot.action_id == ACTION_COPY_CHIP)
        .collect();
    assert!(!copy_spots.is_empty(), "expected copy_chip spots");
    assert!(
        copy_spots.iter().all(|spot| {
            spot.hover.band == TuiHoverBand::SpanRange
                && spot.hover.fg == Some(ThemeToken::Accent)
                && spot.hover.skip_fg_if == Some(ThemeToken::Success)
        }),
        "copy_chip spots must declare SpanRange hover band and declarative accent/skip_fg_if"
    );

    // Appending a streaming token only re-renders the streaming assistant reply, NOT settled items.
    if let TranscriptEntryKind::Assistant { text, .. } = &mut host.entries[3].kind {
        *text = Arc::from(format!("{text} more tokens"));
    }
    let (_second, delta_calls) = run(&host);
    assert_eq!(
        delta_calls, 1,
        "settled blocks should hit TidyBlockRenderCache across streaming deltas"
    );

    // Changing Tidy config bumps config_revision and re-renders cached blocks cleanly.
    plugin.ui_state.with_config_mut(|cfg| {
        cfg.style = TidyStyle::Frame;
    });
    let (_third, reconfig_calls) = run(&host);
    assert!(
        reconfig_calls >= 2,
        "config revision change must re-render cached blocks"
    );
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MockLink {
    line: usize,
    col_start: usize,
    col_end: usize,
    url: String,
}

#[derive(Debug, Clone, Default)]
struct MockAttachments {
    links: Vec<MockLink>,
}

fn parse_mock_markdown_links(raw: &str, line: usize) -> (String, Vec<MockLink>) {
    let mut out = String::new();
    let mut links = Vec::new();
    let mut rest = raw;
    while let Some(open_b) = rest.find('[') {
        out.push_str(&rest[..open_b]);
        let after_b = &rest[open_b + 1..];
        if let Some(mid) = after_b.find("](") {
            let label = &after_b[..mid];
            let after_mid = &after_b[mid + 2..];
            if let Some(close_p) = after_mid.find(')') {
                let url = &after_mid[..close_p];
                let col_start = unicode_width::UnicodeWidthStr::width(out.as_str());
                let label_w = unicode_width::UnicodeWidthStr::width(label);
                out.push_str(label);
                if label_w > 0 {
                    links.push(MockLink {
                        line,
                        col_start,
                        col_end: col_start + label_w,
                        url: url.to_string(),
                    });
                }
                rest = &after_mid[close_p + 1..];
                continue;
            }
        }
        out.push('[');
        rest = after_b;
    }
    out.push_str(rest);
    (out, links)
}

fn extract_mock_links(block: &RenderedBlock) -> Vec<MockLink> {
    block
        .host_attachments
        .as_ref()
        .and_then(|any| any.downcast_ref::<MockAttachments>())
        .map(|m| m.links.clone())
        .unwrap_or_default()
}

#[test]
fn tidy_frames_rails_and_multi_segment_blocks_shift_host_attachments() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        enabled: true,
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        user_message_align: TidyAlign::Right,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "看下 [用户链接](https://user.example)".into(),
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "".into(),
                thinking: "plan".into(),
                segments: vec![TranscriptAssistantSegment::Thinking("plan".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                has_tool_calls: true,
                ..TranscriptEntryMeta::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("call_1"),
                name: "bash".into(),
                detail: None,
                input: SharedToolArgs::from_json_str(r#"{"command":"ls"}"#),
                output: Some("ok".into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "[查看 Deploy 部署单 #1042](https://deploy.example/1042) · [查看 canary_rollout_r3 频道](https://chat.example/canary)".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text(
                    "[查看 Deploy 部署单 #1042](https://deploy.example/1042) · [查看 canary_rollout_r3 频道](https://chat.example/canary)".into(),
                )],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let mut host = MockHost::new(Arc::clone(&reg), entries);
    host.width = 90;
    host.pad = 1;

    let layout = host.run_layout();

    // 1. Right-aligned framed user message shifts link onto body row 1 at the exact aligned column.
    let user_block = &layout.blocks[0];
    let user_links = extract_mock_links(user_block);
    assert_eq!(user_links.len(), 1, "user links={user_links:?}");
    let user_line_text = user_block.lines[user_links[0].line].to_string();
    assert_eq!(user_links[0].line, 1, "user frame body starts at row 1");
    let before_user = user_line_text
        .split("用户链接")
        .next()
        .expect("user link text present on shifted row");
    assert_eq!(
        user_links[0].col_start,
        unicode_width::UnicodeWidthStr::width(before_user)
    );
    assert_eq!(
        user_links[0].col_end,
        user_links[0].col_start + unicode_width::UnicodeWidthStr::width("用户链接")
    );

    // 2. Closed frame final reply shifts both links onto body row 2 (top border + padding_y=1)
    // and col_offset = pad + 2 (NOT row 0 border!).
    let reply_block = layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(3))
        .expect("final reply block");
    let reply_links = extract_mock_links(reply_block);
    assert_eq!(reply_links.len(), 2, "reply links={reply_links:?}");
    assert_eq!(
        reply_links[0].line, 2,
        "closed frame reply links must sit on row 2 (below border + padding_y), not row 0"
    );
    assert_eq!(reply_links[1].line, 2);
    let reply_row_text = reply_block.lines[2].to_string();
    for (link, label) in [
        (&reply_links[0], "查看 Deploy 部署单 #1042"),
        (&reply_links[1], "查看 canary_rollout_r3 频道"),
    ] {
        let before = reply_row_text
            .split(label)
            .next()
            .expect("link label rendered on row 2");
        assert_eq!(
            link.col_start,
            unicode_width::UnicodeWidthStr::width(before),
            "col_start mismatch for {label} in {reply_row_text:?}"
        );
        assert_eq!(
            link.col_end,
            link.col_start + unicode_width::UnicodeWidthStr::width(label)
        );
    }

    // 3. Multi-segment unframed assistant (Thinking + 2 Text segments) shifts and merges both.
    let seg_entries = vec![TranscriptEntry {
        index: 0,
        item_version: 0,
        meta_version: 0,
        kind: TranscriptEntryKind::Assistant {
            text: "First [A](https://a.example)\n\nSecond [B](https://b.example)".into(),
            thinking: "step 1".into(),
            segments: vec![
                TranscriptAssistantSegment::Thinking("step 1".into()),
                TranscriptAssistantSegment::Text("First [A](https://a.example)".into()),
                TranscriptAssistantSegment::Text("Second [B](https://b.example)".into()),
            ],
            streaming: true,
            error: None,
        },
        meta: TranscriptEntryMeta::default(),
    }];
    let mut seg_host = MockHost::new(Arc::clone(&reg), seg_entries);
    seg_host.width = 80;
    seg_host.pad = 1;
    let seg_layout = seg_host.run_layout();
    let seg_block = seg_layout.blocks.last().expect("assistant segment block");
    let seg_links = extract_mock_links(seg_block);
    assert_eq!(
        seg_links.len(),
        2,
        "both text segments' links must be preserved and merged: {seg_links:?}"
    );
    for (link, label) in [(&seg_links[0], "A"), (&seg_links[1], "B")] {
        let row_text = seg_block.lines[link.line].to_string();
        let before = row_text
            .split(label)
            .next()
            .expect("segment link on shifted line");
        assert_eq!(
            link.col_start,
            unicode_width::UnicodeWidthStr::width(before)
        );
        assert_eq!(link.col_end, link.col_start + label.len());
    }

    // 4. Open turn rail (`apply_open_turn_rail`) shifts step block links by +2 columns (`"│ "`).
    let (_open_plugin, open_reg) = build_tidy_registry(TidyConfig {
        enabled: true,
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        ..TidyConfig::default()
    });
    let open_entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User { text: "go".into() },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Check [Spec](https://spec.example)".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text(
                    "Check [Spec](https://spec.example)".into(),
                )],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                has_tool_calls: true,
                ..TranscriptEntryMeta::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("call_open"),
                name: "bash".into(),
                detail: None,
                input: SharedToolArgs::from_json_str(r#"{"command":"ls"}"#),
                output: Some("ok".into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Done".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("Done".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let mut open_host = MockHost::new(Arc::clone(&open_reg), open_entries);
    open_host.width = 80;
    open_host.pad = 1;
    let initial_layout = open_host.run_layout();
    let turn_spot = initial_layout
        .blocks
        .iter()
        .flat_map(|b| b.spots.iter())
        .find(|s| s.action_id == crate::tui::chrome::ACTION_TURN_HEADER)
        .expect("turn header spot")
        .clone();
    let env = open_host.layout_env();
    open_reg.dispatch_spot_event(&turn_spot, TuiSpotEvent::Click, &open_host.entries, &env);
    let open_layout = open_host.run_layout();
    let railed_step = open_layout
        .blocks
        .iter()
        .find(|b| {
            b.transcript_index == Some(1) && b.lines.iter().any(|l| l.to_string().contains("Spec"))
        })
        .expect("railed assistant step block");
    let railed_links = extract_mock_links(railed_step);
    assert_eq!(railed_links.len(), 1, "railed links={railed_links:?}");
    let railed_row = railed_step.lines[railed_links[0].line].to_string();
    let before_spec = railed_row
        .split("Spec")
        .next()
        .expect("Spec rendered in railed row");
    assert_eq!(
        railed_links[0].col_start,
        unicode_width::UnicodeWidthStr::width(before_spec),
        "railed row={railed_row:?}"
    );
    assert_eq!(railed_links[0].col_end, railed_links[0].col_start + 4);
}

#[test]
fn tidy_register_tui_only_marks_tui_active_when_overlay_launcher_is_available() {
    struct NoopOverlayHost;

    impl pi_tui_sdk::TuiOverlayHost for NoopOverlayHost {
        fn open_overlay(
            &self,
            mut overlay: Box<dyn pi_tui_sdk::ErasedTuiOverlay>,
            _signal: pi_contract::AbortSignal,
        ) -> pi_contract::PluginContextResult<()> {
            overlay.cancel();
            Ok(())
        }
    }

    let headless = TidyPlugin::new(TidyConfig::default());
    let mut headless_builder = pi_tui_sdk::TuiRegistryBuilder::new();
    headless_builder
        .register_plugin(
            pi_contract::PluginId::new("tidy"),
            &headless,
            pi_tui_sdk::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();
    assert!(
        !headless.ui_state.is_tui_active(),
        "unavailable overlay launcher (print/rpc/daemon/subagent) must not mark TUI active"
    );

    let interactive = TidyPlugin::new(TidyConfig::default());
    let mut interactive_builder = pi_tui_sdk::TuiRegistryBuilder::new();
    interactive_builder
        .register_plugin(
            pi_contract::PluginId::new("tidy"),
            &interactive,
            pi_tui_sdk::TuiOverlayLauncher::new(Arc::new(NoopOverlayHost)),
        )
        .unwrap();
    assert!(
        interactive.ui_state.is_tui_active(),
        "available interactive overlay launcher must mark TUI active"
    );
}

#[test]
fn tidy_standalone_expanded_tool_scroll_clips_in_rail_and_frame_with_aligned_nested_spots() {
    let long_output = (1..=60)
        .map(|i| format!("output-line-{i:02}"))
        .collect::<Vec<_>>()
        .join("\n");

    for style in [TidyStyle::Rail, TidyStyle::Frame] {
        let cfg = TidyConfig {
            style,
            collapse_turns: TidyCollapseTurns::Off,
            group_tools: false,
            ..TidyConfig::default()
        };
        let (_plugin, registry) = build_tidy_registry(cfg);
        let entry = TranscriptEntry {
            index: 0,
            item_version: 1,
            meta_version: 1,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t-scroll"),
                name: "bash".to_string(),
                detail: Some("seq 1 60".into()),
                input: SharedToolArgs::from_json_str(r#"{"command":"seq 1 60"}"#),
                output: Some(Arc::from(long_output.as_str())),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: true,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                expanded: true,
                ..Default::default()
            },
        };
        let mut host = MockHost::new(registry, vec![entry]);
        host.width = 80;
        host.pad = 1;
        host.expanded_tool_max_lines = Some(12);

        let layout = host.run_layout();
        let block = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(0))
            .expect("tool block");
        let rendered = block
            .lines
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        // Top border + 12 body rows + bottom border = 14 lines (bash body = 1 command + 60 output = 61 lines).
        assert_eq!(
            rendered.len(),
            14,
            "style={style:?}\n{}",
            rendered.join("\n")
        );
        assert!(
            rendered[0].contains("bash"),
            "top header sticky: {}",
            rendered[0]
        );
        assert!(rendered[1].contains("$ seq 1 60"), "row 1: {}", rendered[1]);
        assert!(
            rendered[2].contains("output-line-01"),
            "row 2: {}",
            rendered[2]
        );
        assert!(
            rendered[1].contains('┃'),
            "scrollbar thumb: {}",
            rendered[1]
        );
        assert!(
            rendered[13].contains("1–12 / 61 ↕"),
            "bottom border scroll indicator missing in {:?}",
            rendered[13]
        );
        let content_w = host.width - 2 - host.pad.min(1) * 2;
        assert_eq!(
            block.scroll_regions.as_ref(),
            &vec![pi_tui_sdk::TuiScrollRegion {
                key: 0,
                line_start: 1,
                line_end: 13,
                col_start: 1 + host.pad.min(1),
                col_end: 1 + host.pad.min(1) + content_w,
                total_lines: 61,
                offset: 0,
            }]
        );

        // Advance scroll offset to 10 -> shows lines 11..=22 (output-line-10..output-line-21) and updates bottom label.
        host.scroll_offsets.insert(0, 10);
        let scrolled = host.run_layout();
        let sblock = scrolled
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(0))
            .expect("scrolled block");
        let srendered = sblock
            .lines
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        assert!(srendered[1].contains("output-line-10"), "{}", srendered[1]);
        assert!(
            srendered[12].contains("output-line-21"),
            "{}",
            srendered[12]
        );
        assert!(
            srendered[13].contains("11–22 / 61 ↕"),
            "expected 11–22 / 61 ↕ in {:?}",
            srendered[13]
        );
        assert_eq!(sblock.scroll_regions[0].offset, 10);
    }

    // Nested codemode card with expanded script/output keeps `▸ output` spot aligned after scroll.
    let cfg = TidyConfig {
        collapse_turns: TidyCollapseTurns::Off,
        group_tools: false,
        ..TidyConfig::default()
    };
    let (plugin, registry) = build_tidy_registry(cfg);
    let script = (1..=20)
        .map(|i| format!("const x{i} = {i};"))
        .collect::<Vec<_>>()
        .join("\n");
    let nested_entry = TranscriptEntry {
        index: 0,
        item_version: 1,
        meta_version: 1,
        kind: TranscriptEntryKind::Tool {
            id: ToolCallId::new("cm-scroll"),
            name: "codemode".to_string(),
            detail: None,
            input: Some(SharedToolArgs::from_value(json!({ "code": script }))),
            output: Some("nested final result".into()),
            render_result: Some(Arc::new(json!({
                "content": [{ "type": "text", "text": "nested final result" }],
                "details": {
                    "calls": [
                        { "id": "n1", "name": "read", "status": "ok", "durationMs": 5.0, "args": { "path": "src/lib.rs" } }
                    ]
                }
            }))),
            state: TranscriptToolState::Succeeded,
            started_elapsed_ms: None,
            expanded: true,
            preview_diff: None,
            has_extension_override: false,
        },
        meta: TranscriptEntryMeta {
            expanded: true,
            ..Default::default()
        },
    };
    plugin.ui_state.toggle_folded_section(0, "script");
    let mut host = MockHost::new(registry, vec![nested_entry]);
    host.expanded_tool_max_lines = Some(8);
    // Scroll down to reveal the `▸ output` fold row inside the clipped viewport.
    host.scroll_offsets.insert(0, 18);
    let layout = host.run_layout();
    let block = layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(0))
        .expect("codemode block");
    let output_spot = block
        .spots
        .iter()
        .find(|s| s.action_id == ACTION_NESTED_FOLD_ROW && s.payload.ends_with("\noutput"))
        .expect("output fold spot must remain visible and shifted after scroll");
    assert!(
        block.lines[output_spot.line].to_string().contains("output"),
        "spot row {} did not match rendered text {:?}",
        output_spot.line,
        block.lines[output_spot.line].to_string()
    );
}

#[test]
fn tidy_level3_grouped_tool_scroll_clips_invalidates_cache_and_resets_on_collapse() {
    let cfg = TidyConfig {
        collapse_turns: TidyCollapseTurns::Off,
        group_tools: true,
        group_open: true,
        ..TidyConfig::default()
    };
    let (plugin, registry) = build_tidy_registry(cfg);
    let long_output = (1..=60)
        .map(|i| format!("grp-line-{i:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 1,
            meta_version: 1,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("g-1"),
                name: "bash".to_string(),
                detail: Some("seq 1 60".into()),
                input: SharedToolArgs::from_json_str(r#"{"command":"seq 1 60"}"#),
                output: Some(long_output.into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 1,
            meta_version: 1,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("g-2"),
                name: "read".to_string(),
                detail: Some("Cargo.toml".into()),
                input: SharedToolArgs::from_json_str(r#"{"path":"Cargo.toml"}"#),
                output: Some("[package]".into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let mut host = MockHost::new(registry, entries);
    host.expanded_tool_max_lines = Some(12);

    // Expand tool 0 at Level 3 via clicking its group tool row spot.
    let initial = host.run_layout();
    let group_block = initial
        .blocks
        .iter()
        .find(|b| b.group_key.is_some())
        .expect("group block");
    let tool_row_spot = group_block
        .spots
        .iter()
        .find(|s| {
            s.action_id == crate::tui::chrome::ACTION_GROUP_TOOL_ROW && s.payload.ends_with("\n0")
        })
        .expect("tool 0 row spot")
        .clone();
    let env = host.layout_env();
    let expand_eff =
        host.registry
            .dispatch_spot_event(&tool_row_spot, TuiSpotEvent::Click, &host.entries, &env);
    assert_eq!(expand_eff, TuiEffect::Handled);

    // Now tool 0 is expanded inside the group and clipped to 12 lines with ↕ footer & scroll region.
    let expanded = host.run_layout();
    let eblock = expanded
        .blocks
        .iter()
        .find(|b| b.group_key.is_some())
        .expect("expanded group block");
    let text = eblock
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("grp-line-01"), "{text}");
    assert!(!text.contains("grp-line-60"), "{text}");
    assert!(
        text.contains("↕ 1–12 / 61"),
        "expected Level-3 scroll footer:\n{text}"
    );
    assert_eq!(eblock.scroll_regions.len(), 1);
    assert_eq!(eblock.scroll_regions[0].key, 0);
    assert_eq!(
        eblock.scroll_regions[0].line_end - eblock.scroll_regions[0].line_start,
        12
    );

    // Advancing scroll_offset must invalidate the group cache and render lines 11..=22!
    host.scroll_offsets.insert(0, 10);
    let scrolled = host.run_layout();
    let sblock = scrolled
        .blocks
        .iter()
        .find(|b| b.group_key.is_some())
        .expect("scrolled group block");
    let stext = sblock
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        stext.contains("grp-line-10"),
        "group cache must invalidate on scroll:\n{stext}"
    );
    assert!(stext.contains("↕ 11–22 / 61"), "{stext}");
    assert_eq!(sblock.scroll_regions[0].offset, 10);

    // Clicking the tool row again collapses it and emits TuiEffect::ResetScroll { key: 0 }!
    let env = host.layout_env();
    let collapse_eff =
        host.registry
            .dispatch_spot_event(&tool_row_spot, TuiSpotEvent::Click, &host.entries, &env);
    let has_reset = match &collapse_eff {
        TuiEffect::ResetScroll { key: 0 } => true,
        TuiEffect::Batch(list) => list.contains(&TuiEffect::ResetScroll { key: 0 }),
        _ => false,
    };
    assert!(
        has_reset,
        "collapsing Level-3 tool must emit TuiEffect::ResetScroll {{ key: 0 }}, got {collapse_eff:?}"
    );
    let _ = plugin;
}

#[test]
fn tidy_open_turn_rail_shifts_boxed_tool_scroll_regions_right_by_two_columns() {
    let cfg = TidyConfig {
        collapse_turns: TidyCollapseTurns::AfterRun,
        group_tools: false,
        ..TidyConfig::default()
    };
    let (plugin, registry) = build_tidy_registry(cfg);
    let long_output = (1..=40)
        .map(|i| format!("turn-line-{i:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 1,
            meta_version: 1,
            kind: TranscriptEntryKind::User {
                text: "run it".into(),
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 1,
            meta_version: 1,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("rt-1"),
                name: "bash".to_string(),
                detail: Some("seq 1 40".into()),
                input: SharedToolArgs::from_json_str(r#"{"command":"seq 1 40"}"#),
                output: Some(long_output.into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: true,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                expanded: true,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 1,
            meta_version: 1,
            kind: TranscriptEntryKind::Assistant {
                text: "all done".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("all done".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let mut host = MockHost::new(registry, entries);
    host.expanded_tool_max_lines = Some(10);

    // Unfold the settled turn so the tool renders inside an open-turn rail!
    let folded = host.run_layout();
    let turn_spot = folded
        .blocks
        .iter()
        .flat_map(|b| b.spots.iter())
        .find(|s| s.action_id == crate::tui::chrome::ACTION_TURN_HEADER)
        .expect("turn header spot")
        .clone();
    let env = host.layout_env();
    let _ = host
        .registry
        .dispatch_spot_event(&turn_spot, TuiSpotEvent::Click, &host.entries, &env);

    let open = host.run_layout();
    let railed_tool = open
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(1))
        .expect("railed tool block");
    assert_eq!(railed_tool.scroll_regions.len(), 1);
    // Normal tool card content starts at `1 + inner_pad_x = 2` (flush outer edges); open-turn rail
    // for a boxed card adds `"│ "` (`TURN_RAIL_BOX_CELLS = 2`) -> shifts right by 2 -> col `4`.
    assert_eq!(
        railed_tool.scroll_regions[0].col_start,
        1 + host.pad.min(1) + 2,
        "open-turn box rail must shift scroll region right by 2 cols"
    );
    let _ = plugin;
}

#[test]
fn open_turn_pinned_tool_aligns_with_group_gutter_in_rail_and_frame_styles() {
    let make_entries = || {
        vec![
            TranscriptEntry {
                index: 0,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::User {
                    text: "update models".into(),
                },
                meta: TranscriptEntryMeta::default(),
            },
            TranscriptEntry {
                index: 1,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Assistant {
                    text: "Updating models.json.".into(),
                    thinking: "".into(),
                    segments: vec![TranscriptAssistantSegment::Text(
                        "Updating models.json.".into(),
                    )],
                    streaming: false,
                    error: None,
                },
                meta: TranscriptEntryMeta {
                    has_tool_calls: true,
                    ..Default::default()
                },
            },
            TranscriptEntry {
                index: 2,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Assistant {
                    text: "".into(),
                    thinking: "Considering edit placement".into(),
                    segments: vec![TranscriptAssistantSegment::Thinking(
                        "Considering edit placement".into(),
                    )],
                    streaming: false,
                    error: None,
                },
                meta: TranscriptEntryMeta {
                    has_tool_calls: true,
                    ..Default::default()
                },
            },
            TranscriptEntry {
                index: 3,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Tool {
                    id: ToolCallId::new("g1-read"),
                    name: "read".into(),
                    detail: None,
                    input: Some(SharedToolArgs::from_value(json!({"path": "models.json"}))),
                    output: Some("{\"models\":[]}\n".into()),
                    render_result: Some(Arc::new(json!({"durationMs": 50.0}))),
                    state: TranscriptToolState::Succeeded,
                    started_elapsed_ms: None,
                    expanded: false,
                    preview_diff: None,
                    has_extension_override: false,
                },
                meta: TranscriptEntryMeta::default(),
            },
            TranscriptEntry {
                index: 4,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Tool {
                    id: ToolCallId::new("pinned-edit"),
                    name: "edit".into(),
                    detail: None,
                    input: Some(SharedToolArgs::from_value(
                        json!({"path": "/tmp/models.json"}),
                    )),
                    output: Some("ok".into()),
                    render_result: Some(Arc::new(json!({
                        "durationMs": 3.0,
                        "details": { "diff": "-1 old\n+1 new" }
                    }))),
                    state: TranscriptToolState::Succeeded,
                    started_elapsed_ms: None,
                    expanded: false,
                    preview_diff: None,
                    has_extension_override: false,
                },
                meta: TranscriptEntryMeta::default(),
            },
            TranscriptEntry {
                index: 5,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Tool {
                    id: ToolCallId::new("g2-read"),
                    name: "read".into(),
                    detail: None,
                    input: Some(SharedToolArgs::from_value(json!({"path": "models.json"}))),
                    output: Some("{\"models\":[\"ok\"]}\n".into()),
                    render_result: Some(Arc::new(json!({"durationMs": 20.0}))),
                    state: TranscriptToolState::Succeeded,
                    started_elapsed_ms: None,
                    expanded: false,
                    preview_diff: None,
                    has_extension_override: false,
                },
                meta: TranscriptEntryMeta::default(),
            },
            TranscriptEntry {
                index: 6,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Assistant {
                    text: "Done.".into(),
                    thinking: "".into(),
                    segments: vec![TranscriptAssistantSegment::Text("Done.".into())],
                    streaming: false,
                    error: None,
                },
                meta: TranscriptEntryMeta {
                    provider: Some("openai".into()),
                    model: Some("gpt-test".into()),
                    ..Default::default()
                },
            },
        ]
    };

    let open_turn = |style: TidyStyle, group_open: bool| {
        let (_plugin, reg) = build_tidy_registry(TidyConfig {
            style,
            collapse_turns: TidyCollapseTurns::AfterRun,
            group_tools: true,
            group_open,
            ..TidyConfig::default()
        });
        let host = MockHost::new(Arc::clone(&reg), make_entries());
        let folded = host.run_layout();
        let turn_spot = folded
            .blocks
            .iter()
            .flat_map(|b| b.spots.iter())
            .find(|s| s.action_id == crate::tui::chrome::ACTION_TURN_HEADER)
            .expect("turn header spot")
            .clone();
        let env = host.layout_env();
        reg.dispatch_spot_event(&turn_spot, TuiSpotEvent::Click, &host.entries, &env);
        let layout = host.run_layout();
        (host, layout)
    };

    // 1. Rail style with open groups above and below pinned `edit`:
    //    - Intermediate text keeps a 1-cell space after open-turn `│` (`"│ Updating..."`).
    //    - Group gutter sits at col `2` (`"│ │ ..."`).
    //    - Pinned `edit` top & bottom rules start at col `2` (`"│ ── ..."`), NEVER
    //      colliding into `│├─` and NEVER turning open-sided `─` into dangling `├`.
    //    - Copy-chip hit-spot aligns with the actual chip glyph column.
    //    - Final reply still connects the open-turn rail (`"├─ "` -> `"│ "` -> `"╰─"`).
    {
        let (host, layout) = open_turn(TidyStyle::Rail, true);
        let full_text = layout_text(&layout);
        assert!(
            full_text.contains("│ Updating models.json."),
            "intermediate assistant text must have a space after open-turn rail:\n{full_text}"
        );
        assert!(
            full_text.contains("│ ▾ 1 call"),
            "open group header must align at col 2:\n{full_text}"
        );
        assert!(
            full_text.contains("│ │ "),
            "open group gutter must align at col 2:\n{full_text}"
        );
        let edit_block = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(4))
            .expect("pinned edit block");
        let top_plain = edit_block.lines[0].to_string();
        let bot_plain = edit_block.lines.last().unwrap().to_string();
        assert!(
            top_plain.starts_with("│ ── "),
            "rail pinned edit top must start with `│ ── ` (no `│├─` collision or dangling `├`): {top_plain:?}\n{full_text}"
        );
        assert!(
            bot_plain.starts_with("│ ──"),
            "rail pinned edit bottom must start with `│ ──` (no dangling `├`): {bot_plain:?}\n{full_text}"
        );
        let reply_block = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(6))
            .expect("final reply block");
        assert_eq!(
            crate::tui::chrome::line_width(&edit_block.lines[0]),
            crate::tui::chrome::line_width(&reply_block.lines[0]),
            "railed pinned box right edge must match final reply right edge"
        );
        assert!(
            reply_block.lines[0].to_string().starts_with("├─ "),
            "rail final reply still connects to open-turn rail:\n{full_text}"
        );
        assert!(
            reply_block
                .lines
                .last()
                .unwrap()
                .to_string()
                .starts_with("╰─"),
            "rail final reply still closes open-turn rail:\n{full_text}"
        );
        let chip_spot = edit_block
            .spots
            .iter()
            .find(|s| s.action_id == ACTION_COPY_CHIP)
            .expect("edit path copy chip spot");
        let mut col = 0usize;
        let mut slice = String::new();
        for ch in top_plain.chars() {
            let w = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
            if col >= chip_spot.col_start && col < chip_spot.col_end {
                slice.push(ch);
            }
            col += w;
        }
        assert_eq!(
            slice,
            crate::icons::COPY_CHIP,
            "railed edit copy spot {:?}..{:?} must hit chip in {top_plain:?} (pad={})",
            chip_spot.col_start,
            chip_spot.col_end,
            host.pad
        );
    }

    // 2. Frame style with open groups above and below pinned `edit`:
    //    - Pinned box joins both corners at col `2` (`"│ ├─ ... ╮"` and `"│ ├─...╯"`),
    //      preserving the `edit` box's own border style (not overwritten to `BorderMuted`).
    {
        let (host, layout) = open_turn(TidyStyle::Frame, true);
        let full_text = layout_text(&layout);
        let edit_block = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(4))
            .expect("pinned edit block");
        let top_plain = edit_block.lines[0].to_string();
        let bot_plain = edit_block.lines.last().unwrap().to_string();
        assert!(
            top_plain.starts_with("│ ├─ ") && top_plain.ends_with('╮'),
            "frame pinned edit top must join group rail at col 2: {top_plain:?}\n{full_text}"
        );
        assert!(
            bot_plain.starts_with("│ ├─") && bot_plain.ends_with('╯'),
            "frame pinned edit bottom must join group rail at col 2: {bot_plain:?}\n{full_text}"
        );
        let expected_edit_border = host.theme().fg(pi_tui_sdk::ThemeToken::SyntaxVariable);
        let top_joint_style = edit_block.lines[0]
            .spans
            .iter()
            .find(|s| s.content == "├")
            .expect("top joint span")
            .style;
        assert_eq!(
            top_joint_style, expected_edit_border,
            "joined frame corner must preserve box border style"
        );
    }

    // 3. Frame style with folded groups above and below pinned `edit`:
    //    - No group rail meets the box -> keeps `╭` and `╰` cleanly separated from open-turn `│`.
    {
        let (_host, layout) = open_turn(TidyStyle::Frame, false);
        let edit_block = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(4))
            .expect("pinned edit block");
        let top_plain = edit_block.lines[0].to_string();
        let bot_plain = edit_block.lines.last().unwrap().to_string();
        assert!(
            top_plain.starts_with("│ ╭─ ") && top_plain.ends_with('╮'),
            "folded neighbors keep `│ ╭─ `: {top_plain:?}"
        );
        assert!(
            bot_plain.starts_with("│ ╰─") && bot_plain.ends_with('╯'),
            "folded neighbors keep `│ ╰─`: {bot_plain:?}"
        );
    }
}

#[test]
fn pinned_tool_outside_open_turn_keeps_unjoined_corners() {
    for (style, expected_top, expected_bot) in [
        (TidyStyle::Frame, "╭─ ", "╰─"),
        (TidyStyle::Rail, "── ", "──"),
    ] {
        let (_plugin, reg) = build_tidy_registry(TidyConfig {
            style,
            collapse_turns: TidyCollapseTurns::Off,
            group_tools: true,
            group_open: true,
            ..TidyConfig::default()
        });
        let entries = vec![
            TranscriptEntry {
                index: 0,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Tool {
                    id: ToolCallId::new("r1"),
                    name: "read".into(),
                    detail: None,
                    input: Some(SharedToolArgs::from_value(json!({"path": "a.rs"}))),
                    output: Some("ok\n".into()),
                    render_result: None,
                    state: TranscriptToolState::Succeeded,
                    started_elapsed_ms: None,
                    expanded: false,
                    preview_diff: None,
                    has_extension_override: false,
                },
                meta: TranscriptEntryMeta::default(),
            },
            TranscriptEntry {
                index: 1,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Tool {
                    id: ToolCallId::new("e1"),
                    name: "edit".into(),
                    detail: None,
                    input: Some(SharedToolArgs::from_value(json!({"path": "/tmp/a.rs"}))),
                    output: Some("ok".into()),
                    render_result: Some(Arc::new(json!({"details": { "diff": "-1 a\n+1 b" }}))),
                    state: TranscriptToolState::Succeeded,
                    started_elapsed_ms: None,
                    expanded: false,
                    preview_diff: None,
                    has_extension_override: false,
                },
                meta: TranscriptEntryMeta::default(),
            },
            TranscriptEntry {
                index: 2,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Tool {
                    id: ToolCallId::new("r2"),
                    name: "read".into(),
                    detail: None,
                    input: Some(SharedToolArgs::from_value(json!({"path": "b.rs"}))),
                    output: Some("ok\n".into()),
                    render_result: None,
                    state: TranscriptToolState::Succeeded,
                    started_elapsed_ms: None,
                    expanded: false,
                    preview_diff: None,
                    has_extension_override: false,
                },
                meta: TranscriptEntryMeta::default(),
            },
        ];
        let host = MockHost::new(Arc::clone(&reg), entries);
        let layout = host.run_layout();
        let edit_block = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(1))
            .expect("pinned edit block");
        let top_plain = edit_block.lines[0].to_string();
        let bot_plain = edit_block.lines.last().unwrap().to_string();
        assert!(
            top_plain.starts_with(expected_top),
            "{style:?}: expected {expected_top:?}, got {top_plain:?}"
        );
        assert!(
            bot_plain.starts_with(expected_bot),
            "{style:?}: expected {expected_bot:?}, got {bot_plain:?}"
        );
        assert_eq!(edit_block.gap_before, Some(crate::tui::chrome::GAP_PART));
    }
}

#[test]
fn default_tidy_border_colors_distinguish_user_and_assistant_messages() {
    let cfg = TidyConfig::default();
    assert_eq!(cfg.message_border_colors.user, "borderAccent");
    assert_eq!(cfg.message_border_colors.assistant, "border");

    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "hello".into(),
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "world".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("world".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                provider: Some("openai".into()),
                model: Some("gpt-test".into()),
                ..Default::default()
            },
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries.clone());
    let layout = host.run_layout();

    let user_block = layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(0))
        .expect("user block");
    let reply_block = layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(1))
        .expect("assistant block");

    let user_border = user_block.lines[0]
        .spans
        .iter()
        .find(|s| s.content.contains('─'))
        .expect("user top rule span")
        .style;
    let user_identity = user_block.lines[0]
        .spans
        .iter()
        .find(|s| s.content.contains(crate::icons::MESSAGE_ICON_USER))
        .expect("user identity span")
        .style;
    let assistant_border = reply_block.lines[0]
        .spans
        .iter()
        .find(|s| s.content.contains('─'))
        .expect("assistant top rule span")
        .style;
    let assistant_identity = reply_block.lines[0]
        .spans
        .iter()
        .find(|s| s.content.contains("gpt-test"))
        .expect("assistant model identity span")
        .style;

    assert_eq!(
        user_border,
        host.theme().fg(pi_tui_sdk::ThemeToken::BorderAccent)
    );
    assert_eq!(user_identity, user_border);
    assert_eq!(
        assistant_border,
        host.theme().fg(pi_tui_sdk::ThemeToken::Border)
    );
    assert_eq!(assistant_identity, assistant_border);
    assert_ne!(user_border, assistant_border);
    assert_ne!(user_identity, assistant_identity);

    // Customizing `messageBorderColors.assistant` updates both the reply rule and its model label.
    let mut custom_cfg = TidyConfig {
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    };
    custom_cfg.message_border_colors.assistant = "success".to_string();
    let (_custom_plugin, custom_reg) = build_tidy_registry(custom_cfg);
    let custom_host = MockHost::new(Arc::clone(&custom_reg), entries);
    let custom_layout = custom_host.run_layout();
    let custom_reply = custom_layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(1))
        .expect("custom assistant block");
    let custom_border = custom_reply.lines[0]
        .spans
        .iter()
        .find(|s| s.content.contains('─'))
        .expect("custom assistant top rule span")
        .style;
    let custom_identity = custom_reply.lines[0]
        .spans
        .iter()
        .find(|s| s.content.contains("gpt-test"))
        .expect("custom assistant model identity span")
        .style;
    assert_eq!(
        custom_border,
        custom_host.theme().fg(pi_tui_sdk::ThemeToken::Success)
    );
    assert_eq!(custom_identity, custom_border);
}

#[test]
fn tidy_renders_linked_shell_background_activity_on_bash_group() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        group_tools: true,
        background_jobs: true,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let tool_call_id = ToolCallId::new("c-bash-bg");
    let entries = vec![TranscriptEntry {
        index: 0,
        item_version: 0,
        meta_version: 0,
        kind: TranscriptEntryKind::Tool {
            id: tool_call_id.clone(),
            name: "bash".into(),
            detail: None,
            input: Some(SharedToolArgs::from_value(
                json!({"command": "gh run watch 50119707730"}),
            )),
            output: Some("Command moved to background as bg-1.".into()),
            render_result: Some(Arc::new(json!({
                "details": { "background": true, "taskId": "bg-1" }
            }))),
            state: TranscriptToolState::Succeeded,
            started_elapsed_ms: None,
            expanded: false,
            preview_diff: None,
            has_extension_override: false,
        },
        meta: TranscriptEntryMeta::default(),
    }];
    let mut host = MockHost::new(Arc::clone(&reg), entries);
    host.now_ms = 1_700_000_015_000;
    host.activities = TestActivities(vec![ActivitySnapshot {
        id: ActivityId::new("bg-1"),
        parent_id: None,
        linked_tool_call_id: Some(tool_call_id),
        kind: "shell".to_string(),
        status: ActivityStatus::Running,
        status_bar_label: Some("bg-1: gh run watch 50119707730".to_string()),
        status_bar_compact_label: Some("bg-1".to_string()),
        started_at_ms: Some(1_700_000_000_000),
        updated_at_ms: Some(1_700_000_015_000),
        detail: None,
    }]);

    let layout = host.run_layout();
    let rendered = layout_text(&layout);
    assert!(
        rendered.contains("running") && rendered.contains("15s"),
        "expected Tidy compact group header/row to show linked shell running duration, got:\n{rendered}"
    );
}

#[test]
fn tidy_cards_span_full_width_and_map_output_pad_to_inner_padding() {
    for (style, pad, expected_body_prefix, expected_quote_chip_present) in [
        (TidyStyle::Frame, 1usize, "│ hello world", true),
        (TidyStyle::Frame, 0usize, "│hello world", true),
        (TidyStyle::Rail, 1usize, "  hello world", true),
        (TidyStyle::Rail, 0usize, " hello world", true),
    ] {
        let (_plugin, reg) = build_tidy_registry(TidyConfig {
            style,
            collapse_turns: TidyCollapseTurns::AfterRun,
            ..TidyConfig::default()
        });
        let entries = vec![
            TranscriptEntry {
                index: 0,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::User {
                    text: "ping".into(),
                },
                meta: TranscriptEntryMeta::default(),
            },
            TranscriptEntry {
                index: 1,
                item_version: 0,
                meta_version: 0,
                kind: TranscriptEntryKind::Assistant {
                    thinking: "".into(),
                    text: "hello world\n\n> quoted note".into(),
                    segments: vec![TranscriptAssistantSegment::Text(
                        "hello world\n\n> quoted note".into(),
                    )],
                    streaming: false,
                    error: None,
                },
                meta: TranscriptEntryMeta {
                    model: Some("test-model".into()),
                    ..TranscriptEntryMeta::default()
                },
            },
        ];
        let mut host = MockHost::new(Arc::clone(&reg), entries);
        host.width = 60;
        host.pad = pad;

        let layout = host.run_layout();
        let reply = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(1))
            .expect("final reply block");
        let top = reply.lines[0].to_string();
        assert_eq!(
            crate::tui::chrome::line_width(&reply.lines[0]),
            host.width,
            "{style:?} pad={pad} top border must span full viewport width: {top:?}"
        );
        match style {
            TidyStyle::Frame => {
                assert!(top.starts_with("╭─"), "{top:?}");
                assert!(top.ends_with('╮'), "{top:?}");
            }
            TidyStyle::Rail => {
                assert!(top.starts_with("──"), "{top:?}");
                assert!(top.ends_with('─'), "{top:?}");
            }
        }
        let body_row = reply
            .lines
            .iter()
            .map(ToString::to_string)
            .find(|line| line.contains("hello world"))
            .expect("body line");
        assert!(
            body_row.starts_with(expected_body_prefix),
            "{style:?} pad={pad}: expected {expected_body_prefix:?}, got {body_row:?}"
        );
        if style == TidyStyle::Frame {
            // Symmetric inner horizontal padding (`outputPad` on both left and right):
            // content width is `width - 2 - 2 * pad`.
            let expected_content_w = host.width - 2 - pad * 2;
            let fill_row = reply
                .lines
                .iter()
                .map(ToString::to_string)
                .find(|line| line.contains("hello world"))
                .expect("body line");
            assert_eq!(
                unicode_width::UnicodeWidthStr::width(fill_row.as_str()),
                host.width
            );
            let pad_str = " ".repeat(pad);
            assert!(
                fill_row.ends_with('│')
                    && unicode_width::UnicodeWidthStr::width(
                        fill_row
                            .trim_start_matches('│')
                            .trim_end_matches('│')
                            .strip_prefix(&pad_str)
                            .and_then(|s| s.strip_suffix(&pad_str))
                            .unwrap()
                    ) == expected_content_w,
                "{style:?} pad={pad}: expected symmetric inner content width {expected_content_w} in {fill_row:?}"
            );
        }
        let quote_chips = reply
            .spots
            .iter()
            .filter(|s| s.action_id == ACTION_COPY_CHIP && s.line > 0)
            .count();
        assert_eq!(
            quote_chips > 0,
            expected_quote_chip_present,
            "{style:?} pad={pad} blockquote copy chip spot"
        );
    }
}

#[test]
fn notice_remains_visible_after_folded_and_unfolded_process_turn() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        collapse_turns: TidyCollapseTurns::AfterRun,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "Check files".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "".into(),
                thinking: "reading".into(),
                segments: vec![TranscriptAssistantSegment::Thinking("reading".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(2_000),
                has_tool_calls: true,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("tool-1"),
                name: "read".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"path": "a.rs"}))),
                output: Some("fn a() {}".into()),
                render_result: Some(Arc::new(json!({"durationMs": 100.0}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Done.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("Done.".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(3_000),
                duration_ms: Some(500),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 4,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice {
                text: "Session Info\n\nID: session-1".into(),
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);

    let folded_layout = host.run_layout();
    let folded_text = layout_text(&folded_layout);
    assert!(folded_text.contains("▸ took"), "{folded_text}");
    assert!(folded_text.contains("Done."), "{folded_text}");
    assert!(folded_text.contains("Session Info"), "{folded_text}");
    assert!(folded_text.contains("ID: session-1"), "{folded_text}");
    assert!(
        folded_text.find("Done.").unwrap() < folded_text.find("Session Info").unwrap(),
        "notice should appear after final reply: {folded_text}"
    );

    let turn_spot = folded_layout
        .blocks
        .iter()
        .flat_map(|b| b.spots.iter())
        .find(|s| s.action_id == crate::tui::chrome::ACTION_TURN_HEADER)
        .expect("turn header spot")
        .clone();
    let env = host.layout_env();
    reg.dispatch_spot_event(&turn_spot, TuiSpotEvent::Click, &host.entries, &env);

    let open_layout = host.run_layout();
    let open_text = layout_text(&open_layout);
    let notice_block = open_layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(4))
        .expect("notice block when turn is expanded");
    let notice_text = notice_block
        .lines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(notice_text.contains("Session Info"), "{notice_text}");
    assert!(notice_text.contains("ID: session-1"), "{notice_text}");
    assert!(
        !notice_block
            .lines
            .iter()
            .any(|line| line.to_string().starts_with('│')),
        "notice must not be wrapped inside the open-turn rail: {notice_text}"
    );
    assert!(
        open_text.find("Done.").unwrap() < open_text.find("Session Info").unwrap(),
        "notice should stay after final reply when turn is unfolded: {open_text}"
    );
}

#[test]
fn multiline_notice_renders_as_card_with_title_and_copy_chip_in_rail_and_frame() {
    for style in [TidyStyle::Rail, TidyStyle::Frame] {
        let (_plugin, reg) = build_tidy_registry(TidyConfig {
            style,
            collapse_turns: TidyCollapseTurns::Off,
            ..TidyConfig::default()
        });
        let raw = "Session Info\n\nFile: a.jsonl\nID: session-1";
        let entries = vec![TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice { text: raw.into() },
            meta: TranscriptEntryMeta::default(),
        }];
        let mut host = MockHost::new(Arc::clone(&reg), entries);
        host.width = 60;

        let layout = host.run_layout();
        let block = layout
            .blocks
            .iter()
            .find(|b| b.transcript_index == Some(0))
            .expect("notice card block");
        let top = block.lines.first().expect("top border").to_string();
        let bottom = block.lines.last().expect("bottom border").to_string();
        assert_eq!(
            crate::tui::chrome::line_width(&block.lines[0]),
            host.width,
            "{style:?} top border must span full width: {top:?}"
        );
        match style {
            TidyStyle::Rail => {
                assert!(top.starts_with("──"), "{top:?}");
                assert!(bottom.starts_with("──"), "{bottom:?}");
            }
            TidyStyle::Frame => {
                assert!(top.starts_with("╭─"), "{top:?}");
                assert!(bottom.starts_with("╰─"), "{bottom:?}");
            }
        }
        assert!(top.contains(crate::icons::MESSAGE_ICON_INFO), "{top:?}");
        assert!(top.contains("Session Info"), "{top:?}");

        let text = layout_text(&layout);
        assert!(text.contains("File: a.jsonl"), "{text}");
        assert!(text.contains("ID: session-1"), "{text}");

        let copy_spots: Vec<_> = block
            .spots
            .iter()
            .filter(|s| s.action_id == ACTION_COPY_CHIP)
            .collect();
        assert_eq!(copy_spots.len(), 1, "expected 1 copy chip: {copy_spots:?}");
        let spot = copy_spots[0];
        assert_eq!(spot.line, 0, "copy chip should sit on top edge: {spot:?}");
        let mut col = 0usize;
        let mut found = String::new();
        for ch in top.chars() {
            let w = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
            if col >= spot.col_start && col < spot.col_end {
                found.push(ch);
            }
            col += w;
        }
        assert_eq!(found, crate::icons::COPY_CHIP, "top={top:?} spot={spot:?}");
        let (_, payload) = crate::tui::chrome::decode_copy_chip_payload(&spot.payload)
            .expect("decodable copy chip payload");
        assert_eq!(payload, raw);
    }
}

#[test]
fn multiline_notice_without_blank_line_header_falls_back_to_info_title() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![TranscriptEntry {
        index: 0,
        item_version: 0,
        meta_version: 0,
        kind: TranscriptEntryKind::Notice {
            text: "Line 1\nLine 2".into(),
        },
        meta: TranscriptEntryMeta::default(),
    }];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let layout = host.run_layout();
    let block = layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(0))
        .expect("notice card block");
    let top = block.lines[0].to_string();
    let text = layout_text(&layout);
    assert!(top.contains("info"), "{top:?}");
    assert!(text.contains("Line 1"), "{text}");
    assert!(text.contains("Line 2"), "{text}");
}

#[test]
fn single_line_notice_stays_unframed_with_and_without_icons() {
    for icons in [true, false] {
        let (_plugin, reg) = build_tidy_registry(TidyConfig {
            style: TidyStyle::Frame,
            icons,
            collapse_turns: TidyCollapseTurns::Off,
            ..TidyConfig::default()
        });
        let entries = vec![TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice {
                text: "Cache warmed: $0.002".into(),
            },
            meta: TranscriptEntryMeta::default(),
        }];
        let host = MockHost::new(Arc::clone(&reg), entries);
        let text = layout_text(&host.run_layout());
        assert!(text.contains("Cache warmed: $0.002"), "{text}");
        assert!(!text.contains("──"), "icons={icons}: {text}");
        assert!(!text.contains("╭─"), "icons={icons}: {text}");
        assert!(!text.contains("╰─"), "icons={icons}: {text}");
        assert!(!text.contains('│'), "icons={icons}: {text}");
        assert_eq!(
            text.contains(crate::icons::MESSAGE_ICON_INFO),
            icons,
            "icons={icons}: {text}"
        );
    }
}

#[test]
fn multiline_notice_card_uses_ascii_chrome_without_nerd_font_icons() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        icons: true,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![TranscriptEntry {
        index: 0,
        item_version: 0,
        meta_version: 0,
        kind: TranscriptEntryKind::Notice {
            text: "Session Info\n\nID: session-1".into(),
        },
        meta: TranscriptEntryMeta::default(),
    }];
    let mut host = MockHost::new(Arc::clone(&reg), entries);
    host.icon_set = PresentationIconSet::Ascii;
    let layout = host.run_layout();
    let text = layout_text(&layout);
    assert!(text.contains("+-"), "{text}");
    assert!(text.contains("Session Info"), "{text}");
    assert!(text.contains("copy"), "{text}");
    assert!(!text.contains(crate::icons::MESSAGE_ICON_INFO), "{text}");
    assert!(!text.contains(crate::icons::COPY_CHIP), "{text}");
}

#[test]
fn notice_edge_cases_whitespace_narrow_and_frame_messages_off_fall_back() {
    for (frame_messages, width, text) in [
        (true, 60usize, "   \n  "),
        (true, 5usize, "Session Info\n\nID: 1"),
        (false, 60usize, "Session Info\n\nID: 1"),
    ] {
        let (_plugin, reg) = build_tidy_registry(TidyConfig {
            style: TidyStyle::Frame,
            frame_messages,
            collapse_turns: TidyCollapseTurns::Off,
            ..TidyConfig::default()
        });
        let entries = vec![TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice { text: text.into() },
            meta: TranscriptEntryMeta::default(),
        }];
        let mut host = MockHost::new(Arc::clone(&reg), entries);
        host.width = width;
        let rendered = layout_text(&host.run_layout());
        assert!(!rendered.contains("──"), "{rendered}");
        assert!(!rendered.contains("╭─"), "{rendered}");
        assert!(!rendered.contains(crate::icons::COPY_CHIP), "{rendered}");
    }
}

#[test]
fn versioned_notice_card_copy_chip_click_refreshes_cache_to_copied_glyph() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![TranscriptEntry {
        index: 0,
        item_version: 1,
        meta_version: 0,
        kind: TranscriptEntryKind::Notice {
            text: "Session Info\n\nID: session-1".into(),
        },
        meta: TranscriptEntryMeta::default(),
    }];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let first_layout = host.run_layout();
    let spot = first_layout
        .blocks
        .iter()
        .flat_map(|b| b.spots.iter())
        .find(|s| s.action_id == ACTION_COPY_CHIP)
        .expect("notice copy chip spot")
        .clone();
    let first_top = first_layout.blocks[0].lines[0].to_string();
    assert!(first_top.contains(crate::icons::COPY_CHIP), "{first_top:?}");

    let env = host.layout_env();
    reg.dispatch_spot_event(&spot, TuiSpotEvent::Click, &host.entries, &env);

    let second_layout = host.run_layout();
    let second_top = second_layout.blocks[0].lines[0].to_string();
    assert!(
        second_top.contains(crate::icons::COPIED_CHIP),
        "{second_top:?}"
    );
}

#[test]
fn error_notices_still_dedupe_after_folded_process_turn() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "Run check".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "".into(),
                thinking: "checking".into(),
                segments: vec![TranscriptAssistantSegment::Thinking("checking".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(2_000),
                has_tool_calls: true,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("tool-1"),
                name: "read".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"path": "a.rs"}))),
                output: Some("fn a() {}".into()),
                render_result: Some(Arc::new(json!({"durationMs": 100.0}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Done.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("Done.".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(3_000),
                duration_ms: Some(500),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 4,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice {
                text: "Error: 429 rate limited".into(),
            },
            meta: TranscriptEntryMeta {
                is_error: true,
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 5,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice {
                text: "Error: 429 rate limited".into(),
            },
            meta: TranscriptEntryMeta {
                is_error: true,
                ..Default::default()
            },
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let text = layout_text(&host.run_layout());
    assert!(text.contains("▸ took"), "{text}");
    assert!(text.contains("Done."), "{text}");
    assert!(text.contains("error ×2"), "{text}");
    assert!(!text.contains(crate::icons::MESSAGE_ICON_INFO), "{text}");
}

#[test]
fn error_notice_is_not_mislabeled_as_info_when_dedupe_errors_is_off() {
    for raw in ["Error: 429 rate limited", "Error: 429\n\nretry later"] {
        let (_plugin, reg) = build_tidy_registry(TidyConfig {
            style: TidyStyle::Frame,
            dedupe_errors: false,
            frame_messages: true,
            collapse_turns: TidyCollapseTurns::Off,
            ..TidyConfig::default()
        });
        let entries = vec![TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Notice { text: raw.into() },
            meta: TranscriptEntryMeta {
                is_error: true,
                ..Default::default()
            },
        }];
        let host = MockHost::new(Arc::clone(&reg), entries);
        let text = layout_text(&host.run_layout());
        assert!(text.contains("Error: 429"), "{raw:?}: {text}");
        assert!(
            !text.contains(crate::icons::MESSAGE_ICON_INFO),
            "{raw:?}: {text}"
        );
        assert!(!text.contains("──"), "{raw:?}: {text}");
        assert!(!text.contains("╭─"), "{raw:?}: {text}");
    }
}

#[test]
fn async_wakeup_run_splits_turns_without_swallowing_previous_reply_or_idle_gap() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "review".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                entry_id: Some("entry-u1".into()),
                run_id: Some("run-1".into()),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("call-spawn"),
                name: "spawn_agent".into(),
                detail: Some("reviewer".into()),
                input: Some(SharedToolArgs::from_value(json!({"agent": "reviewer"}))),
                output: Some("spawned".into()),
                render_result: Some(Arc::new(json!({"isError": false}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(4_000),
                entry_id: Some("entry-t1".into()),
                run_id: Some("run-1".into()),
                tool_started_at_ms: Some(2_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Spawned reviewer in background.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text(
                    "Spawned reviewer in background.".into(),
                )],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(10_000),
                duration_ms: Some(2_000),
                stop_reason: Some("stop".into()),
                entry_id: Some("entry-a1".into()),
                run_id: Some("run-1".into()),
                text_phase: Some(TextPhase::FinalAnswer),
                ..Default::default()
            },
        },
        // Async subagent wake-up 488s later (no User message in between):
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Custom {
                entry: Arc::new(json!({
                    "customType": "agent_settled",
                    "content": "reviewer finished",
                    "timestamp": 500_000
                })),
                fallback: "[agent_settled]\nreviewer finished".into(),
                is_message: true,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(500_000),
                entry_id: Some("entry-sub-1".into()),
                run_id: Some("run-2".into()),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 4,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("call-read"),
                name: "read".into(),
                detail: Some("src/lib.rs".into()),
                input: Some(SharedToolArgs::from_value(json!({"path": "src/lib.rs"}))),
                output: Some("ok".into()),
                render_result: Some(Arc::new(json!({"isError": false}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(503_000),
                entry_id: Some("entry-t2".into()),
                run_id: Some("run-2".into()),
                tool_started_at_ms: Some(501_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 5,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Reviewer approved all changes.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text(
                    "Reviewer approved all changes.".into(),
                )],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(504_000),
                duration_ms: Some(2_000),
                stop_reason: Some("stop".into()),
                entry_id: Some("entry-a2".into()),
                run_id: Some("run-2".into()),
                text_phase: Some(TextPhase::FinalAnswer),
                ..Default::default()
            },
        },
    ];

    let runs = vec![
        TranscriptRunSummary {
            run_id: "run-1".into(),
            started_at_ms: 1_000,
            finished_at_ms: Some(12_000),
            outcome: TranscriptRunOutcome::Completed,
            entry_ids: vec!["entry-u1".into(), "entry-t1".into(), "entry-a1".into()],
            tool_start_times: BTreeMap::from([("call-spawn".into(), 2_000)]),
        },
        TranscriptRunSummary {
            run_id: "run-2".into(),
            started_at_ms: 500_000,
            finished_at_ms: Some(506_000),
            outcome: TranscriptRunOutcome::Completed,
            entry_ids: vec!["entry-sub-1".into(), "entry-t2".into(), "entry-a2".into()],
            tool_start_times: BTreeMap::from([("call-read".into(), 501_000)]),
        },
    ];
    reg.dispatch_tui_event(
        TuiLifecycleEvent::SessionLoaded {
            session_entries: &[],
            runs: &runs,
            entries: &entries,
        },
        600_000,
    );

    let host = MockHost::new(Arc::clone(&reg), entries);
    let text = layout_text(&host.run_layout());
    assert!(text.contains("▸ took 11s"), "first run duration:\n{text}");
    assert!(
        text.contains("Spawned reviewer in background."),
        "first run final reply must stay visible:\n{text}"
    );
    assert!(
        text.contains("▸ took 6s"),
        "second run must exclude idle gap:\n{text}"
    );
    assert!(
        text.contains("Reviewer approved all changes."),
        "second run final reply must stay visible:\n{text}"
    );
    assert!(
        !text.contains("8m"),
        "idle gap between runs must not inflate duration:\n{text}"
    );
}

#[test]
fn parallel_tool_intervals_from_run_summary_use_union_ms_on_replay() {
    assert_parallel_tool_interval_union(false, 0, false);
}

#[test]
fn legacy_parallel_tool_timestamps_replay_with_interval_union() {
    assert_parallel_tool_interval_union(true, 0, false);
}

#[test]
fn recovered_tools_do_not_count_the_gap_from_the_original_intent() {
    assert_parallel_tool_interval_union(false, 1_000, false);
}

#[test]
fn live_tool_timing_excludes_the_wait_before_execution() {
    assert_parallel_tool_interval_union(false, 1_000, true);
}

fn assert_parallel_tool_interval_union(
    legacy_batch_timestamps: bool,
    intent_lead_ms: i64,
    live: bool,
) {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        group_tools: true,
        ..TidyConfig::default()
    });
    let make_tool = |index: usize, id: &str, start_ms: i64, end_ms: i64| {
        let timestamp_ms = if legacy_batch_timestamps {
            2_000
        } else {
            end_ms
        };
        TranscriptEntry {
            index,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new(id),
                name: "read".into(),
                detail: Some(format!("{id}.rs").into()),
                input: Some(SharedToolArgs::from_value(
                    json!({"path": format!("{id}.rs")}),
                )),
                output: Some("fn x() {}".into()),
                render_result: Some(Arc::new(
                    json!({"isError": false, "timestamp": timestamp_ms}),
                )),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(timestamp_ms),
                duration_ms: Some((end_ms - start_ms) as u64),
                tool_started_at_ms: Some(start_ms - intent_lead_ms),
                entry_id: Some(format!("entry-{id}")),
                run_id: Some("run-par".into()),
                ..Default::default()
            },
        }
    };
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "read 3 files".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                entry_id: Some("entry-u".into()),
                run_id: Some("run-par".into()),
                ..Default::default()
            },
        },
        // Overlapping parallel tools: [2000, 5000] (3s), [2500, 6000] (3.5s), [3000, 4500] (1.5s)
        // Union = [2000, 6000] = 4s; naive sum would be 8s.
        make_tool(1, "t1", 2_000, 5_000),
        make_tool(2, "t2", 2_500, 6_000),
        make_tool(3, "t3", 3_000, 4_500),
        TranscriptEntry {
            index: 4,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Read all three.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("Read all three.".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(6_500),
                duration_ms: Some(1_500),
                stop_reason: Some("stop".into()),
                entry_id: Some("entry-a".into()),
                run_id: Some("run-par".into()),
                text_phase: Some(TextPhase::FinalAnswer),
                ..Default::default()
            },
        },
    ];
    let runs = vec![TranscriptRunSummary {
        run_id: "run-par".into(),
        started_at_ms: 1_000,
        finished_at_ms: (!live).then_some(8_000),
        outcome: if live {
            TranscriptRunOutcome::Running
        } else {
            TranscriptRunOutcome::Completed
        },
        entry_ids: vec![
            "entry-u".into(),
            "entry-t1".into(),
            "entry-t2".into(),
            "entry-t3".into(),
            "entry-a".into(),
        ],
        tool_start_times: BTreeMap::from([
            ("t1".into(), 2_000 - intent_lead_ms),
            ("t2".into(), 2_500 - intent_lead_ms),
            ("t3".into(), 3_000 - intent_lead_ms),
        ]),
    }];
    reg.dispatch_tui_event(
        TuiLifecycleEvent::SessionLoaded {
            session_entries: &[],
            runs: &runs,
            entries: &entries,
        },
        10_000,
    );

    if live {
        for entry in &entries[1..4] {
            let TranscriptEntryKind::Tool { id, name, .. } = &entry.kind else {
                unreachable!("tool fixture");
            };
            reg.dispatch_tui_event(
                TuiLifecycleEvent::Agent(&pi_core::AgentEvent::ToolExecutionStart {
                    tool_call_id: id.clone(),
                    tool_name: name.clone(),
                    args: pi_core::json::parse_raw_value(b"{}").unwrap(),
                }),
                entry.meta.tool_started_at_ms.unwrap(),
            );
        }
        // All tools start before any finishes; end events follow completion order.
        for index in [3, 1, 2] {
            let entry = &entries[index];
            let TranscriptEntryKind::Tool { id, name, .. } = &entry.kind else {
                unreachable!("tool fixture");
            };
            reg.dispatch_tui_event(
                TuiLifecycleEvent::Agent(&pi_core::AgentEvent::ToolExecutionEnd {
                    tool_call_id: id.clone(),
                    tool_name: name.clone(),
                    result: Arc::new(pi_core::ToolResult::text("done")),
                    is_error: false,
                    duration_ms: entry.meta.duration_ms,
                }),
                entry.meta.timestamp_ms.unwrap(),
            );
        }
    }
    let mut host = MockHost::new(Arc::clone(&reg), entries);
    host.is_running = live;
    host.now_ms = 8_000;
    let text = layout_text(&host.run_layout());
    if live {
        assert!(text.contains("4.0s"), "tool group duration:\n{text}");
    } else {
        assert!(text.contains("▸ took 7s"), "{text}");
    }
    assert!(
        text.contains("tools 4s"),
        "overlapping parallel tools should union to 4s, not sum to 8s:\n{text}"
    );
}

#[test]
fn tool_groups_split_across_run_boundaries_when_collapse_turns_is_off() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        collapse_turns: TidyCollapseTurns::Off,
        group_tools: true,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t1"),
                name: "read".into(),
                detail: Some("a.rs".into()),
                input: Some(SharedToolArgs::from_value(json!({"path": "a.rs"}))),
                output: Some("a".into()),
                render_result: Some(Arc::new(json!({"isError": false}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                run_id: Some("run-1".into()),
                tool_started_at_ms: Some(1_000),
                timestamp_ms: Some(2_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t2"),
                name: "read".into(),
                detail: Some("b.rs".into()),
                input: Some(SharedToolArgs::from_value(json!({"path": "b.rs"}))),
                output: Some("b".into()),
                render_result: Some(Arc::new(json!({"isError": false}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                run_id: Some("run-2".into()),
                tool_started_at_ms: Some(10_000),
                timestamp_ms: Some(11_000),
                ..Default::default()
            },
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let layout = host.run_layout();
    let text = layout_text(&layout);
    assert_eq!(
        layout.blocks.len(),
        2,
        "expected 2 separate tool groups:\n{text}"
    );
    assert_eq!(text.matches("1 call").count(), 2, "{text}");
    assert!(!text.contains("2 calls"), "{text}");
}

#[test]
fn text_phase_commentary_and_aborted_run_outcome_do_not_frame_as_final_reply() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "refactor module".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                entry_id: Some("u1".into()),
                run_id: Some("run-abort".into()),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Let me inspect the files first...".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text(
                    "Let me inspect the files first...".into(),
                )],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(2_000),
                duration_ms: Some(500),
                stop_reason: Some("stop".into()),
                entry_id: Some("a1".into()),
                run_id: Some("run-abort".into()),
                text_phase: Some(TextPhase::Commentary),
                ..Default::default()
            },
        },
    ];
    let run = TranscriptRunSummary {
        run_id: "run-abort".into(),
        started_at_ms: 1_000,
        finished_at_ms: Some(4_000),
        outcome: TranscriptRunOutcome::Aborted,
        entry_ids: vec!["u1".into(), "a1".into()],
        tool_start_times: BTreeMap::new(),
    };
    reg.dispatch_tui_event(
        TuiLifecycleEvent::SessionLoaded {
            session_entries: &[],
            runs: &[run],
            entries: &entries,
        },
        5_000,
    );
    let host = MockHost::new(Arc::clone(&reg), entries);
    let text = layout_text(&host.run_layout());
    assert!(text.contains("▸ took 3s"), "{text}");
    assert!(text.contains("interrupted"), "{text}");
    assert!(
        !text.contains("Let me inspect the files first..."),
        "aborted commentary must stay folded rather than framed as a final reply:\n{text}"
    );
}

#[test]
fn steering_user_within_same_run_splits_segments_with_accurate_timing() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        collapse_turns: TidyCollapseTurns::AfterRun,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "start task".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(1_000),
                entry_id: Some("u1".into()),
                run_id: Some("run-steer".into()),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t1"),
                name: "read".into(),
                detail: Some("a.rs".into()),
                input: Some(SharedToolArgs::from_value(json!({"path": "a.rs"}))),
                output: Some("a".into()),
                render_result: Some(Arc::new(json!({"isError": false}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(4_000),
                entry_id: Some("et1".into()),
                run_id: Some("run-steer".into()),
                tool_started_at_ms: Some(2_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 2,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Read a.rs.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("Read a.rs.".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(5_000),
                duration_ms: Some(2_000),
                stop_reason: Some("stop".into()),
                entry_id: Some("a1".into()),
                run_id: Some("run-steer".into()),
                text_phase: Some(TextPhase::FinalAnswer),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 3,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::User {
                text: "actually also check b.rs".into(),
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(10_000),
                entry_id: Some("u2".into()),
                run_id: Some("run-steer".into()),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 4,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("t2"),
                name: "read".into(),
                detail: Some("b.rs".into()),
                input: Some(SharedToolArgs::from_value(json!({"path": "b.rs"}))),
                output: Some("b".into()),
                render_result: Some(Arc::new(json!({"isError": false}))),
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(14_000),
                entry_id: Some("et2".into()),
                run_id: Some("run-steer".into()),
                tool_started_at_ms: Some(11_000),
                ..Default::default()
            },
        },
        TranscriptEntry {
            index: 5,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Assistant {
                text: "Checked b.rs too.".into(),
                thinking: "".into(),
                segments: vec![TranscriptAssistantSegment::Text("Checked b.rs too.".into())],
                streaming: false,
                error: None,
            },
            meta: TranscriptEntryMeta {
                timestamp_ms: Some(17_000),
                duration_ms: Some(3_000),
                stop_reason: Some("stop".into()),
                entry_id: Some("a2".into()),
                run_id: Some("run-steer".into()),
                text_phase: Some(TextPhase::FinalAnswer),
                ..Default::default()
            },
        },
    ];
    let run = TranscriptRunSummary {
        run_id: "run-steer".into(),
        started_at_ms: 1_000,
        finished_at_ms: Some(20_000),
        outcome: TranscriptRunOutcome::Completed,
        entry_ids: vec![
            "u1".into(),
            "et1".into(),
            "a1".into(),
            "u2".into(),
            "et2".into(),
            "a2".into(),
        ],
        tool_start_times: BTreeMap::from([("t1".into(), 2_000), ("t2".into(), 11_000)]),
    };
    reg.dispatch_tui_event(
        TuiLifecycleEvent::SessionLoaded {
            session_entries: &[],
            runs: &[run],
            entries: &entries,
        },
        25_000,
    );
    let host = MockHost::new(Arc::clone(&reg), entries);
    let text = layout_text(&host.run_layout());
    assert!(text.contains("▸ took 6s"), "first steered segment:\n{text}");
    assert!(
        text.contains("▸ took 10s"),
        "second steered segment:\n{text}"
    );
    assert!(text.contains("Read a.rs."), "{text}");
    assert!(text.contains("Checked b.rs too."), "{text}");
}

#[test]
fn tidy_tool_widget_renderer_wraps_tool_owned_and_extension_presenters() {
    let (_plugin, reg) = build_tidy_registry(TidyConfig {
        style: TidyStyle::Frame,
        group_tools: false,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let entries = vec![
        TranscriptEntry {
            index: 0,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("c-custom"),
                name: "grep".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"pattern": "hello"}))),
                output: Some("src/lib.rs:1: hello".into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: false,
            },
            meta: TranscriptEntryMeta::default(),
        },
        TranscriptEntry {
            index: 1,
            item_version: 0,
            meta_version: 0,
            kind: TranscriptEntryKind::Tool {
                id: ToolCallId::new("c-ext-bash"),
                name: "bash".into(),
                detail: None,
                input: Some(SharedToolArgs::from_value(json!({"command": "echo hi"}))),
                output: Some("custom-ext-body".into()),
                render_result: None,
                state: TranscriptToolState::Succeeded,
                started_elapsed_ms: None,
                expanded: false,
                preview_diff: None,
                has_extension_override: true,
            },
            meta: TranscriptEntryMeta::default(),
        },
    ];
    let host = MockHost::new(Arc::clone(&reg), entries);
    let text = layout_text(&host.run_layout());
    assert!(text.contains("╭─"), "tidy frame wraps tool:\n{text}");
    assert!(
        text.contains("stock:grep"),
        "tool-owned presenter output preserved inside tidy chrome:\n{text}"
    );
    assert!(
        text.contains("stock:bash"),
        "extension-overridden bash presenter preserved inside tidy chrome:\n{text}"
    );
    assert!(
        text.contains("custom-ext-body"),
        "extension-overridden body content preserved:\n{text}"
    );
}
