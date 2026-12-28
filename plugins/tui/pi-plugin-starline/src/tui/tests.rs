//! Unit tests for `pi-plugin-starline`'s Ratatui footer, hit-testing, plugin-owned runtime
//! state, settings overlay, and anchored pill popovers.

use std::sync::Arc;

use pi_contract::{
    ActivityId, ActivityLookup, ActivitySnapshot, ActivityStatus, ContextUsage,
    EmptyActivityLookup, ScopedModel,
};
use pi_core::{
    AssistantMessage, ContextBudget, ContextCategory, ContextCategoryUsage, ContextRequestUsage,
    Environment, Message, StopReason, ThinkingLevel, Usage, UsageCost,
};
use pi_tui_sdk::buffer::Buffer;
use pi_tui_sdk::layout::Rect;
use pi_tui_sdk::style::{Color, Style};
use pi_tui_sdk::text::Line;
use pi_tui_sdk::{
    DiffRenderRequest, MarkdownOpts, RenderedBlock, RenderedView, ThemeBgToken, ThemeToken,
    TuiAppearance, TuiCursor, TuiEffect, TuiHost, TuiKeyCode, TuiKeyEvent, TuiKeyModifiers,
    TuiLayoutEnv, TuiMouseButton, TuiMouseEvent, TuiMouseEventKind, TuiOverlay,
    TuiOverlayPlacement, TuiOverlayUpdate, TuiRegionWidget, TuiTheme,
};

use crate::config::{StarlineConfig, StarlineIconMode, StarlineSegment};
use crate::probes::{GitFileChange, GitProbeSnapshot, RuntimeProbeSnapshot};
use crate::runtime_state::StarlineRuntimeState;
use crate::runtime_state::test_support::{
    FakeSessionData, FakeSessionHost, assistant_usage_entry, test_model,
};

use super::footer::{StarlineEditorHint, StarlineFooterRegion};
use super::overlays::{PillPopoverOverlay, StarlineSettingsOverlay};
use super::state::StarlineUiState;

struct FakeTheme {
    ascii_only: bool,
}

impl TuiTheme for FakeTheme {
    fn appearance(&self) -> TuiAppearance {
        TuiAppearance::Dark
    }

    fn fg(&self, _token: ThemeToken) -> Style {
        Style::default().fg(Color::White)
    }

    fn fg_color(&self, _token: ThemeToken) -> Option<Color> {
        Some(Color::Cyan)
    }

    fn bg(&self, _token: ThemeBgToken) -> Option<Color> {
        Some(Color::Rgb(30, 34, 42))
    }

    fn resolve_color(&self, spec: &str) -> Option<Color> {
        if spec == "customMessageBg" {
            Some(Color::Rgb(30, 34, 42))
        } else {
            None
        }
    }

    fn rgb(&self, r: u8, g: u8, b: u8) -> Color {
        Color::Rgb(r, g, b)
    }

    fn quantize_256(&self) -> bool {
        false
    }

    fn ascii_only(&self) -> bool {
        self.ascii_only
    }
}

struct FakeHost {
    theme: FakeTheme,
    extension_statuses: Vec<(String, String)>,
}

impl TuiHost for FakeHost {
    fn theme(&self) -> &dyn TuiTheme {
        &self.theme
    }

    fn render_entry_default(&self, _index: usize, _width: usize) -> Option<RenderedBlock> {
        None
    }

    fn render_tool_body(
        &self,
        _index: usize,
        _width: usize,
        _expanded: bool,
        _unframed: bool,
    ) -> Option<RenderedView> {
        None
    }

    fn render_markdown(&self, _source: &str, _opts: MarkdownOpts<'_>) -> RenderedView {
        RenderedView::default()
    }

    fn render_diff(&self, _req: DiffRenderRequest<'_>) -> Option<Vec<Line<'static>>> {
        None
    }

    fn highlight_code(&self, _lang: &str, _source: &str) -> Vec<Line<'static>> {
        Vec::new()
    }

    fn render_latex(&self, _source: &str, _render_math: bool, _width: usize) -> Vec<Line<'static>> {
        Vec::new()
    }

    fn extension_statuses(&self) -> Vec<(String, String)> {
        self.extension_statuses.clone()
    }
}

fn buffer_text(buf: &Buffer) -> String {
    let mut out = String::new();
    for y in buf.area.y..buf.area.bottom() {
        for x in buf.area.x..buf.area.right() {
            out.push_str(buf[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

fn sample_runtime_with_config(cfg: StarlineConfig) -> (Arc<StarlineRuntimeState>, FakeSessionHost) {
    let runtime = Arc::new(StarlineRuntimeState::new(Arc::new(cfg)));
    let usage = Usage {
        input: 6_000,
        output: 2_500,
        cache_read: 4_000,
        cache_write: 0,
        total_tokens: 12_500,
        cost: UsageCost {
            input: 0.01,
            output: 0.02,
            cache_read: 0.002,
            cache_write: 0.0,
            total: 0.032,
            ..UsageCost::default()
        },
        ..Usage::default()
    };
    let mut model = test_model("openai-compatible", "gpt-5.6-sol", true, 200_000);
    // Exclude `minimal` so supported levels are `[off, low, medium, high]`.
    model.thinking_level_map.insert("minimal".to_string(), None);

    let host = FakeSessionHost::new(FakeSessionData {
        cwd: std::path::PathBuf::from("/Users/dev/work/pi-rs"),
        session_name: Some("starline-dev".to_string()),
        entries: vec![assistant_usage_entry(&usage)],
        context_usage: Some(ContextUsage {
            tokens: Some(48_000),
            context_window: 200_000,
            percent: Some(24.0),
        }),
        context_budget: Some(ContextBudget {
            context_window: Some(200_000),
            reserve_tokens: 16_000,
            free_tokens: Some(136_000),
            request: ContextRequestUsage {
                model: "gpt-5.6-sol".to_string(),
                estimated_tokens: 48_000,
                categories: vec![
                    ContextCategoryUsage {
                        category: ContextCategory::SystemPrompt,
                        tokens: 6_000,
                        items: Vec::new(),
                    },
                    ContextCategoryUsage {
                        category: ContextCategory::Messages,
                        tokens: 42_000,
                        items: Vec::new(),
                    },
                ],
                undeclared_mcp_tools: Vec::new(),
            },
        }),
        pending_messages: (vec!["Check error handling".to_string()], Vec::new()),
        current_model: Some(model),
        thinking_level: Some(ThinkingLevel::High),
        ..Default::default()
    });
    host.bind_to(&runtime);
    (runtime, host)
}

fn sample_runtime() -> Arc<StarlineRuntimeState> {
    sample_runtime_with_config(StarlineConfig::default()).0
}

fn sample_runtime_env() -> Environment {
    Environment::builder()
        .metadata("cwd", &"/Users/dev/work/pi-rs")
        .expect("cwd metadata")
        .build()
}

fn sample_env(runtime_env: &Environment) -> TuiLayoutEnv<'_> {
    TuiLayoutEnv {
        width: 120,
        pad: 1,
        tools_expanded: false,
        hide_thinking: false,
        is_running: false,
        animation_frame: 0,
        now_ms: 10_000,
        activities: &EmptyActivityLookup,
        density: pi_contract::PresentationDensity::Comfortable,
        icon_set: pi_contract::PresentationIconSet::Unicode,
        active_provider: "openai-compatible",
        active_model: "gpt-5.6-sol",
        expand_hint: "ctrl+o",
        code_block_indent: "  ",
        hyperlinks: false,
        show_images: false,
        expanded_tool_max_lines: None,
        metrics: Default::default(),
        env: runtime_env,
    }
}

#[test]
fn disabled_starline_reports_zero_height_for_clean_fallback() {
    let runtime = sample_runtime();
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let region = StarlineFooterRegion::new(ui_state);
    let runtime_env = sample_runtime_env();
    let env = sample_env(&runtime_env);
    let host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };
    assert_eq!(region.desired_height(100, &env, &host), 0);
}

#[test]
fn enabled_starline_renders_pills_hover_cursor_and_run_command_effects() {
    let cfg = StarlineConfig {
        enabled: true,
        icon_mode: StarlineIconMode::Ascii,
        ..StarlineConfig::default()
    };
    let (runtime, _) = sample_runtime_with_config(cfg);
    runtime
        .probes()
        .set_git_snapshot_for_test(Some(GitProbeSnapshot {
            cwd: "/Users/dev/work/pi-rs".to_string(),
            branch: Some("feat/native".to_string()),
            ahead: 2,
            behind: 0,
            staged: 1,
            modified: 1,
            untracked: 0,
            conflicted: 0,
            stashes: 1,
            changed_files: vec![GitFileChange {
                status: "M.".to_string(),
                path: "src/lib.rs".to_string(),
            }],
        }));
    runtime
        .probes()
        .set_runtime_snapshot_for_test(Some(RuntimeProbeSnapshot {
            cwd: "/Users/dev/work/pi-rs".to_string(),
            kind: "rust",
            version: Some("1.98.0".to_string()),
        }));
    let ui_state = Arc::new(StarlineUiState::new(runtime));

    let region = StarlineFooterRegion::new(Arc::clone(&ui_state));
    let runtime_env = sample_runtime_env();
    let env = sample_env(&runtime_env);
    let host = FakeHost {
        theme: FakeTheme { ascii_only: true },
        extension_statuses: vec![("ext".to_string(), "sync ok".to_string())],
    };

    assert_eq!(region.desired_height(120, &env, &host), 1);
    let area = Rect::new(0, 19, 120, 1);
    let mut buf = Buffer::empty(Rect::new(0, 0, 120, 20));
    region.render(area, &mut buf, &env, &host);

    let line = buffer_text(&buf);
    assert!(line.contains("gpt-5.6-sol"), "{line}");
    assert!(line.contains("high"), "{line}");
    assert!(line.contains("feat/native *2 ↑2 ≡1"), "{line}");
    assert!(
        !line.contains("rust 1.98.0"),
        "runtime pill should be hidden by default: {line}"
    );
    assert!(line.contains("24%"), "{line}");
    assert!(line.contains("1 queued"), "{line}");

    // Model pill is clickable -> Pointer hover + RunCommand("/model").
    let (model_x, _) = ui_state.anchor_for_segment(StarlineSegment::Model);
    assert_eq!(
        region.hover_cursor(model_x + 1, 0, area, &env, &host),
        TuiCursor::Pointer
    );
    let click_model = region.handle_mouse(
        TuiMouseEvent {
            kind: TuiMouseEventKind::Press,
            button: TuiMouseButton::Left,
            x: i32::from(model_x + 1),
            y: 0,
            screen_x: model_x + 1,
            screen_y: 19,
            width: 120,
            height: 1,
            shift: false,
            alt: false,
            ctrl: false,
            wheel_delta: None,
            click_count: None,
        },
        area,
        &env,
        &host,
    );
    assert_eq!(click_model, TuiEffect::RunCommand("/model".to_string()));

    // Context pill without a live launcher emits `/starline context` command.
    let (ctx_x, _) = ui_state.anchor_for_segment(StarlineSegment::Context);
    let click_ctx = region.handle_mouse(
        TuiMouseEvent {
            kind: TuiMouseEventKind::Press,
            button: TuiMouseButton::Left,
            x: i32::from(ctx_x + 1),
            y: 0,
            screen_x: ctx_x + 1,
            screen_y: 19,
            width: 120,
            height: 1,
            shift: false,
            alt: false,
            ctrl: false,
            wheel_delta: None,
            click_count: None,
        },
        area,
        &env,
        &host,
    );
    assert_eq!(
        click_ctx,
        TuiEffect::RunCommand("/starline context".to_string())
    );

    // Opting in to Runtime via live config renders the probed toolchain pill.
    ui_state
        .runtime()
        .with_config_mut(|c| c.segments.push(StarlineSegment::Runtime));
    let mut opt_in_buf = Buffer::empty(Rect::new(0, 0, 120, 20));
    region.render(area, &mut opt_in_buf, &env, &host);
    assert!(
        buffer_text(&opt_in_buf).contains("rust 1.98.0"),
        "explicitly enabled runtime pill should render"
    );
}

#[test]
fn plugin_hooks_track_tps_usage_and_populate_popover_and_editor_hint() {
    use pi_tui_sdk::TuiEditorHint;

    let cfg = StarlineConfig {
        enabled: true,
        show_editor_hint: true,
        ..StarlineConfig::default()
    };
    let (runtime, _) = sample_runtime_with_config(cfg);
    let ui_state = Arc::new(StarlineUiState::new(Arc::clone(&runtime)));
    let hint = StarlineEditorHint::new(Arc::clone(&ui_state));
    let runtime_env = sample_runtime_env();
    let env = sample_env(&runtime_env);
    let host = FakeHost {
        theme: FakeTheme { ascii_only: true },
        extension_statuses: Vec::new(),
    };

    // Simulate Plugin agent_start -> message_end -> agent_settled (2s, 160 output tokens => 80 t/s).
    runtime.on_agent_start(1_000);
    let msg = Message::Assistant(Arc::new(AssistantMessage {
        duration_ms: Some(2_000),
        ttft_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: Vec::new(),
        api: "openai-completions".to_string(),
        provider: pi_core::ProviderId::new("openai-compatible"),
        model: pi_core::ModelId::new("gpt-5.6-sol"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage {
            output: 160,
            total_tokens: 160,
            ..Usage::default()
        },
        stop_reason: StopReason::Stop,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: Some(true),
        timestamp_ms: 3_000,
    }));
    runtime.on_message_end(&msg, None, 3_000);
    runtime.on_agent_settled(None, 3_000, None, false);

    let snap = runtime.snapshot();
    assert!((snap.last_tps.unwrap() - 80.0).abs() < 0.1);
    assert!((snap.average_tps().unwrap() - 80.0).abs() < 0.1);
    assert_eq!(snap.last_turn_duration_ms, Some(2_000));
    assert_eq!(snap.tps_samples.len(), 1);

    // Editor hint reports context % and TPS directly from plugin-owned state.
    let hint_text = hint.hint(&env, &host).expect("editor hint active");
    assert!(hint_text.contains("ctx 24%"), "{hint_text}");
    assert!(hint_text.contains("80 t/s"), "{hint_text}");

    // Popover renders Context breakdown from SessionContext::context_budget().
    let pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Context, 4, 19);
    assert!(matches!(
        pop.placement(),
        TuiOverlayPlacement::Popover {
            outside_click: pi_tui_sdk::PopoverOutsideClick::DismissAndPassthroughExcept(_),
            ..
        }
    ));
    let mut buf = Buffer::empty(Rect::new(0, 0, 66, 14));
    pop.render(Rect::new(0, 0, 66, 14), &mut buf, &host);
    let pop_text = buffer_text(&buf);
    assert!(pop_text.contains("System prompt"), "{pop_text}");
    assert!(pop_text.contains("Autocompact buffer"), "{pop_text}");
    assert!(pop_text.contains("24.0%"), "{pop_text}");
}

#[test]
fn settings_overlay_previews_live_and_restores_on_cancel_or_emits_patch_on_save() {
    let runtime = sample_runtime();
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let mut overlay = StarlineSettingsOverlay::new(
        Arc::clone(&ui_state),
        Some("global".into()),
        "global".into(),
    );

    let area = Rect::new(0, 0, 72, 12);
    let upd = overlay.handle_key(
        TuiKeyEvent {
            code: TuiKeyCode::Char(' '),
            modifiers: TuiKeyModifiers::default(),
        },
        area,
    );
    assert!(matches!(upd, TuiOverlayUpdate::Handled));
    assert!(ui_state.config().enabled);

    let cancel = overlay.handle_key(
        TuiKeyEvent {
            code: TuiKeyCode::Esc,
            modifiers: TuiKeyModifiers::default(),
        },
        area,
    );
    assert!(matches!(cancel, TuiOverlayUpdate::Cancel));
    assert!(!ui_state.config().enabled);

    let mut overlay2 = StarlineSettingsOverlay::new(
        Arc::clone(&ui_state),
        Some("global".into()),
        "global".into(),
    );
    overlay2.handle_key(
        TuiKeyEvent {
            code: TuiKeyCode::Char(' '),
            modifiers: TuiKeyModifiers::default(),
        },
        area,
    );
    let done = overlay2.handle_key(
        TuiKeyEvent {
            code: TuiKeyCode::Enter,
            modifiers: TuiKeyModifiers::default(),
        },
        area,
    );
    match done {
        TuiOverlayUpdate::Complete(outcome) => {
            assert_eq!(outcome.target_scope.as_deref(), Some("global"));
            assert_eq!(outcome.patch.enabled, Some(true));
            assert!(outcome.patch.icon_mode.is_none());
        }
        other => panic!("expected Complete outcome, got {other:?}"),
    }
}

fn mouse_event(kind: TuiMouseEventKind, x: i32, y: i32, area: Rect) -> TuiMouseEvent {
    TuiMouseEvent {
        kind,
        button: TuiMouseButton::Left,
        x,
        y,
        screen_x: area.x.saturating_add(x.max(0) as u16),
        screen_y: area.y.saturating_add(y.max(0) as u16),
        width: area.width,
        height: area.height,
        shift: false,
        alt: false,
        ctrl: false,
        wheel_delta: None,
        click_count: None,
    }
}

#[test]
fn context_popover_renders_10x8_grid_and_live_fallback_without_context_budget() {
    use pi_core::ToolSpec;
    use serde_json::value::RawValue;

    let cfg = StarlineConfig {
        enabled: true,
        icon_mode: StarlineIconMode::Ascii,
        ..StarlineConfig::default()
    };
    let runtime = Arc::new(StarlineRuntimeState::new(Arc::new(cfg)));
    let raw_schema = Arc::from(
        RawValue::from_string(
            r#"{"type":"object","properties":{"path":{"type":"string"}}}"#.into(),
        )
        .unwrap(),
    );
    let make_tool = |name: &str, desc: &str| ToolSpec {
        name: name.to_string(),
        label: name.to_string(),
        description: desc.to_string(),
        parameters: Arc::clone(&raw_schema),
        output_schema: None,
        constrained_sampling: None,
        execution_mode: pi_core::ToolExecutionMode::Parallel,
        prompt_snippet: None,
        prompt_guidelines: Vec::new(),
    };
    let session_host = FakeSessionHost::new(FakeSessionData {
        current_model: Some(test_model("anthropic", "claude-sonnet-4", true, 200_000)),
        thinking_level: Some(ThinkingLevel::High),
        context_usage: None, // No model turn yet!
        context_budget: None,
        system_prompt: format!(
            "{}\n\n<project_context>\n{}\n</project_context>\n\n<skills>\n{}\n</skills>",
            "Base instructions. ".repeat(300),
            "AGENTS.md rules. ".repeat(200),
            "Skill catalog entry. ".repeat(150),
        ),
        all_tools: vec![
            make_tool("read", &"Read a file from disk. ".repeat(40)),
            make_tool("mcp__docs__search", &"Search docs via MCP. ".repeat(40)),
        ],
        active_tools: vec!["read".to_string(), "mcp__docs__search".to_string()],
        ..Default::default()
    });
    session_host.bind_to(&runtime);
    let ui_state = Arc::new(StarlineUiState::new(Arc::clone(&runtime)));

    // Footer pill displays estimated `~` percentage before turn 1 instead of `--`.
    let region = StarlineFooterRegion::new(Arc::clone(&ui_state));
    let runtime_env = sample_runtime_env();
    let env = sample_env(&runtime_env);
    let host = FakeHost {
        theme: FakeTheme { ascii_only: true },
        extension_statuses: Vec::new(),
    };
    let mut footer_buf = Buffer::empty(Rect::new(0, 0, 120, 1));
    region.render(Rect::new(0, 0, 120, 1), &mut footer_buf, &env, &host);
    let footer_text = buffer_text(&footer_buf);
    assert!(footer_text.contains("ctx ~"), "{footer_text}");

    // Popover renders 10x8 ASCII grid + per-module breakdown + "estimated, no turn yet" note.
    let pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Context, 4, 19);
    let mut buf = Buffer::empty(Rect::new(0, 0, 68, 15));
    pop.render(Rect::new(0, 0, 66, 14), &mut buf, &host);
    let text = buffer_text(&buf);
    assert!(text.contains("Context · ~"), "{text}");
    assert!(text.contains("System prompt"), "{text}");
    assert!(text.contains("Tools"), "{text}");
    assert!(text.contains("MCP tools"), "{text}");
    assert!(text.contains("Memory"), "{text}");
    assert!(text.contains("Skills"), "{text}");
    assert!(text.contains("Free space"), "{text}");
    assert!(text.contains("estimated, no turn yet"), "{text}");
    assert!(text.contains("S "), "expected ASCII grid cells:\n{text}");
    assert!(text.contains("· "), "expected ASCII free cells:\n{text}");

    // Nerd font mode renders Nerd Font category glyphs in grid & legend.
    ui_state
        .runtime()
        .with_config_mut(|c| c.icon_mode = StarlineIconMode::Nerd);
    let nerd_host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };
    let mut nerd_buf = Buffer::empty(Rect::new(0, 0, 68, 15));
    pop.render(Rect::new(0, 0, 66, 14), &mut nerd_buf, &nerd_host);
    let nerd_text = buffer_text(&nerd_buf);
    assert!(nerd_text.contains("󰒓"), "{nerd_text}");
    assert!(nerd_text.contains("󰝦"), "{nerd_text}");
}

#[test]
fn model_and_thinking_popovers_support_mouse_hover_click_and_keyboard_selection() {
    let (runtime, session_host) = sample_runtime_with_config(StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    });
    session_host.mutate(|d| {
        d.scoped_models = vec![
            ScopedModel {
                model: test_model("openai-compatible", "gpt-5.6-sol", true, 200_000),
                thinking_level: None,
            },
            ScopedModel {
                model: test_model("anthropic", "claude-sonnet-4", true, 200_000),
                thinking_level: Some(ThinkingLevel::Medium),
            },
        ];
    });

    let ui_state = Arc::new(StarlineUiState::new(Arc::clone(&runtime)));
    let host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };

    // --- Scoped Model picker popover ---
    let mut model_pop =
        PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Model, 2, 19);
    let area = Rect::new(0, 12, 58, 6);
    let mut buf = Buffer::empty(Rect::new(0, 0, 60, 20));
    model_pop.render(area, &mut buf, &host);
    let rendered = buffer_text(&buf);
    assert!(rendered.contains("gpt-5.6-sol"), "{rendered}");
    assert!(rendered.contains("claude-sonnet-4"), "{rendered}");
    assert!(rendered.contains("Open full /model selector"), "{rendered}");

    // Hovering row 1 (y = 2: top border=0, row0=1, row1=2) selects claude-sonnet-4 and requests Pointer cursor.
    let hover_ev = mouse_event(TuiMouseEventKind::Move, 4, 2, area);
    let hover = model_pop.handle_mouse(hover_ev.clone(), area);
    assert_eq!(hover, TuiOverlayUpdate::Handled);
    assert_eq!(model_pop.hover_cursor(hover_ev, area), TuiCursor::Pointer);
    assert_eq!(
        model_pop.hover_cursor(mouse_event(TuiMouseEventKind::Move, 4, 0, area), area),
        TuiCursor::Default
    );

    // Clicking row 1 atomically closes popover and emits Batch([/model ..., /thinking medium]).
    let click = model_pop.handle_mouse(mouse_event(TuiMouseEventKind::Press, 4, 2, area), area);
    assert_eq!(
        click,
        TuiOverlayUpdate::CompleteWithEffect(
            (),
            TuiEffect::Batch(vec![
                TuiEffect::RunCommand("/model anthropic/claude-sonnet-4".to_string()),
                TuiEffect::RunCommand("/thinking medium".to_string()),
            ])
        )
    );

    // Clicking the already-current model closes without running a command.
    let mut model_pop_cur =
        PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Model, 2, 19);
    let click_cur =
        model_pop_cur.handle_mouse(mouse_event(TuiMouseEventKind::Press, 4, 1, area), area);
    assert_eq!(click_cur, TuiOverlayUpdate::Complete(()));

    // Unscoped `available` models (> 8) display `+3 more — open /model` and clicking it runs `/model`.
    session_host.mutate(|d| {
        d.scoped_models.clear();
        d.available_models = (0..11)
            .map(|i| test_model("openai-compatible", &format!("model-{i}"), true, 128_000))
            .collect();
    });
    ui_state.bump_revision();
    let mut model_pop_more =
        PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Model, 2, 19);
    let wide_area = Rect::new(0, 6, 58, 12);
    let mut wide_buf = Buffer::empty(Rect::new(0, 0, 60, 20));
    model_pop_more.render(wide_area, &mut wide_buf, &host);
    let wide_rendered = buffer_text(&wide_buf);
    assert!(
        wide_rendered.contains("+3 more — open /model"),
        "{wide_rendered}"
    );
    // Row 9 (current model inserted at 0 + 8 available = 9 rows -> footer hint at row 9, local_y = 10).
    let click_more = model_pop_more.handle_mouse(
        mouse_event(TuiMouseEventKind::Press, 4, 10, wide_area),
        wide_area,
    );
    assert_eq!(
        click_more,
        TuiOverlayUpdate::CompleteWithEffect((), TuiEffect::RunCommand("/model".to_string()))
    );

    // --- Thinking picker popover ---
    let mut think_pop =
        PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Thinking, 20, 19);
    let t_area = Rect::new(16, 12, 34, 6);
    // Row 2 (y = 3: border=0, off=1, low=2, medium=3) -> `/thinking medium`.
    assert_eq!(
        think_pop.handle_mouse(mouse_event(TuiMouseEventKind::Move, 4, 3, t_area), t_area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        think_pop.handle_mouse(mouse_event(TuiMouseEventKind::Press, 4, 3, t_area), t_area),
        TuiOverlayUpdate::CompleteWithEffect(
            (),
            TuiEffect::RunCommand("/thinking medium".to_string())
        )
    );

    // Keyboard Up + Enter from pre-selected `high` (row 3) selects `medium` (row 2).
    let mut think_pop_kb =
        PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Thinking, 20, 19);
    assert_eq!(
        think_pop_kb.handle_key(TuiKeyEvent::plain(TuiKeyCode::Up), t_area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        think_pop_kb.handle_key(TuiKeyEvent::plain(TuiKeyCode::Enter), t_area),
        TuiOverlayUpdate::CompleteWithEffect(
            (),
            TuiEffect::RunCommand("/thinking medium".to_string())
        )
    );
}

#[test]
fn settings_overlay_supports_mouse_hover_click_wheel_and_header_buttons() {
    let runtime = sample_runtime();
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let mut overlay = StarlineSettingsOverlay::new(
        Arc::clone(&ui_state),
        Some("global".into()),
        "global".into(),
    );
    let area = Rect::new(0, 10, 72, 12);
    let host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };
    let mut buf = Buffer::empty(Rect::new(0, 0, 72, 22));
    overlay.render(area, &mut buf, &host);
    let rendered = buffer_text(&buf);
    assert!(rendered.contains("[Save]"), "{rendered}");
    assert!(rendered.contains("[Cancel]"), "{rendered}");

    // Moving over the already-selected row 0 is a no-op (no redraw storm).
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Move, 6, 3, area), area),
        TuiOverlayUpdate::Ignored
    );
    // Moving to row 1 changes selection (Handled), horizontal move stays Ignored, back to row 0 is Handled.
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Move, 6, 4, area), area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Move, 12, 4, area), area),
        TuiOverlayUpdate::Ignored
    );
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Move, 6, 3, area), area),
        TuiOverlayUpdate::Handled
    );
    // Clicking row 0 (`Enabled` at local_y = 3) toggles live config.
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Press, 6, 3, area), area),
        TuiOverlayUpdate::Handled
    );
    assert!(ui_state.config().enabled);

    // Mouse wheel scrolls down cleanly.
    let mut wheel = mouse_event(TuiMouseEventKind::Wheel, 6, 4, area);
    wheel.wheel_delta = Some(1);
    assert_eq!(overlay.handle_mouse(wheel, area), TuiOverlayUpdate::Handled);

    // Hovering `[Save]` highlights it (Handled), moving inside it is Ignored, leaving to hint row clears it (Handled).
    let save_x = i32::from(area.width - 1 - 8 - 1 - 3);
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Move, save_x, 1, area), area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        overlay.handle_mouse(
            mouse_event(TuiMouseEventKind::Move, save_x + 1, 1, area),
            area
        ),
        TuiOverlayUpdate::Ignored
    );
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Move, save_x, 2, area), area),
        TuiOverlayUpdate::Handled
    );
    // Re-hover and click `[Save]` on title row.
    assert_eq!(
        overlay.handle_mouse(mouse_event(TuiMouseEventKind::Move, save_x, 1, area), area),
        TuiOverlayUpdate::Handled
    );
    match overlay.handle_mouse(mouse_event(TuiMouseEventKind::Press, save_x, 1, area), area) {
        TuiOverlayUpdate::Complete(outcome) => {
            assert_eq!(outcome.patch.enabled, Some(true));
        }
        other => panic!("expected Complete on [Save] click, got {other:?}"),
    }

    // Click `[Cancel]` restores original config.
    let mut overlay2 = StarlineSettingsOverlay::new(
        Arc::clone(&ui_state),
        Some("global".into()),
        "global".into(),
    );
    overlay2.handle_mouse(mouse_event(TuiMouseEventKind::Press, 6, 3, area), area);
    assert!(!ui_state.config().enabled);
    let cancel_x = i32::from(area.width - 1 - 4);
    assert_eq!(
        overlay2.handle_mouse(
            mouse_event(TuiMouseEventKind::Press, cancel_x, 1, area),
            area
        ),
        TuiOverlayUpdate::Cancel
    );
    assert!(ui_state.config().enabled);
}

#[test]
fn starline_register_tui_only_marks_tui_active_and_allows_probes_when_launcher_is_available() {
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

    let enabled_cfg = StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    };

    let headless = crate::StarlinePlugin::new(enabled_cfg.clone());
    let mut headless_builder = pi_tui_sdk::TuiRegistryBuilder::new();
    headless_builder
        .register_plugin(
            pi_contract::PluginId::new("starline"),
            &headless,
            pi_tui_sdk::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();
    assert!(
        !headless.ui_state.is_tui_active(),
        "unavailable overlay launcher must not mark Starline TUI active"
    );
    assert!(
        !headless.probes_allowed(Some(pi_contract::SessionExecutionOrigin::User)),
        "background probes must stay suppressed outside interactive TUI"
    );

    let interactive = crate::StarlinePlugin::new(enabled_cfg);
    let mut interactive_builder = pi_tui_sdk::TuiRegistryBuilder::new();
    interactive_builder
        .register_plugin(
            pi_contract::PluginId::new("starline"),
            &interactive,
            pi_tui_sdk::TuiOverlayLauncher::new(Arc::new(NoopOverlayHost)),
        )
        .unwrap();
    assert!(interactive.ui_state.is_tui_active());
    assert!(interactive.probes_allowed(Some(pi_contract::SessionExecutionOrigin::User)));
    assert!(
        !interactive.probes_allowed(Some(pi_contract::SessionExecutionOrigin::Subagent)),
        "managed subagent sessions must never spawn Starline background probes"
    );
}

#[test]
fn fit_pills_to_width_drops_lowest_priority_preserving_display_order() {
    use super::footer::{RenderedPill, fit_pills_to_width};

    // Priorities: Model(0) < Context(1) < Git(5) < Cost(7) < ExtensionStatuses(12)
    let mk = |seg: StarlineSegment, text: &str| {
        RenderedPill::new(seg, text.to_string(), Color::Cyan, false)
    };
    let pills = vec![
        mk(StarlineSegment::Model, "gpt-5"),           // w = 7
        mk(StarlineSegment::Git, "main"),              // w = 6
        mk(StarlineSegment::Context, "24%"),           // w = 5
        mk(StarlineSegment::Cost, "$0.032"),           // w = 8
        mk(StarlineSegment::ExtensionStatuses, "ext"), // w = 5
    ];
    // Total = 7 + 1 + 6 + 1 + 5 + 1 + 8 + 1 + 5 = 35
    // Budget = 20 should drop ExtensionStatuses (p=12 -> total 29), then Cost (p=7 -> total 20).
    let fitted = fit_pills_to_width(pills.clone(), 20);
    let kept: Vec<StarlineSegment> = fitted.iter().map(|p| p.segment).collect();
    assert_eq!(
        kept,
        vec![
            StarlineSegment::Model,
            StarlineSegment::Git,
            StarlineSegment::Context,
        ]
    );

    // Extremely tight width still keeps the single highest-priority pill (Model).
    let minimal = fit_pills_to_width(pills, 3);
    assert_eq!(minimal.len(), 1);
    assert_eq!(minimal[0].segment, StarlineSegment::Model);
}

#[test]
fn popover_clamps_readonly_scroll_at_bottom_and_ignores_noop_picker_hover() {
    let (runtime, session_host) = sample_runtime_with_config(StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    });
    let changed_files: Vec<GitFileChange> = (0..12)
        .map(|i| GitFileChange {
            status: ".M".to_string(),
            path: format!("src/file_{i:02}.rs"),
        })
        .collect();
    runtime
        .probes()
        .set_git_snapshot_for_test(Some(GitProbeSnapshot {
            cwd: "/repo".to_string(),
            branch: Some("main".to_string()),
            modified: 12,
            changed_files,
            ..Default::default()
        }));
    session_host.mutate(|d| {
        d.available_models = vec![
            test_model("openai-compatible", "gpt-5.6-sol", true, 200_000),
            test_model("openai", "m2", true, 128_000),
        ];
    });

    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let host = FakeHost {
        theme: FakeTheme { ascii_only: true },
        extension_statuses: Vec::new(),
    };

    // 1. Read-only Git popover clamps scroll at `max_scroll` instead of accumulating overshoot.
    let mut git_pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Git, 0, 10);
    let area = Rect::new(0, 0, 48, 6); // 4 visible body rows out of 14 total lines -> max_scroll = 10
    let mut buf = Buffer::empty(area);
    git_pop.render(area, &mut buf, &host);

    for _ in 0..40 {
        git_pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Down), area);
    }
    let mut bottom_buf = Buffer::empty(area);
    git_pop.render(area, &mut bottom_buf, &host);
    let bottom_text = buffer_text(&bottom_buf);
    assert!(bottom_text.contains("src/file_11.rs"), "{bottom_text}");

    // One Up press immediately moves off the bottom line (no 30-tick dead zone).
    git_pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Up), area);
    let mut up_buf = Buffer::empty(area);
    git_pop.render(area, &mut up_buf, &host);
    let up_text = buffer_text(&up_buf);
    assert!(
        !up_text.contains("src/file_11.rs") && up_text.contains("src/file_10.rs"),
        "expected single Up press to scroll immediately:\n{up_text}"
    );

    // 2. Picker popover ignores redundant hover moves on the already-selected row.
    let mut model_pop =
        PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Model, 0, 10);
    let p_area = Rect::new(0, 0, 40, 6);
    assert_eq!(
        model_pop.handle_mouse(mouse_event(TuiMouseEventKind::Move, 4, 2, p_area), p_area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        model_pop.handle_mouse(mouse_event(TuiMouseEventKind::Move, 8, 2, p_area), p_area),
        TuiOverlayUpdate::Ignored
    );
}

struct TestActivityLookup(Vec<ActivitySnapshot>);

impl ActivityLookup for TestActivityLookup {
    fn get(&self, id: &ActivityId) -> Option<&ActivitySnapshot> {
        self.0.iter().find(|a| &a.id == id)
    }

    fn by_tool_call(&self, tool_call_id: &pi_core::ToolCallId) -> Option<&ActivitySnapshot> {
        self.0
            .iter()
            .find(|a| a.linked_tool_call_id.as_ref() == Some(tool_call_id))
    }

    fn all(&self) -> Vec<&ActivitySnapshot> {
        self.0.iter().collect()
    }
}

fn raw_detail(value: serde_json::Value) -> Arc<serde_json::value::RawValue> {
    Arc::from(serde_json::value::to_raw_value(&value).unwrap())
}

fn sample_mixed_activities() -> Vec<ActivitySnapshot> {
    vec![
        ActivitySnapshot {
            id: ActivityId::new("bg-1"),
            parent_id: None,
            linked_tool_call_id: Some(pi_core::ToolCallId::new("call-bash-1")),
            kind: "shell".to_string(),
            status: ActivityStatus::Running,
            status_bar_label: Some("bg-1: gh run watch 50119707730".to_string()),
            status_bar_compact_label: Some("bg-1".to_string()),
            started_at_ms: Some(1_000_000),
            updated_at_ms: Some(1_042_000),
            detail: Some(raw_detail(serde_json::json!({
                "taskId": "bg-1",
                "shell": "bash",
                "command": "gh run watch 50119707730",
                "outputPath": "/tmp/pi-bash-1.log",
                "previewTail": "step 1\nwatching run 50119707730",
                "exitCode": null,
                "timedOut": false
            }))),
        },
        ActivitySnapshot {
            id: ActivityId::new("scout-1"),
            parent_id: None,
            linked_tool_call_id: Some(pi_core::ToolCallId::new("call-sub-1")),
            kind: "subagent".to_string(),
            status: ActivityStatus::Running,
            status_bar_label: Some("scout: inspect runtime".to_string()),
            status_bar_compact_label: Some("scout".to_string()),
            started_at_ms: Some(1_010_000),
            updated_at_ms: Some(1_042_000),
            detail: None,
        },
        ActivitySnapshot {
            id: ActivityId::new("worker-2"),
            parent_id: None,
            linked_tool_call_id: Some(pi_core::ToolCallId::new("call-sub-2")),
            kind: "subagent".to_string(),
            status: ActivityStatus::Suspended,
            status_bar_label: Some("worker: paused refactor".to_string()),
            status_bar_compact_label: Some("worker".to_string()),
            started_at_ms: Some(1_020_000),
            updated_at_ms: Some(1_042_000),
            detail: Some(raw_detail(serde_json::json!({
                "suspendReason": "user requested pause"
            }))),
        },
    ]
}

#[test]
fn starline_activities_pill_and_popover_unify_shell_subagent_and_suspended_rows() {
    let (runtime, _host) = sample_runtime_with_config(StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    });
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let footer = StarlineFooterRegion::new(Arc::clone(&ui_state));
    let host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };
    let runtime_env = sample_runtime_env();
    let activities = TestActivityLookup(sample_mixed_activities());
    let mut env = sample_env(&runtime_env);
    env.now_ms = 1_042_000;
    env.activities = &activities;

    let footer_area = Rect::new(0, 0, 120, 1);
    let mut footer_buf = Buffer::empty(footer_area);
    footer.render(footer_area, &mut footer_buf, &env, &host);
    let footer_text = buffer_text(&footer_buf);
    assert!(
        footer_text.contains("3"),
        "expected unified footer pill showing 3 active tasks:\n{footer_text}"
    );

    let pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    let pop_area = Rect::new(0, 0, 64, 14);
    let mut pop_buf = Buffer::empty(pop_area);
    pop.render(pop_area, &mut pop_buf, &host);
    let pop_text = buffer_text(&pop_buf);
    assert!(
        pop_text.contains("Activities"),
        "expected Activities title when non-subagent rows are present:\n{pop_text}"
    );
    assert!(pop_text.contains("●"), "expected running icon:\n{pop_text}");
    assert!(
        pop_text.contains("‖"),
        "expected suspended icon:\n{pop_text}"
    );
    assert!(
        pop_text.contains("[shell]") && pop_text.contains("[subagent]"),
        "expected [shell] and [subagent] kind badges:\n{pop_text}"
    );
    assert!(
        pop_text.contains("/tmp/pi-bash-1.log") && pop_text.contains("watching run 50119707730"),
        "expected selected shell row output path and preview tail:\n{pop_text}"
    );
}

#[test]
fn starline_activities_popover_dispatches_shell_and_subagent_commands() {
    let (runtime, _host) = sample_runtime_with_config(StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    });
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let footer = StarlineFooterRegion::new(Arc::clone(&ui_state));
    let host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };
    let runtime_env = sample_runtime_env();
    let activities = TestActivityLookup(sample_mixed_activities());
    let mut env = sample_env(&runtime_env);
    env.now_ms = 1_042_000;
    env.activities = &activities;

    // Populate ui_state via footer render just like live runtime.
    let footer_area = Rect::new(0, 0, 120, 1);
    let mut footer_buf = Buffer::empty(footer_area);
    footer.render(footer_area, &mut footer_buf, &env, &host);

    let pop_area = Rect::new(0, 0, 64, 14);

    // Row 0: bg-1 (shell, running) -> 'x' stops, Enter/'l' opens log.
    let mut pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Char('x')), pop_area),
        TuiOverlayUpdate::CompleteWithEffect((), TuiEffect::RunCommand("/tasks stop bg-1".into()))
    );

    let mut pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Enter), pop_area),
        TuiOverlayUpdate::CompleteWithEffect((), TuiEffect::RunCommand("/tasks log bg-1".into()))
    );

    // Row 1: scout-1 (subagent, running) -> 'p' suspends, 'x' interrupts.
    let mut pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Down), pop_area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Char('p')), pop_area),
        TuiOverlayUpdate::CompleteWithEffect(
            (),
            TuiEffect::RunCommand(r#"/subagents:suspend {"target":"scout-1"}"#.into())
        )
    );

    let mut pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Down), pop_area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Char('x')), pop_area),
        TuiOverlayUpdate::CompleteWithEffect(
            (),
            TuiEffect::RunCommand(r#"/subagents:interrupt {"target":"scout-1"}"#.into())
        )
    );

    // Row 2: worker-2 (subagent, Suspended) -> 'r' resumes.
    let mut pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Down), pop_area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Down), pop_area),
        TuiOverlayUpdate::Handled
    );
    assert_eq!(
        pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Char('r')), pop_area),
        TuiOverlayUpdate::CompleteWithEffect(
            (),
            TuiEffect::RunCommand(r#"/subagents:resume {"target":"worker-2"}"#.into())
        )
    );
}

#[test]
fn starline_activities_reads_real_subagent_suspend_summary_and_pins_preview_with_many_rows() {
    let (runtime, _host) = sample_runtime_with_config(StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    });
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let footer = StarlineFooterRegion::new(Arc::clone(&ui_state));
    let host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };
    let runtime_env = sample_runtime_env();

    // Open popover while empty, then populate 15 rows (including a real pi-plugin-subagents
    // suspended snapshot using `lastReport.summary`).
    let mut pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    let mut rows = Vec::new();
    for i in 1..=14 {
        rows.push(ActivitySnapshot {
            id: ActivityId::new(format!("bg-{i}")),
            parent_id: None,
            linked_tool_call_id: None,
            kind: "shell".to_string(),
            status: ActivityStatus::Running,
            status_bar_label: Some(format!("bg-{i}: task {i}")),
            status_bar_compact_label: Some(format!("bg-{i}")),
            started_at_ms: Some(1_000_000),
            updated_at_ms: Some(1_372_000),
            detail: Some(raw_detail(serde_json::json!({
                "outputPath": format!("/tmp/bg-{i}.log"),
                "previewTail": format!("tail-output-{i}"),
            }))),
        });
    }
    rows.push(ActivitySnapshot {
        id: ActivityId::new("sub-paused"),
        parent_id: None,
        linked_tool_call_id: None,
        kind: "subagent".to_string(),
        status: ActivityStatus::Suspended,
        status_bar_label: Some("worker: gated action".to_string()),
        status_bar_compact_label: Some("worker".to_string()),
        started_at_ms: Some(1_000_000),
        updated_at_ms: Some(1_372_000),
        detail: Some(raw_detail(serde_json::json!({
            "lastReport": { "summary": "awaiting approval from owner" }
        }))),
    });
    let activities = TestActivityLookup(rows);
    let mut env = sample_env(&runtime_env);
    env.now_ms = 1_372_000;
    env.activities = &activities;
    let footer_area = Rect::new(0, 0, 120, 1);
    let mut footer_buf = Buffer::empty(footer_area);
    footer.render(footer_area, &mut footer_buf, &env, &host);

    // Popover opened empty -> now populated: bottom hint must reflect selected shell row AND
    // pinned preview must stay visible despite 15 rows exceeding popover height (12).
    let pop_area = Rect::new(0, 0, 64, 12);
    let mut buf1 = Buffer::empty(pop_area);
    pop.render(pop_area, &mut buf1, &host);
    let text1 = buffer_text(&buf1);
    assert!(
        text1.contains("6m12s") || text1.contains("6m 12s"),
        "expected formatted elapsed duration instead of raw seconds:\n{text1}"
    );
    assert!(
        text1.contains("/tmp/bg-1.log") && text1.contains("tail-output-1"),
        "expected pinned preview visible even with 15 rows:\n{text1}"
    );
    assert!(
        text1.contains("x stop"),
        "empty-to-populated popover must update bottom hint for row 0:\n{text1}"
    );

    // Press Up once to wrap to row 14 (sub-paused) and verify real `lastReport.summary` renders!
    pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Up), pop_area);
    let mut buf2 = Buffer::empty(pop_area);
    pop.render(pop_area, &mut buf2, &host);
    let text2 = buffer_text(&buf2);
    assert!(
        text2.contains("paused: awaiting approval from owner"),
        "expected real subagent lastReport.summary in pinned preview:\n{text2}"
    );
}

#[test]
fn codemode_activity_renders_bg_pill_and_supports_stop_and_log_popover_actions() {
    let (runtime, _host) = sample_runtime_with_config(StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    });
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let footer = StarlineFooterRegion::new(Arc::clone(&ui_state));
    let host = FakeHost {
        theme: FakeTheme { ascii_only: false },
        extension_statuses: Vec::new(),
    };
    let runtime_env = sample_runtime_env();

    let rows = vec![ActivitySnapshot {
        id: ActivityId::new("bg-3"),
        parent_id: None,
        linked_tool_call_id: None,
        kind: "codemode".to_string(),
        status: ActivityStatus::Running,
        status_bar_label: Some("bg-3: codemode (bash · 1/3 calls)".to_string()),
        status_bar_compact_label: Some("bg-3".to_string()),
        started_at_ms: Some(1_000_000),
        updated_at_ms: Some(1_005_000),
        detail: Some(raw_detail(serde_json::json!({
            "taskId": "bg-3",
            "outputPath": "/tmp/pi-codemode-bg3.log",
            "previewTail": "[call] start bash: cargo test",
            "runningCalls": ["bash"],
            "completedCalls": 1,
            "totalCalls": 3,
        }))),
    }];
    let activities = TestActivityLookup(rows);
    let mut env = sample_env(&runtime_env);
    env.now_ms = 1_005_000;
    env.activities = &activities;
    let footer_area = Rect::new(0, 0, 120, 1);
    let mut footer_buf = Buffer::empty(footer_area);
    footer.render(footer_area, &mut footer_buf, &env, &host);
    let footer_text = buffer_text(&footer_buf);
    assert!(
        footer_text.contains("bg:1") || footer_text.contains("󰆍 1"),
        "expected codemode activity to render as a bg pill:\n{footer_text}"
    );

    let mut pop = PillPopoverOverlay::new(Arc::clone(&ui_state), StarlineSegment::Subagents, 0, 10);
    let pop_area = Rect::new(0, 0, 68, 10);
    let mut buf = Buffer::empty(pop_area);
    pop.render(pop_area, &mut buf, &host);
    let pop_text = buffer_text(&buf);
    assert!(pop_text.contains("bg-3: codemode"));
    assert!(pop_text.contains("x stop · Enter log"));

    let stop = pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Char('x')), pop_area);
    assert!(matches!(
        stop,
        TuiOverlayUpdate::CompleteWithEffect((), TuiEffect::RunCommand(cmd)) if cmd == "/tasks stop bg-3"
    ));

    let log = pop.handle_key(TuiKeyEvent::plain(TuiKeyCode::Enter), pop_area);
    assert!(matches!(
        log,
        TuiOverlayUpdate::CompleteWithEffect((), TuiEffect::RunCommand(cmd)) if cmd == "/tasks log bg-3"
    ));
}

#[test]
fn session_start_uses_canonical_session_usage_including_adjustments() {
    let assistant_usage = Usage {
        input: 30,
        output: 20,
        cache_read: 70,
        cache_write: 0,
        total_tokens: 120,
        cost: UsageCost {
            total: 0.10,
            ..UsageCost::default()
        },
        ..Usage::default()
    };
    let canonical_usage = Usage {
        input: 60,
        output: 220,
        cache_read: 470,
        cache_write: 450,
        total_tokens: 1_200,
        cost: UsageCost {
            total: 1.60,
            ..UsageCost::default()
        },
        ..Usage::default()
    };
    let runtime = Arc::new(StarlineRuntimeState::new(Arc::new(
        StarlineConfig::default(),
    )));
    let fake_host = FakeSessionHost::new(FakeSessionData {
        entries: vec![assistant_usage_entry(&assistant_usage)],
        session_usage: Some(canonical_usage.clone()),
        current_model: Some(test_model("openai", "gpt-5.6-sol", true, 200_000)),
        ..FakeSessionData::default()
    });
    fake_host.bind_to(&runtime);

    let snap = runtime.snapshot();
    assert_eq!(snap.usage.total_tokens, canonical_usage.total_tokens);
    assert!((snap.usage.cost.total - 1.60).abs() < 1e-9);
    // Without JSONL entry scanning, session_start derives cache hit rate from canonical session usage
    // (470 / (60 + 470 + 450) = 47.96%); live TUI frames override via `TuiLayoutEnv.metrics`.
    let expected_rate = 470.0 / (60.0 + 470.0 + 450.0) * 100.0;
    assert!((snap.latest_cache_hit_rate.unwrap() - expected_rate).abs() < 0.01);
}

#[test]
fn tui_usage_recorded_event_updates_cost_pill_live_without_double_counting() {
    use pi_tui_sdk::TuiLifecycleEvent;

    let initial_usage = Usage {
        input: 30,
        output: 20,
        cache_read: 70,
        cache_write: 0,
        total_tokens: 120,
        cost: UsageCost {
            total: 0.10,
            ..UsageCost::default()
        },
        ..Usage::default()
    };
    let subagent_delta = Usage {
        input: 30,
        output: 200,
        cache_read: 400,
        cache_write: 450,
        total_tokens: 1_080,
        cost: UsageCost {
            total: 1.50,
            ..UsageCost::default()
        },
        ..Usage::default()
    };
    let combined_usage = Usage {
        input: 60,
        output: 220,
        cache_read: 470,
        cache_write: 450,
        total_tokens: 1_200,
        cost: UsageCost {
            total: 1.60,
            ..UsageCost::default()
        },
        ..Usage::default()
    };

    let runtime = Arc::new(StarlineRuntimeState::new(Arc::new(StarlineConfig {
        enabled: true,
        ..StarlineConfig::default()
    })));
    let fake_host = FakeSessionHost::new(FakeSessionData {
        entries: vec![assistant_usage_entry(&initial_usage)],
        session_usage: Some(initial_usage),
        current_model: Some(test_model("openai", "gpt-5.6-sol", true, 200_000)),
        ..FakeSessionData::default()
    });
    fake_host.bind_to(&runtime);
    let ui_state = Arc::new(StarlineUiState::new(Arc::clone(&runtime)));
    let footer = StarlineFooterRegion::new(Arc::clone(&ui_state));
    let rev_before = footer.revision();

    // Subagent commits adjustment to session ledger, then TUI forwards UsageRecorded.
    fake_host.mutate(|data| data.session_usage = Some(combined_usage.clone()));
    footer.on_tui_event(TuiLifecycleEvent::UsageRecorded(&subagent_delta), 2_000);
    // Duplicate / already-reflected event must stay idempotent when session.usage() is authoritative.
    footer.on_tui_event(TuiLifecycleEvent::UsageRecorded(&subagent_delta), 2_001);

    assert!(footer.revision() > rev_before);
    let snap = runtime.snapshot();
    assert_eq!(snap.usage.total_tokens, combined_usage.total_tokens);
    assert!((snap.usage.cost.total - 1.60).abs() < 1e-9);

    let runtime_env = sample_runtime_env();
    let env = sample_env(&runtime_env);
    let host = FakeHost {
        theme: FakeTheme { ascii_only: true },
        extension_statuses: Vec::new(),
    };
    let area = Rect::new(0, 0, 120, 1);
    let mut buf = Buffer::empty(area);
    footer.render(area, &mut buf, &env, &host);
    let rendered = buffer_text(&buf);
    assert!(
        rendered.contains("$1.600"),
        "expected cost pill to reflect subagent usage live:\n{rendered}"
    );
}

#[test]
fn tool_result_message_end_accumulates_tool_usage() {
    let (runtime, _) = sample_runtime_with_config(StarlineConfig::default());
    let before = runtime.snapshot().usage.clone();
    let tool_usage = Usage {
        input: 100,
        output: 50,
        cache_read: 200,
        cache_write: 150,
        total_tokens: 500,
        cost: UsageCost {
            total: 0.05,
            ..UsageCost::default()
        },
        ..Usage::default()
    };
    let msg = Message::ToolResult(Arc::new(pi_core::ToolResultMessage {
        tool_call_id: pi_core::ToolCallId::new("call-1"),
        tool_name: "codemode".to_string(),
        content: Vec::new(),
        details: None,
        usage: Some(Box::new(tool_usage.clone())),
        added_tool_names: None,
        is_error: false,
        duration_ms: Some(25),
        timestamp_ms: 2_000,
    }));
    runtime.on_message_end(&msg, None, 2_000);

    let after = runtime.snapshot().usage.clone();
    assert_eq!(
        after.total_tokens,
        before.total_tokens + tool_usage.total_tokens
    );
    assert!((after.cost.total - (before.cost.total + 0.05)).abs() < 1e-9);
}

#[test]
fn starline_renders_pills_from_tui_layout_env_metrics_without_jsonl_hooks() {
    let cfg = StarlineConfig {
        enabled: true,
        icon_mode: StarlineIconMode::Ascii,
        segments: vec![
            StarlineSegment::Model,
            StarlineSegment::Thinking,
            StarlineSegment::Git,
            StarlineSegment::Context,
            StarlineSegment::Cost,
            StarlineSegment::Queue,
            StarlineSegment::Session,
        ],
        ..StarlineConfig::default()
    };
    let runtime = Arc::new(StarlineRuntimeState::new(Arc::new(cfg)));
    let ui_state = Arc::new(StarlineUiState::new(runtime));
    let footer = StarlineFooterRegion::new(ui_state);
    let host = FakeHost {
        theme: FakeTheme { ascii_only: true },
        extension_statuses: Vec::new(),
    };
    let activities = EmptyActivityLookup;
    let env_store = Environment::default();
    let mut env = TuiLayoutEnv {
        width: 160,
        pad: 0,
        tools_expanded: false,
        hide_thinking: false,
        is_running: false,
        animation_frame: 0,
        now_ms: 10_000,
        activities: &activities,
        density: pi_tui_sdk::PresentationDensity::Comfortable,
        icon_set: pi_tui_sdk::PresentationIconSet::Ascii,
        active_provider: "anthropic",
        active_model: "claude-sonnet-4",
        expand_hint: "",
        code_block_indent: "",
        hyperlinks: false,
        show_images: false,
        expanded_tool_max_lines: None,
        metrics: pi_tui_sdk::TuiSessionMetrics {
            usage: Usage {
                input: 1_000,
                output: 500,
                cache_read: 4_000,
                cache_write: 0,
                total_tokens: 5_500,
                cost: UsageCost {
                    total: 0.123,
                    ..UsageCost::default()
                },
                ..Usage::default()
            },
            cache_hit_rate: Some(80.0),
            context_tokens: Some(50_000),
            context_window: Some(200_000),
            git_branch: Some("feat/metrics".to_string()),
            session_name: Some("sprint-plan".to_string()),
            workspace_preset: None,
            thinking_level: Some(ThinkingLevel::High),
            queued_count: Some(3),
        },
        env: &env_store,
    };

    let area = Rect::new(0, 0, 160, 1);
    let mut buf = Buffer::empty(area);
    footer.render(area, &mut buf, &env, &host);

    let rendered: String = (0..area.width).map(|x| buf[(x, 0)].symbol()).collect();
    assert!(
        rendered.contains("claude-sonnet-4"),
        "missing model: {rendered}"
    );
    assert!(
        rendered.contains("high"),
        "missing thinking from env.metrics: {rendered}"
    );
    assert!(
        rendered.contains("feat/metrics"),
        "missing git_branch from env.metrics: {rendered}"
    );
    assert!(
        rendered.contains("25%"),
        "missing context pct from env.metrics: {rendered}"
    );
    assert!(
        rendered.contains("$0.123"),
        "missing cost from env.metrics: {rendered}"
    );
    assert!(
        rendered.contains("80%"),
        "missing cache hit rate from env.metrics: {rendered}"
    );
    assert!(
        rendered.contains("3 queued"),
        "missing queued_count from env.metrics: {rendered}"
    );
    assert!(
        rendered.contains("sprint-plan"),
        "missing session_name from env.metrics: {rendered}"
    );

    // Ensure env stays valid after borrow check
    env.metrics.queued_count = Some(0);
}

#[test]
fn authoritative_zero_queued_count_clears_stale_queue_and_workspace_preset_renders_from_metrics() {
    use crate::StarlinePlugin;
    use crate::runtime_state::test_support::{FakeSessionData, FakeSessionHost};

    let cfg = StarlineConfig {
        enabled: true,
        segments: vec![StarlineSegment::Cwd, StarlineSegment::Queue],
        ..StarlineConfig::default()
    };
    let plugin = StarlinePlugin::new(cfg);
    let runtime = Arc::clone(&plugin.runtime_state);
    // Simulate stale runtime pending messages while host metrics report authoritative 0 queued.
    let fake_host = FakeSessionHost::new(FakeSessionData {
        pending_messages: (
            vec!["stale-steer".to_owned()],
            vec!["stale-follow".to_owned()],
        ),
        header: Some(
            serde_json::value::RawValue::from_string(
                r#"{"pi-rs.workspace":{"preset":"monorepo"}}"#.to_owned(),
            )
            .unwrap()
            .into(),
        ),
        ..FakeSessionData::default()
    });
    fake_host.bind_to(&runtime);
    assert_eq!(
        plugin.session_snapshot().workspace_preset.as_deref(),
        Some("monorepo"),
        "on_session_start must preserve workspace_preset from session header instead of wiping it to None"
    );

    let footer = StarlineFooterRegion::new(Arc::clone(&plugin.ui_state));
    let host = FakeHost {
        theme: FakeTheme { ascii_only: true },
        extension_statuses: Vec::new(),
    };
    let activities = EmptyActivityLookup;
    let env_store = Environment::default();
    let env = TuiLayoutEnv {
        width: 120,
        pad: 0,
        tools_expanded: false,
        hide_thinking: false,
        is_running: false,
        animation_frame: 0,
        now_ms: 10_000,
        activities: &activities,
        density: pi_tui_sdk::PresentationDensity::Comfortable,
        icon_set: pi_tui_sdk::PresentationIconSet::Ascii,
        active_provider: "anthropic",
        active_model: "claude-sonnet-4",
        expand_hint: "",
        code_block_indent: "",
        hyperlinks: false,
        show_images: false,
        expanded_tool_max_lines: None,
        metrics: pi_tui_sdk::TuiSessionMetrics {
            workspace_preset: Some("attached-preset".to_owned()),
            queued_count: Some(0),
            ..Default::default()
        },
        env: &env_store,
    };

    let area = Rect::new(0, 0, 120, 1);
    let mut buf = Buffer::empty(area);
    footer.render(area, &mut buf, &env, &host);
    let rendered: String = (0..area.width).map(|x| buf[(x, 0)].symbol()).collect();
    assert!(
        !rendered.contains("queued"),
        "authoritative Some(0) queued_count must suppress stale queued pill: {rendered}"
    );
    assert!(
        rendered.contains("[attached-preset]"),
        "workspace_preset from env.metrics must render in Cwd pill: {rendered}"
    );
}
