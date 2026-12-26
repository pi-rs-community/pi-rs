use std::sync::Arc;

use pi_core::{PluginId, ToolCallId};
use pi_plugin::{
    EmptyActivityLookup, FrameStyle, Presentation, PresentationDensity, PresentationIconSet,
    PresentationPreferences, PresentationRegistry, SemanticColor, StyleColor,
    ToolPresentationContext, ToolPresenter, ViewSpan,
};
use ratatui::style::Color;
use ratatui::text::Line;
use serde_json::{Value, json};

use super::*;

#[allow(clippy::too_many_arguments)]
fn render_builtin_tool(
    presenters: &PresentationRegistry,
    name: &str,
    args: &Value,
    render_result: Option<&Value>,
    fallback_output: Option<&str>,
    preview: Option<&Value>,
    is_error: bool,
    expanded: bool,
    preferences: PresentationPreferences,
    theme: &theme::Theme,
) -> super::view::RenderedTranscriptItem {
    let call_id = ToolCallId::new("call-presenter-test");
    let empty = EmptyActivityLookup;
    let duration_ms = render_result
        .and_then(|res| res.get("durationMs"))
        .and_then(Value::as_f64);
    let doc = presenters
        .present_tool(&ToolPresentationContext {
            tool_call_id: &call_id,
            tool_name: name,
            args,
            fallback_detail: None,
            fallback_output,
            render_result,
            preview,
            is_pending: false,
            is_running: false,
            is_error,
            error_message: is_error.then_some("tool failed"),
            duration_ms,
            cwd: "/workspace",
            expanded,
            expand_hint: "ctrl+o",
            width: 80,
            activities: &empty,
            preferences,
        })
        .unwrap_or_else(|| panic!("expected presenter for tool `{name}`"));
    super::presentation::render_presentation(
        &doc,
        &super::presentation::PresentationRenderCtx {
            pad: 1,
            width: 80,
            expand_hint: "ctrl+o",
            code_indent: "  ",
            hyperlinks: false,
            mermaid_mode: pi_settings::MermaidModeSetting::Off,
            show_images: true,
            animation_frame: 0,
            preferences,
            theme,
        },
    )
}

fn join_lines(lines: &[Line<'static>]) -> String {
    lines
        .iter()
        .map(Line::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn coding_tool_presenters_cover_all_nine_builtin_tools_with_pi_parity() {
    let presenters = pi_coding::builtin_tool_presenters();
    let theme = theme::Theme::builtin_dark();
    let prefs = PresentationPreferences::default();

    for tool in [
        "read",
        "write",
        "edit",
        "hashline_edit",
        "bash",
        "powershell",
        "grep",
        "find",
        "ls",
    ] {
        assert!(
            presenters.has_tool_presenter(tool),
            "missing presenter for `{tool}`"
        );
        let expects_activities = matches!(tool, "bash" | "powershell");
        assert_eq!(
            presenters.tool_presenter_uses_activities(tool),
            expects_activities,
            "unexpected activity subscription for coding tool `{tool}`"
        );
    }

    // 1. edit & hashline_edit show diff even when collapsed and honor streaming preview
    let edit_args = json!({ "path": "src/main.rs", "edits": [{ "oldText": "a", "newText": "b" }] });
    let edit_res = json!({
        "content": [{ "type": "text", "text": "Successfully replaced 1 block(s)" }],
        "details": { "diff": "-1 a\n+1 b", "firstChangedLine": 1 }
    });
    let edit_card = render_builtin_tool(
        &presenters,
        "edit",
        &edit_args,
        Some(&edit_res),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let edit_text = join_lines(&edit_card.lines);
    assert!(edit_text.contains("edit src/main.rs"), "{edit_text}");
    assert!(edit_text.contains("-1 a"), "{edit_text}");
    assert!(edit_text.contains("+1 b"), "{edit_text}");
    assert_eq!(
        edit_card.background,
        theme.bg_color(theme::BgToken::ToolSuccessBg)
    );

    let hashline_preview = json!({ "diff": "-4 old\n+4 new" });
    let hashline_card = render_builtin_tool(
        &presenters,
        "hashline_edit",
        &json!({ "path": "src/lib.rs" }),
        None,
        None,
        Some(&hashline_preview),
        false,
        false,
        prefs,
        &theme,
    );
    let hashline_text = join_lines(&hashline_card.lines);
    assert!(
        hashline_text.contains("hashline_edit src/lib.rs"),
        "{hashline_text}"
    );
    assert!(hashline_text.contains("+4 new"), "{hashline_text}");

    // 2. write truncates collapsed code to 10 lines with total count hint
    let content = (1..=14)
        .map(|i| format!("let x_{i} = {i};"))
        .collect::<Vec<_>>()
        .join("\n");
    let write_card = render_builtin_tool(
        &presenters,
        "write",
        &json!({ "path": "lib.rs", "content": content }),
        None,
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let write_text = join_lines(&write_card.lines);
    assert!(write_text.contains("let x_10 = 10;"), "{write_text}");
    assert!(!write_text.contains("let x_14 = 14;"), "{write_text}");
    assert!(
        write_text.contains("4 more lines, 14 total"),
        "{write_text}"
    );

    // 3. bash & powershell tail-truncate output and display duration
    let bash_out = (1..=8)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    let bash_res =
        json!({ "content": [{ "type": "text", "text": bash_out }], "durationMs": 1400.0 });
    let bash_card = render_builtin_tool(
        &presenters,
        "bash",
        &json!({ "command": "cargo test" }),
        Some(&bash_res),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let bash_text = join_lines(&bash_card.lines);
    assert!(bash_text.contains("$ cargo test"), "{bash_text}");
    assert!(bash_text.contains("3 earlier lines"), "{bash_text}");
    assert!(bash_text.contains("line 8"), "{bash_text}");
    assert!(!bash_text.contains("line 1\n"), "{bash_text}");
    assert!(bash_text.contains("Took 1.4s"), "{bash_text}");

    let ps_card = render_builtin_tool(
        &presenters,
        "powershell",
        &json!({ "command": "Get-ChildItem" }),
        Some(&json!({ "content": [{ "type": "text", "text": "Cargo.toml" }] })),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let ps_text = join_lines(&ps_card.lines);
    assert!(ps_text.contains("PS> Get-ChildItem"), "{ps_text}");
    assert!(ps_text.contains("Cargo.toml"), "{ps_text}");

    // 4. read classifies skill compactly when collapsed and reserves 10 image rows when image present
    let skill_card = render_builtin_tool(
        &presenters,
        "read",
        &json!({ "path": "/workspace/.pi/skills/demo-skill/SKILL.md" }),
        Some(&json!({ "content": [{ "type": "text", "text": "# Demo Skill" }] })),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let skill_text = join_lines(&skill_card.lines);
    assert!(skill_text.contains("[skill] demo-skill"), "{skill_text}");
    assert!(skill_text.contains("(ctrl+o to expand)"), "{skill_text}");

    let image_card = render_builtin_tool(
        &presenters,
        "read",
        &json!({ "path": "diagram.png" }),
        Some(&json!({
            "content": [{ "type": "image", "mimeType": "image/png", "data": "iVBORw0KGgo=" }]
        })),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    assert_eq!(image_card.images.len(), 1);
    assert_eq!(image_card.images[0].height, 10);

    // 5. grep, find, ls format headers and truncation warnings
    let grep_card = render_builtin_tool(
        &presenters,
        "grep",
        &json!({ "pattern": "ToolPresenter", "path": "crates", "glob": "*.rs", "limit": 20 }),
        Some(&json!({
            "content": [{ "type": "text", "text": "crates/pi-plugin/src/presentation.rs:1" }],
            "details": { "matchLimitReached": 20 }
        })),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let grep_text = join_lines(&grep_card.lines);
    assert!(
        grep_text.contains("grep /ToolPresenter/ in crates (*.rs) limit 20"),
        "{grep_text}"
    );
    assert!(
        grep_text.contains("[Truncated: 20 matches limit]"),
        "{grep_text}"
    );

    let find_card = render_builtin_tool(
        &presenters,
        "find",
        &json!({ "pattern": "*.rs", "path": "apps", "limit": 10 }),
        Some(&json!({
            "content": [{ "type": "text", "text": "apps/pi-cli/src/main.rs" }],
            "details": { "resultLimitReached": 10 }
        })),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let find_text = join_lines(&find_card.lines);
    assert!(
        find_text.contains("find *.rs in apps (limit 10)"),
        "{find_text}"
    );
    assert!(
        find_text.contains("[Truncated: 10 results limit]"),
        "{find_text}"
    );

    let ls_card = render_builtin_tool(
        &presenters,
        "ls",
        &json!({ "path": "crates", "limit": 5 }),
        Some(&json!({
            "content": [{ "type": "text", "text": "pi-core/\npi-plugin/" }],
            "details": { "entryLimitReached": 5 }
        })),
        None,
        None,
        false,
        false,
        prefs,
        &theme,
    );
    let ls_text = join_lines(&ls_card.lines);
    assert!(ls_text.contains("ls crates (limit 5)"), "{ls_text}");
    assert!(
        ls_text.contains("[Truncated: 5 entries limit]"),
        "{ls_text}"
    );
}

#[test]
fn presentation_density_and_ascii_icon_set_affect_coding_and_subagent_cards() {
    let presenters = pi_coding::builtin_tool_presenters();
    let theme = theme::Theme::builtin_dark();

    // Compact density tightens write preview from 10 -> 5 lines and drops boxed outer padding lines.
    let content = (1..=12)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    let comfortable = render_builtin_tool(
        &presenters,
        "write",
        &json!({ "path": "notes.txt", "content": content }),
        None,
        None,
        None,
        false,
        false,
        PresentationPreferences {
            density: PresentationDensity::Comfortable,
            icon_set: PresentationIconSet::Unicode,
        },
        &theme,
    );
    let compact = render_builtin_tool(
        &presenters,
        "write",
        &json!({ "path": "notes.txt", "content": content }),
        None,
        None,
        None,
        false,
        false,
        PresentationPreferences {
            density: PresentationDensity::Compact,
            icon_set: PresentationIconSet::Ascii,
        },
        &theme,
    );
    let comfortable_text = join_lines(&comfortable.lines);
    let compact_text = join_lines(&compact.lines);
    assert!(
        comfortable_text.contains("2 more lines, 12 total"),
        "{comfortable_text}"
    );
    assert!(
        compact_text.contains("7 more lines, 12 total"),
        "{compact_text}"
    );
    assert!(
        compact.lines.len() < comfortable.lines.len(),
        "compact card ({}) should be shorter than comfortable card ({})",
        compact.lines.len(),
        comfortable.lines.len()
    );

    // ASCII icon set replaces Unicode box-drawing rails/spinners/glyphs in subagent cards.
    let mut app = demo_app();
    let runtime = pi_runtime::PiRuntime::builder()
        .plugin(pi_plugin_subagents::SubagentsPlugin::default())
        .build()
        .expect("build runtime");
    app.host.presenters = runtime.presenters();
    app.transcript.items.replace_all(vec![TranscriptItem::Tool {
        id: ToolCallId::new("call-sub-ascii"),
        name: "list_agents".to_string(),
        detail: None,
        input: Some("{}".to_string()),
        output: None,
        render_result: Some(json!({
            "content": [],
            "details": {
                "agents": [{
                    "id": "ag-1",
                    "agent": "scout",
                    "state": "idle",
                    "lastReport": { "outcome": "succeeded", "summary": "done", "truncated": false }
                }]
            }
        })),
        state: ToolState::Succeeded,
    }]);

    app.host.ui_settings.presentation_icon_set = pi_settings::PresentationIconSetSetting::Unicode;
    let unicode_screen = render_app(&app, 90, 12);
    assert!(unicode_screen.contains('◈'), "{unicode_screen}");
    assert!(unicode_screen.contains('└'), "{unicode_screen}");

    app.host.ui_settings.presentation_icon_set = pi_settings::PresentationIconSetSetting::Ascii;
    let ascii_screen = render_app(&app, 90, 12);
    assert!(ascii_screen.contains("* subagents"), "{ascii_screen}");
    assert!(ascii_screen.contains("`- + scout"), "{ascii_screen}");
    assert!(!ascii_screen.contains('◈'), "{ascii_screen}");
    assert!(!ascii_screen.contains('└'), "{ascii_screen}");
}

#[test]
fn settings_cycle_updates_presentation_density_and_icon_set_and_persists_to_disk() {
    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let cwd = dir.path().join("project");
    std::fs::create_dir_all(&cwd).unwrap();

    let mut app = demo_app();
    app.host.agent_dir = Some(agent_dir.clone());
    app.session.cwd = cwd.display().to_string();

    assert_eq!(
        app.host
            .ui_settings
            .value_label(settings_view::SettingRowKind::PresentationDensity, "high"),
        "comfortable"
    );
    assert_eq!(
        app.host
            .ui_settings
            .value_label(settings_view::SettingRowKind::PresentationIconSet, "high"),
        "unicode"
    );

    let density_update = app
        .host
        .ui_settings
        .cycle_row(settings_view::SettingRowKind::PresentationDensity)
        .expect("density update");
    app.persist_ui_setting(density_update);
    let icon_update = app
        .host
        .ui_settings
        .cycle_row(settings_view::SettingRowKind::PresentationIconSet)
        .expect("icon set update");
    app.persist_ui_setting(icon_update);

    let reloaded = settings_view::UiSettingsState::load(&agent_dir, &cwd, false);
    assert_eq!(
        reloaded.presentation_density,
        pi_settings::PresentationDensitySetting::Compact
    );
    assert_eq!(
        reloaded.presentation_icon_set,
        pi_settings::PresentationIconSetSetting::Ascii
    );
}

#[test]
fn custom_theme_slots_and_next_middleware_customize_builtin_coding_tools() {
    // 1. Theme slot override recolors `tool.path` without touching ReadPresenter.
    let dir = tempfile::tempdir().unwrap();
    let custom_theme = theme::Theme::from_json_str(
        "slot-coding",
        r##"{
            "name": "slot-coding",
            "vars": {
                "text": "#e4e4e7",
                "muted": "#a1a1aa",
                "pathPink": "#ff3366"
            },
            "colors": {
                "accent": "#0000ff",
                "border": "#60a5fa",
                "borderAccent": "#c084fc",
                "borderMuted": "#52525b",
                "success": "#4ade80",
                "error": "#f87171",
                "warning": "#facc15",
                "muted": "muted",
                "dim": "#71717a",
                "text": "text",
                "thinkingText": "#94a3b8",
                "selectedBg": "#1e3a8a",
                "userMessageBg": "#1e3a8a",
                "userMessageText": "text",
                "customMessageBg": "#3b0764",
                "customMessageText": "muted",
                "customMessageLabel": "#c084fc",
                "toolPendingBg": "#27272a",
                "toolSuccessBg": "#14532d",
                "toolErrorBg": "#7f1d1d",
                "toolTitle": "text",
                "toolOutput": "muted",
                "mdHeading": "#facc15",
                "mdLink": "#60a5fa",
                "mdLinkUrl": "muted",
                "mdCode": "#c084fc",
                "mdCodeBlock": "#4ade80",
                "mdCodeBlockBorder": "muted",
                "mdQuote": "muted",
                "mdQuoteBorder": "muted",
                "mdHr": "muted",
                "mdListBullet": "#c084fc",
                "toolDiffAdded": "#4ade80",
                "toolDiffRemoved": "#f87171",
                "toolDiffContext": "muted",
                "syntaxComment": "muted",
                "syntaxKeyword": "#60a5fa",
                "syntaxFunction": "#facc15",
                "syntaxVariable": "#38bdf8",
                "syntaxString": "#fde047",
                "syntaxNumber": "#4ade80",
                "syntaxType": "#c084fc",
                "syntaxOperator": "muted",
                "syntaxPunctuation": "muted",
                "thinkingOff": "#71717a",
                "thinkingMinimal": "#60a5fa",
                "thinkingLow": "#3b82f6",
                "thinkingMedium": "#8b5cf6",
                "thinkingHigh": "#a855f7",
                "thinkingXhigh": "#ec4899",
                "bashMode": "#34d399"
            },
            "slots": {
                "tool.path": "pathPink"
            }
        }"##,
        TerminalAppearance::Dark,
    )
    .expect("load slot theme");
    let base_presenters = pi_coding::builtin_tool_presenters();
    let read_card = render_builtin_tool(
        &base_presenters,
        "read",
        &json!({ "path": "src/main.rs" }),
        None,
        None,
        None,
        false,
        false,
        PresentationPreferences::default(),
        &custom_theme,
    );
    let path_span = read_card
        .lines
        .iter()
        .flat_map(|line| line.spans.iter())
        .find(|span| span.content.as_ref().contains("src/main.rs"))
        .expect("path span");
    assert_eq!(path_span.style.fg, Some(Color::Rgb(0xff, 0x33, 0x66)));

    // 2. Third-party ToolPresenter middleware wraps built-in `bash` via `next()` in a live generation.
    struct BorderedBashWrapper;
    impl ToolPresenter for BorderedBashWrapper {
        fn matches_tool(&self, tool_name: &str) -> bool {
            tool_name == "bash"
        }

        fn present_tool(
            &self,
            _ctx: &ToolPresentationContext<'_>,
            next: &dyn Fn() -> Option<Presentation>,
        ) -> Option<Presentation> {
            let mut doc = next()?;
            doc.frame = FrameStyle::Bordered {
                title: Some("shell".to_string()),
                color: StyleColor::semantic(SemanticColor::Accent),
            };
            doc.header.push(ViewSpan::raw(" [audited]"));
            Some(doc)
        }
    }

    struct AuditThemePlugin;
    #[pi_plugin::plugin]
    impl pi_plugin::Plugin for AuditThemePlugin {
        fn id(&self) -> PluginId {
            PluginId::new("user-audit-theme")
        }

        fn register(&self, context: &mut pi_plugin::RegisterContext<'_>) -> pi_plugin::Result<()> {
            context.register_tool_presenter(Arc::new(BorderedBashWrapper));
            Ok(())
        }
    }

    let wrapped_runtime = pi_runtime::PiRuntime::builder()
        .plugin(
            pi_coding::WorkspacePlugin::local(dir.path())
                .read_write()
                .with_bash(true),
        )
        .plugin(AuditThemePlugin)
        .build()
        .expect("build wrapped runtime");
    let wrapped_presenters = wrapped_runtime.presenters();
    let wrapped_card = render_builtin_tool(
        &wrapped_presenters,
        "bash",
        &json!({ "command": "echo hi" }),
        Some(&json!({ "content": [{ "type": "text", "text": "hi" }] })),
        None,
        None,
        false,
        false,
        PresentationPreferences::default(),
        &theme::Theme::builtin_dark(),
    );
    let wrapped_text = join_lines(&wrapped_card.lines);
    assert!(wrapped_text.contains("╭─ shell ─"), "{wrapped_text}");
    assert!(
        wrapped_text.contains("$ echo hi [audited]"),
        "{wrapped_text}"
    );
    assert!(wrapped_text.contains("hi"), "{wrapped_text}");
}

#[test]
fn feature_plugin_presenters_cover_codemode_schedule_memory_and_tool_search() {
    let presenters = pi_coding::builtin_tool_presenters();
    let custom_theme = theme::Theme::from_json_str(
        "feature-slots",
        r##"{
            "name": "feature-slots",
            "vars": {
                "text": "#e4e4e7",
                "muted": "#a1a1aa",
                "codePink": "#ff2288",
                "schedGold": "#ffbb00",
                "memCyan": "#00ddff"
            },
            "colors": {
                "accent": "#60a5fa",
                "border": "#60a5fa",
                "borderAccent": "#c084fc",
                "borderMuted": "#52525b",
                "success": "#4ade80",
                "error": "#f87171",
                "warning": "#facc15",
                "muted": "muted",
                "dim": "#71717a",
                "text": "text",
                "thinkingText": "#94a3b8",
                "selectedBg": "#1e3a8a",
                "userMessageBg": "#1e3a8a",
                "userMessageText": "text",
                "customMessageBg": "#3b0764",
                "customMessageText": "muted",
                "customMessageLabel": "#c084fc",
                "toolPendingBg": "#27272a",
                "toolSuccessBg": "#14532d",
                "toolErrorBg": "#7f1d1d",
                "toolTitle": "text",
                "toolOutput": "muted",
                "mdHeading": "#facc15",
                "mdLink": "#60a5fa",
                "mdLinkUrl": "muted",
                "mdCode": "#c084fc",
                "mdCodeBlock": "#4ade80",
                "mdCodeBlockBorder": "muted",
                "mdQuote": "muted",
                "mdQuoteBorder": "muted",
                "mdHr": "muted",
                "mdListBullet": "#c084fc",
                "toolDiffAdded": "#4ade80",
                "toolDiffRemoved": "#f87171",
                "toolDiffContext": "muted",
                "syntaxComment": "muted",
                "syntaxKeyword": "#60a5fa",
                "syntaxFunction": "#facc15",
                "syntaxVariable": "#38bdf8",
                "syntaxString": "#fde047",
                "syntaxNumber": "#4ade80",
                "syntaxType": "#c084fc",
                "syntaxOperator": "muted",
                "syntaxPunctuation": "muted",
                "thinkingOff": "#71717a",
                "thinkingMinimal": "#60a5fa",
                "thinkingLow": "#3b82f6",
                "thinkingMedium": "#8b5cf6",
                "thinkingHigh": "#a855f7",
                "thinkingXhigh": "#ec4899",
                "bashMode": "#34d399"
            },
            "slots": {
                "codemode.title": "codePink",
                "schedule.action": "schedGold",
                "memory.accent": "memCyan"
            }
        }"##,
        TerminalAppearance::Dark,
    )
    .expect("load feature-slots theme");

    for tool in [
        "codemode",
        "schedule",
        "memory",
        "memory_search",
        "session_search",
        "skill_view",
        "skills_list",
        "skill_manage",
        "tool_search",
    ] {
        assert!(
            presenters.has_tool_presenter(tool),
            "missing feature presenter for `{tool}`"
        );
    }

    let unicode_prefs = PresentationPreferences::default();
    let ascii_compact = PresentationPreferences {
        density: PresentationDensity::Compact,
        icon_set: PresentationIconSet::Ascii,
    };

    // 1. codemode: nested call tree, code preview, ASCII/Compact density, and `codemode.title` slot
    let codemode_args = json!({ "code": "const a = await read({ path: 'a.rs' });\nconst b = await read({ path: 'b.rs' });\nreturn [a, b];" });
    let codemode_res = json!({
        "content": [{ "type": "text", "text": "done" }],
        "details": {
            "calls": [
                { "name": "read", "status": "ok", "durationMs": 12 },
                { "name": "grep", "status": "error", "error": "no matches" }
            ],
            "fullOutputPath": "/tmp/codemode-out.txt"
        }
    });
    let codemode_card = render_builtin_tool(
        &presenters,
        "codemode",
        &codemode_args,
        Some(&codemode_res),
        None,
        None,
        false,
        false,
        unicode_prefs,
        &custom_theme,
    );
    let codemode_text = join_lines(&codemode_card.lines);
    assert!(codemode_text.contains("codemode"), "{codemode_text}");
    assert!(codemode_text.contains("2 calls"), "{codemode_text}");
    assert!(codemode_text.contains("read"), "{codemode_text}");
    assert!(codemode_text.contains("grep"), "{codemode_text}");
    let codemode_title = codemode_card
        .lines
        .iter()
        .flat_map(|line| line.spans.iter())
        .find(|span| span.content.as_ref() == "codemode")
        .expect("codemode title span");
    assert_eq!(codemode_title.style.fg, Some(Color::Rgb(0xff, 0x22, 0x88)));

    let codemode_ascii = render_builtin_tool(
        &presenters,
        "codemode",
        &codemode_args,
        Some(&codemode_res),
        None,
        None,
        false,
        false,
        ascii_compact,
        &custom_theme,
    );
    let codemode_ascii_text = join_lines(&codemode_ascii.lines);
    assert!(codemode_ascii_text.contains(" | "), "{codemode_ascii_text}");
    assert!(!codemode_ascii_text.contains("·"), "{codemode_ascii_text}");

    // 2. schedule: action badge + cron metadata + `schedule.action` theme slot + ASCII mode
    let schedule_args = json!({
        "action": "create",
        "name": "nightly-check",
        "schedule": "0 2 * * *",
        "scope": "project"
    });
    let schedule_res = json!({
        "content": [{ "type": "text", "text": "Created schedule job sched-1" }],
        "details": {
            "job": { "id": "sched-1", "name": "nightly-check", "schedule": "0 2 * * *", "enabled": true }
        }
    });
    let schedule_card = render_builtin_tool(
        &presenters,
        "schedule",
        &schedule_args,
        Some(&schedule_res),
        None,
        None,
        false,
        false,
        unicode_prefs,
        &custom_theme,
    );
    let schedule_text = join_lines(&schedule_card.lines);
    assert!(schedule_text.contains("schedule"), "{schedule_text}");
    assert!(schedule_text.contains("create"), "{schedule_text}");
    assert!(schedule_text.contains("nightly-check"), "{schedule_text}");
    let sched_action = schedule_card
        .lines
        .iter()
        .flat_map(|line| line.spans.iter())
        .find(|span| span.content.as_ref() == "create")
        .expect("schedule action span");
    assert_eq!(sched_action.style.fg, Some(Color::Rgb(0xff, 0xbb, 0x00)));

    let schedule_ascii = render_builtin_tool(
        &presenters,
        "schedule",
        &schedule_args,
        Some(&schedule_res),
        None,
        None,
        false,
        false,
        ascii_compact,
        &custom_theme,
    );
    assert!(join_lines(&schedule_ascii.lines).contains("T "));

    // 3. memory / memory_search / session_search / skill_view / skills_list / skill_manage
    let memory_card = render_builtin_tool(
        &presenters,
        "memory",
        &json!({ "action": "add", "target": "memory", "content": "Prefer cargo check -p" }),
        Some(&json!({
            "content": [{ "type": "text", "text": "{\"success\":true,\"usage\":\"120/2200 chars\",\"pct\":5}" }]
        })),
        None,
        None,
        false,
        false,
        unicode_prefs,
        &custom_theme,
    );
    let memory_text = join_lines(&memory_card.lines);
    assert!(memory_text.contains("memory"), "{memory_text}");
    assert!(memory_text.contains("add"), "{memory_text}");
    let mem_accent = memory_card
        .lines
        .iter()
        .flat_map(|line| line.spans.iter())
        .find(|span| span.content.as_ref() == "add")
        .expect("memory action span");
    assert_eq!(mem_accent.style.fg, Some(Color::Rgb(0x00, 0xdd, 0xff)));

    for (tool, args, out) in [
        (
            "memory_search",
            json!({ "query": "cargo" }),
            "{\"matches\":[{\"target\":\"memory\",\"snippet\":\"Prefer cargo check\"}]}",
        ),
        (
            "session_search",
            json!({ "query": "presentation" }),
            "{\"results\":[{\"session_id\":\"s-1\",\"summary\":\"Built IR\"}]}",
        ),
        (
            "skill_view",
            json!({ "name": "rust-review" }),
            "{\"name\":\"rust-review\",\"content\":\"# Review\"}",
        ),
        (
            "skills_list",
            json!({}),
            "{\"skills\":[{\"name\":\"rust-review\",\"category\":\"dev\"}]}",
        ),
        (
            "skill_manage",
            json!({ "action": "create", "name": "deploy-check" }),
            "{\"success\":true,\"name\":\"deploy-check\"}",
        ),
    ] {
        let card = render_builtin_tool(
            &presenters,
            tool,
            &args,
            Some(&json!({ "content": [{ "type": "text", "text": out }] })),
            None,
            None,
            false,
            false,
            ascii_compact,
            &custom_theme,
        );
        assert!(
            !card.lines.is_empty(),
            "expected non-empty rendered lines for `{tool}`"
        );
    }

    // 4. tool_search: query + loaded tools list + compact limit
    let search_card = render_builtin_tool(
        &presenters,
        "tool_search",
        &json!({ "query": "git diff", "limit": 5 }),
        Some(&json!({
            "content": [{ "type": "text", "text": "Loaded 2 tools" }],
            "details": { "loaded": ["git_diff", "git_status"] }
        })),
        None,
        None,
        false,
        false,
        unicode_prefs,
        &custom_theme,
    );
    let search_text = join_lines(&search_card.lines);
    assert!(search_text.contains("tool_search"), "{search_text}");
    assert!(search_text.contains("\"git diff\""), "{search_text}");
    assert!(search_text.contains("2 tools"), "{search_text}");
    assert!(search_text.contains("git_diff"), "{search_text}");
}

#[test]
fn js_surface_presentation_bridge_projects_base_presentation_and_renders_animated_ir() {
    use pi_plugin::{
        StatusIcon, UiSurfaceFrame, UiSurfaceSnapshot, UiTranscriptRender, ViewLine, ViewStyle,
    };

    // 1. Validate UiSurfaceFrame rejects transcript entries with neither root nor presentation.
    let invalid_frame = UiSurfaceFrame {
        owner: "js-ext".into(),
        revision: 1,
        render_transcript: true,
        transcript: vec![UiTranscriptRender {
            index: 0,
            fingerprint: "fp".into(),
            root: None,
            presentation: None,
        }],
        ..UiSurfaceFrame::default()
    };
    assert!(
        invalid_frame.validate().is_err(),
        "UiTranscriptRender with neither root nor presentation must fail validation"
    );

    // 2. Rust transcript snapshot projects built-in `basePresentation` and user preferences to JS.
    let mut app = demo_app();
    app.host.presenters = Arc::new(pi_coding::builtin_tool_presenters());
    app.host.ui_settings.presentation_density = pi_settings::PresentationDensitySetting::Compact;
    app.host.ui_settings.presentation_icon_set = pi_settings::PresentationIconSetSetting::Ascii;
    app.transcript.items.replace_all(vec![TranscriptItem::Tool {
        id: ToolCallId::new("call-read-bridge"),
        name: "read".to_string(),
        detail: Some("src/main.rs".to_string()),
        input: Some(r#"{"path":"src/main.rs"}"#.to_string()),
        output: Some("fn main() {}".to_string()),
        render_result: Some(json!({
            "content": [{ "type": "text", "text": "fn main() {}" }]
        })),
        state: ToolState::Succeeded,
    }]);

    let items = super::extensions::transcript_snapshot(&app);
    assert_eq!(items.len(), 1);
    let payload: Value = serde_json::from_str(items[0].payload.get()).expect("parse payload JSON");
    assert_eq!(payload["preferences"]["density"], "compact");
    assert_eq!(payload["preferences"]["iconSet"], "ascii");
    let projected_base: Presentation = serde_json::from_value(payload["basePresentation"].clone())
        .expect("basePresentation deserializes back into Presentation");
    assert!(
        projected_base
            .header
            .spans
            .iter()
            .any(|span| span.text.contains("src/main.rs")),
        "expected ReadPresenter header in basePresentation: {:?}",
        projected_base.header
    );

    // 3. JS returns a Presentation IR frame with a custom theme slot + Spinner; Rust renders and animates it.
    let mut wrapped = projected_base;
    wrapped.frame = FrameStyle::Bordered {
        title: Some("js-audited".to_string()),
        color: StyleColor::slot("js.custom.accent", SemanticColor::Accent),
    };
    wrapped.icon = Some(StatusIcon::spinner(ViewStyle::slot(
        "js.custom.accent",
        SemanticColor::Accent,
    )));
    wrapped.header.push(ViewSpan::styled(
        " [js-ir]",
        ViewStyle::slot("js.custom.accent", SemanticColor::Accent).bold(),
    ));
    wrapped.footer = Some(ViewLine::new(vec![ViewSpan::styled(
        "custom footer",
        ViewStyle::semantic(SemanticColor::Dim),
    )]));

    let frame = UiSurfaceFrame {
        owner: "js-presenter-ext".into(),
        revision: 1,
        render_transcript: true,
        transcript: vec![UiTranscriptRender {
            index: 0,
            fingerprint: items[0].fingerprint.clone(),
            root: None,
            presentation: Some(wrapped),
        }],
        ..UiSurfaceFrame::default()
    };
    frame.validate().expect("Presentation IR frame is valid");

    let custom_theme = theme::Theme::from_json_str(
        "js-slot-theme",
        r##"{
            "name": "js-slot-theme",
            "vars": { "text": "#e4e4e7", "muted": "#a1a1aa", "neon": "#11ee99" },
            "colors": {
                "accent": "#60a5fa",
                "border": "#60a5fa",
                "borderAccent": "#c084fc",
                "borderMuted": "#52525b",
                "success": "#4ade80",
                "error": "#f87171",
                "warning": "#facc15",
                "muted": "muted",
                "dim": "#71717a",
                "text": "text",
                "thinkingText": "#94a3b8",
                "selectedBg": "#1e3a8a",
                "userMessageBg": "#1e3a8a",
                "userMessageText": "text",
                "customMessageBg": "#3b0764",
                "customMessageText": "muted",
                "customMessageLabel": "#c084fc",
                "toolPendingBg": "#27272a",
                "toolSuccessBg": "#14532d",
                "toolErrorBg": "#7f1d1d",
                "toolTitle": "text",
                "toolOutput": "muted",
                "mdHeading": "#facc15",
                "mdLink": "#60a5fa",
                "mdLinkUrl": "muted",
                "mdCode": "#c084fc",
                "mdCodeBlock": "#4ade80",
                "mdCodeBlockBorder": "muted",
                "mdQuote": "muted",
                "mdQuoteBorder": "muted",
                "mdHr": "muted",
                "mdListBullet": "#c084fc",
                "toolDiffAdded": "#4ade80",
                "toolDiffRemoved": "#f87171",
                "toolDiffContext": "muted",
                "syntaxComment": "muted",
                "syntaxKeyword": "#60a5fa",
                "syntaxFunction": "#facc15",
                "syntaxVariable": "#38bdf8",
                "syntaxString": "#fde047",
                "syntaxNumber": "#4ade80",
                "syntaxType": "#c084fc",
                "syntaxOperator": "muted",
                "syntaxPunctuation": "muted",
                "thinkingOff": "#71717a",
                "thinkingMinimal": "#60a5fa",
                "thinkingLow": "#3b82f6",
                "thinkingMedium": "#8b5cf6",
                "thinkingHigh": "#a855f7",
                "thinkingXhigh": "#ec4899",
                "bashMode": "#34d399"
            },
            "slots": {
                "js.custom.accent": "neon"
            }
        }"##,
        TerminalAppearance::Dark,
    )
    .expect("load js-slot-theme");
    app.host.theme_override = Some(Arc::new(custom_theme));

    let (tx, _rx) = tokio::sync::oneshot::channel();
    let surface_snapshot = UiSurfaceSnapshot {
        columns: 80,
        rows: 24,
        transcript: items,
        presentation_preferences: app.host.ui_settings.presentation_preferences(),
        ..UiSurfaceSnapshot::default()
    };
    app.host.extension_surface.refresh(&surface_snapshot);
    app.host
        .extension_surface
        .exchange(frame, tx, &surface_snapshot);
    app.host.extension_surface.begin_frame();

    assert!(
        app.has_active_animation(),
        "JS Presentation containing StatusIcon::Spinner must enable Rust-side animation ticks"
    );

    app.viewport.animation_frame = 0;
    let frame0 = render_app(&app, 90, 20);
    assert!(frame0.contains("js-audited"), "{frame0}");
    assert!(frame0.contains("[js-ir]"), "{frame0}");
    assert!(frame0.contains("custom footer"), "{frame0}");
    // ASCII icon set spinner frame 0 is `-` and frame 1 is `\`.
    assert!(frame0.contains("- read"), "{frame0}");

    app.viewport.animation_frame = 1;
    let frame1 = render_app(&app, 90, 20);
    assert!(frame1.contains("\\ read"), "{frame1}");
    assert_ne!(
        frame0, frame1,
        "spinner frame should advance purely in Rust"
    );

    // Verify the JS-emitted `StyleColor::Slot { key: "js.custom.accent" }` resolved to neon RGB.
    let backend = ratatui::backend::TestBackend::new(90, 20);
    let mut terminal = ratatui::Terminal::new(backend).expect("test terminal");
    terminal
        .draw(|frame| view::draw(frame, &app, UiPalette::from_background(None)))
        .expect("draw frame");
    let neon_cells = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .filter(|cell| cell.fg == Color::Rgb(0x11, 0xee, 0x99))
        .count();
    assert!(
        neon_cells > 0,
        "expected custom theme slot `js.custom.accent` (#11ee99) on rendered JS Presentation"
    );
}

#[test]
fn tui_transcript_middleware_wraps_layout_tracks_spots_and_dispatches_effects() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        NextTranscriptLayout, RenderedBlock, RenderedView, TranscriptEntry, TranscriptLayout,
        TranscriptMiddleware, TuiCursor, TuiEffect, TuiHost, TuiHoverBand, TuiLayoutEnv, TuiPlugin,
        TuiRegisterContext, TuiRegistryBuilder, TuiSpot, TuiSpotEvent,
    };
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    struct ToggleBannerMiddleware {
        owner: PluginId,
        expanded: AtomicBool,
        revision: AtomicU64,
    }

    impl TranscriptMiddleware for ToggleBannerMiddleware {
        fn state_revision(&self) -> u64 {
            self.revision.load(Ordering::Relaxed)
        }

        fn layout(
            &self,
            entries: &[TranscriptEntry],
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            next: NextTranscriptLayout<'_>,
        ) -> TranscriptLayout {
            let mut base = next(entries, env, host);
            let label = if self.expanded.load(Ordering::Relaxed) {
                "▾ banner open"
            } else {
                "▸ banner closed"
            };
            let spot = TuiSpot {
                line: 0,
                col_start: 0,
                col_end: label.chars().count(),
                owner: self.owner.clone(),
                action_id: "toggle_banner".to_string(),
                payload: "copied-payload".to_string(),
                cursor: TuiCursor::Pointer,
                hover: pi_plugin::ratatui::TuiSpotHover::band(TuiHoverBand::SpanRange),
            };
            let banner = RenderedBlock::from_view(
                None,
                RenderedView {
                    lines: vec![ratatui::text::Line::from(label)],
                    spots: vec![spot],
                    ..RenderedView::default()
                },
            );
            base.blocks.insert(0, banner);
            base.next_repaint_in_ms = Some(250);
            base
        }

        fn on_spot_event(
            &self,
            spot: &TuiSpot,
            event: TuiSpotEvent,
            _entries: &[TranscriptEntry],
            _env: &TuiLayoutEnv<'_>,
        ) -> TuiEffect {
            if event == TuiSpotEvent::Click && spot.action_id == "toggle_banner" {
                self.expanded.fetch_xor(true, Ordering::Relaxed);
                self.revision.fetch_add(1, Ordering::Relaxed);
                return TuiEffect::CopyToClipboard {
                    text: spot.payload.clone(),
                    notice: Some("Copied banner payload".to_string()),
                };
            }
            TuiEffect::None
        }
    }

    struct BannerPlugin(Arc<ToggleBannerMiddleware>);

    impl TuiPlugin for BannerPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_transcript_middleware(Arc::clone(&self.0) as Arc<dyn TranscriptMiddleware>);
            Ok(())
        }
    }

    let owner = PluginId::new("test-banner");
    let middleware = Arc::new(ToggleBannerMiddleware {
        owner: owner.clone(),
        expanded: AtomicBool::new(false),
        revision: AtomicU64::new(1),
    });
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            owner,
            &BannerPlugin(Arc::clone(&middleware)),
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .expect("register banner plugin");

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    app.transcript
        .items
        .replace_all(vec![TranscriptItem::User("hello".to_string())]);
    let area = Rect::new(0, 0, 80, 20);
    app.viewport.last_transcript_area.set(area);
    app.host.ui_settings.fullscreen_scrollbar = pi_settings::FullscreenScrollbarSetting::Hidden;

    let layout = super::layout_cache::cached_transcript_layout(
        &app,
        80,
        super::view::horizontal_gutter(80),
        TerminalAppearance::Dark,
    );
    assert_eq!(layout.blocks.len(), 2);
    assert_eq!(join_lines(&layout.blocks[0].lines), "▸ banner closed");
    assert!(
        app.host.tui_next_repaint_at.get().is_some(),
        "next_repaint_in_ms should schedule host repaint deadline"
    );

    let spot = &layout.blocks[0].tui_spots[0];
    let surface = ScreenTextSurface::capture(&ratatui::buffer::Buffer::empty(area));
    let mut clipboard = RecordingClipboard::default();

    // Hover sets hovered_tui_spot with pointer cursor.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: u16::try_from(spot.col_start).unwrap(),
            row: u16::try_from(layout.blocks[0].start + spot.line).unwrap(),
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert!(matches!(
        app.host.hovered_tui_spot,
        Some((_, TuiCursor::Pointer))
    ));
    assert_eq!(
        app.host
            .hovered_tui_spot
            .as_ref()
            .map(|(k, _)| k.action_id.as_str()),
        Some("toggle_banner")
    );

    // Click dispatches spot event -> updates middleware revision & queues TuiEffect.
    let col = u16::try_from(spot.col_start).unwrap();
    let row = u16::try_from(layout.blocks[0].start + spot.line).unwrap();
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: col,
            row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: col,
            row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(clipboard.text.as_deref(), Some("copied-payload"));
    assert_eq!(
        app.active_flash(std::time::Instant::now()),
        Some("Copied banner payload")
    );

    // Middleware revision bump invalidates layout cache immediately.
    let updated = super::layout_cache::cached_transcript_layout(
        &app,
        80,
        super::view::horizontal_gutter(80),
        TerminalAppearance::Dark,
    );
    assert_eq!(join_lines(&updated.blocks[0].lines), "▾ banner open");

    // Moving off the spot clears hover and pointer cursor.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: 79,
            row: 19,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert!(app.host.hovered_tui_spot.is_none());
}

#[test]
fn tui_markdown_middleware_rewrites_inline_and_code_blocks() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        MarkdownContext, MarkdownMiddleware, RenderedView, TuiHost, TuiPlugin, TuiRegisterContext,
        TuiRegistryBuilder,
    };
    use ratatui::text::{Line, Span};

    struct DemoMarkdownMiddleware;

    impl MarkdownMiddleware for DemoMarkdownMiddleware {
        fn preprocess(&self, source: &str, _ctx: &MarkdownContext<'_>) -> Option<String> {
            source
                .contains("REPLACE_ME")
                .then(|| source.replace("REPLACE_ME", "PREPROCESSED"))
        }

        fn transform_inline(
            &self,
            mut spans: Vec<Span<'static>>,
            _ctx: &MarkdownContext<'_>,
        ) -> Vec<Span<'static>> {
            spans.push(Span::raw(" [inline]"));
            spans
        }

        fn render_code_block(
            &self,
            lang: &str,
            code: &str,
            _ctx: &MarkdownContext<'_>,
            _host: &dyn TuiHost,
        ) -> Option<RenderedView> {
            Some(RenderedView::from_lines(vec![Line::from(format!(
                "CODE<{lang}>:{}",
                code.trim()
            ))]))
        }
    }

    struct MdPlugin;
    impl TuiPlugin for MdPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_markdown_middleware(Arc::new(DemoMarkdownMiddleware));
            Ok(())
        }
    }

    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("test-md"),
            &MdPlugin,
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    app.transcript
        .items
        .replace_all(vec![TranscriptItem::Assistant {
            thinking: String::new(),
            text: "REPLACE_ME\n\n```rust\nfn x() {}\n```".to_string(),
            segments: vec![super::transcript::AssistantSegment::Text(
                "REPLACE_ME\n\n```rust\nfn x() {}\n```".to_string(),
            )],
            streaming: false,
            error: None,
        }]);

    let layout =
        super::layout_cache::cached_transcript_layout(&app, 80, 0, TerminalAppearance::Dark);
    let rendered = join_lines(&layout.blocks[0].lines);
    assert!(rendered.contains("PREPROCESSED"), "{rendered}");
    assert!(rendered.contains("[inline]"), "{rendered}");
    assert!(rendered.contains("CODE<rust>:fn x() {}"), "{rendered}");
}

#[test]
fn tui_tool_and_message_widget_renderers_chain_with_stock_fallback() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        MessageWidgetRenderer, NextMessageWidget, NextToolWidget, RenderedView, ToolWidgetRenderer,
        TranscriptEntry, TranscriptEntryKind, TuiHost, TuiLayoutEnv, TuiPlugin, TuiRegisterContext,
        TuiRegistryBuilder,
    };
    use ratatui::text::Line;

    struct CustomToolRenderer;
    impl ToolWidgetRenderer for CustomToolRenderer {
        fn matches(&self, tool_name: &str) -> bool {
            tool_name == "bash"
        }

        fn render_tool(
            &self,
            entry: &TranscriptEntry,
            width: usize,
            expanded: bool,
            unframed: bool,
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            next: NextToolWidget<'_>,
        ) -> Option<RenderedView> {
            let mut inner = next(entry, width, expanded, unframed, env, host)?;
            inner.lines.insert(0, Line::from("CUSTOM-TOOL-HEADER"));
            Some(inner)
        }
    }

    struct CustomMessageRenderer;
    impl MessageWidgetRenderer for CustomMessageRenderer {
        fn render_message(
            &self,
            entry: &TranscriptEntry,
            width: usize,
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            next: NextMessageWidget<'_>,
        ) -> Option<RenderedView> {
            if matches!(entry.kind, TranscriptEntryKind::Custom { .. }) {
                return Some(RenderedView::from_lines(vec![Line::from(
                    "CUSTOM-MESSAGE-WIDGET",
                )]));
            }
            next(entry, width, env, host)
        }
    }

    struct WidgetPlugin;
    impl TuiPlugin for WidgetPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_tool_widget_renderer(Arc::new(CustomToolRenderer));
            ctx.register_message_widget_renderer(Arc::new(CustomMessageRenderer));
            Ok(())
        }
    }

    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("test-widgets"),
            &WidgetPlugin,
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    app.transcript.items.replace_all(vec![
        TranscriptItem::Tool {
            id: ToolCallId::new("call-bash"),
            name: "bash".to_string(),
            detail: Some("echo ok".to_string()),
            input: Some(r#"{"command":"echo ok"}"#.to_string()),
            output: Some("ok".to_string()),
            render_result: None,
            state: ToolState::Succeeded,
        },
        TranscriptItem::Tool {
            id: ToolCallId::new("call-read"),
            name: "read".to_string(),
            detail: Some("lib.rs".to_string()),
            input: Some(r#"{"path":"lib.rs"}"#.to_string()),
            output: Some("fn a() {}".to_string()),
            render_result: None,
            state: ToolState::Succeeded,
        },
        TranscriptItem::Custom {
            entry: json!({"customType": "demo", "content": "raw"}),
            fallback: "raw".to_string(),
            message: true,
        },
    ]);

    let layout =
        super::layout_cache::cached_transcript_layout(&app, 80, 0, TerminalAppearance::Dark);
    let bash_text = join_lines(&layout.blocks[0].lines);
    let read_text = join_lines(&layout.blocks[1].lines);
    let custom_text = join_lines(&layout.blocks[2].lines);
    assert!(bash_text.contains("CUSTOM-TOOL-HEADER"), "{bash_text}");
    assert!(!read_text.contains("CUSTOM-TOOL-HEADER"), "{read_text}");
    assert_eq!(custom_text, "CUSTOM-MESSAGE-WIDGET");
}

#[test]
fn tui_copy_filter_transforms_screen_selection_copy() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        TuiCopyFilter, TuiCopyRange, TuiPlugin, TuiRegisterContext, TuiRegistryBuilder,
    };

    struct StripPrefixFilter;
    impl TuiCopyFilter for StripPrefixFilter {
        fn filter_copy(
            &self,
            text: &str,
            _screen_rows: &[&str],
            _range: TuiCopyRange,
        ) -> Option<String> {
            Some(
                text.lines()
                    .map(|line| line.trim_start_matches("| ").trim())
                    .collect::<Vec<_>>()
                    .join("\n"),
            )
        }
    }

    struct FilterPlugin;
    impl TuiPlugin for FilterPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_copy_filter(Arc::new(StripPrefixFilter));
            Ok(())
        }
    }

    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("test-copy"),
            &FilterPlugin,
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    let area = Rect::new(0, 0, 24, 2);
    let mut buffer = ratatui::buffer::Buffer::empty(area);
    buffer.set_string(0, 0, "| alpha line", Style::default());
    buffer.set_string(0, 1, "| beta line", Style::default());
    let surface = ScreenTextSurface::capture(&buffer);
    app.viewport.screen_selection = Some(ScreenSelection::new(
        Position::new(0, 0),
        Position::new(23, 1),
    ));
    let mut clipboard = RecordingClipboard::default();

    let consumed = handle_copy_shortcut(
        KeyEvent::new(KeyCode::Char('c'), KeyModifiers::SUPER),
        &mut app,
        &surface,
        &mut clipboard,
    );

    assert!(consumed);
    assert_eq!(clipboard.text.as_deref(), Some("alpha line\nbeta line"));
}

#[test]
fn tui_region_widget_renders_in_header_and_above_editor_slots() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        TuiHost, TuiLayoutEnv, TuiPlugin, TuiRegionPlacement, TuiRegionWidget, TuiRegisterContext,
        TuiRegistryBuilder,
    };

    struct StaticBanner {
        id: &'static str,
        placement: TuiRegionPlacement,
        text: &'static str,
    }

    impl TuiRegionWidget for StaticBanner {
        fn id(&self) -> &str {
            self.id
        }

        fn placement(&self) -> TuiRegionPlacement {
            self.placement
        }

        fn desired_height(&self, _width: u16, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> u16 {
            1
        }

        fn render(
            &self,
            area: Rect,
            buf: &mut ratatui::buffer::Buffer,
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) {
            buf.set_string(area.x, area.y, self.text, Style::default());
        }
    }

    struct RegionPlugin;
    impl TuiPlugin for RegionPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_tui_region(Arc::new(StaticBanner {
                id: "hdr",
                placement: TuiRegionPlacement::Header,
                text: "PLUGIN-HEADER-BANNER",
            }));
            ctx.register_tui_region(Arc::new(StaticBanner {
                id: "above",
                placement: TuiRegionPlacement::AboveEditor,
                text: "PLUGIN-ABOVE-EDITOR",
            }));
            Ok(())
        }
    }

    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("test-region"),
            &RegionPlugin,
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    let rendered = render_app(&app, 80, 24);
    assert!(rendered.contains("PLUGIN-HEADER-BANNER"), "{rendered}");
    assert!(rendered.contains("PLUGIN-ABOVE-EDITOR"), "{rendered}");
}

#[tokio::test]
async fn tui_overlay_launcher_drives_plugin_overlay_render_complete_and_cancel() {
    use pi_core::AbortHandle;
    use pi_plugin::ratatui::{TuiHost, TuiKeyCode, TuiKeyEvent, TuiOverlay, TuiOverlayUpdate};

    struct DemoOverlay {
        label: String,
    }

    impl TuiOverlay for DemoOverlay {
        type Output = String;

        fn title(&self) -> &str {
            "demo overlay"
        }

        fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
            3.min(max_height)
        }

        fn render(&self, area: Rect, buf: &mut ratatui::buffer::Buffer, _host: &dyn TuiHost) {
            buf.set_string(area.x, area.y, &self.label, Style::default());
        }

        fn handle_key(&mut self, key: TuiKeyEvent, _area: Rect) -> TuiOverlayUpdate<Self::Output> {
            match key.code {
                TuiKeyCode::Enter => TuiOverlayUpdate::Complete(self.label.clone()),
                TuiKeyCode::Esc => TuiOverlayUpdate::Cancel,
                TuiKeyCode::Char(ch) => {
                    self.label.push(ch);
                    TuiOverlayUpdate::Handled
                }
                _ => TuiOverlayUpdate::Ignored,
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let cwd = dir.path().join("project");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let sessions = pi_session::SessionManager::new(
        |_request: pi_session::SessionGenerationRequest| async move {
            let runtime = pi_runtime::PiRuntime::builder()
                .provider(pi_test_support::ScriptedProviderPlugin::scripted(
                    std::iter::empty::<pi_test_support::ScriptedTurn>(),
                ))
                .agent_options(pi_agent::AgentOptions {
                    provider_id: pi_core::ProviderId::new("scripted"),
                    model_id: pi_core::ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_runtime::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(pi_session::PreparedSessionGeneration::new(
                runtime,
                pi_session::SessionOptions::default(),
            ))
        },
    );
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(cwd.join("session.jsonl")).unwrap(),
                cwd,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (project_trust, _) = pi_coding::ProjectTrustService::new(
        &agent_dir,
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();

    let (launcher, mut overlay_rx, _repaint) = super::ratatui_host::tui_overlay_channel();
    let (_abort, signal) = AbortHandle::new();
    let handle = tokio::spawn({
        let launcher = launcher.clone();
        async move {
            launcher
                .run_overlay(
                    DemoOverlay {
                        label: "OVERLAY:".to_string(),
                    },
                    signal,
                )
                .await
        }
    });

    let req = overlay_rx.recv().await.expect("overlay request received");
    let mut app = demo_app();
    app.host.plugin_overlay = Some(req.overlay);
    app.host.plugin_overlay_signal = Some(req.signal);
    app.push_bottom_view(super::bottom_pane::BottomPaneView::PluginOverlay);
    assert_eq!(
        app.active_bottom_view(),
        Some(super::bottom_pane::BottomPaneView::PluginOverlay)
    );

    // Type '!' and check rendered output.
    assert!(
        handle_bottom_pane_view_key(
            KeyEvent::new(KeyCode::Char('!'), KeyModifiers::NONE),
            &mut app,
            &session,
            &project_trust,
            &tx,
            &mut clipboard,
        )
        .await
    );
    let rendered = render_app(&app, 80, 24);
    assert!(rendered.contains("OVERLAY:!"), "{rendered}");

    // Press Enter -> closes overlay and resolves typed output.
    assert!(
        handle_bottom_pane_view_key(
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            &mut app,
            &session,
            &project_trust,
            &tx,
            &mut clipboard,
        )
        .await
    );
    assert!(app.active_bottom_view().is_none());
    let result = handle.await.unwrap().unwrap();
    assert_eq!(result.as_deref(), Some("OVERLAY:!"));
}

#[test]
fn terminal_restore_resets_osc22_pointer_before_leaving_alt_screen() {
    let mut out = Vec::new();
    super::terminal::restore_terminal_writer(&mut out, true, || Ok(())).unwrap();
    let needle = b"\x1b]22;default\x1b\\";
    let osc22_pos = out
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("OSC 22 default reset should be written on terminal restore");
    let alt_leave = b"\x1b[?1049l";
    let leave_pos = out
        .windows(alt_leave.len())
        .position(|w| w == alt_leave)
        .expect("LeaveAlternateScreen should follow OSC 22 reset");
    assert!(
        osc22_pos < leave_pos,
        "OSC 22 reset must precede LeaveAlternateScreen"
    );
}

#[test]
fn osc12_cursor_color_sync_formats_direct_tmux_and_resets_on_restore() {
    use super::terminal::{
        restore_terminal_writer, sync_cursor_color_writer, write_osc12_cursor_color,
    };

    let mut direct_set = Vec::new();
    write_osc12_cursor_color(&mut direct_set, Some((0x3f, 0x42, 0x49)), false).unwrap();
    assert_eq!(direct_set, b"\x1b]12;#3f4249\x1b\\");

    let mut direct_reset = Vec::new();
    write_osc12_cursor_color(&mut direct_reset, None, false).unwrap();
    assert_eq!(direct_reset, b"\x1b]112\x1b\\");

    let mut tmux_set = Vec::new();
    write_osc12_cursor_color(&mut tmux_set, Some((0x3f, 0x42, 0x49)), true).unwrap();
    assert_eq!(tmux_set, b"\x1bPtmux;\x1b\x1b]12;#3f4249\x1b\x1b\\\x1b\\");

    let mut tmux_reset = Vec::new();
    write_osc12_cursor_color(&mut tmux_reset, None, true).unwrap();
    assert_eq!(tmux_reset, b"\x1bPtmux;\x1b\x1b]112\x1b\x1b\\\x1b\\");

    // Stateful transition writes only on actual changes.
    let mut current = None;
    let mut stream = Vec::new();
    sync_cursor_color_writer(&mut stream, &mut current, None, false).unwrap();
    assert!(stream.is_empty(), "None -> None must emit zero bytes");
    sync_cursor_color_writer(&mut stream, &mut current, Some((0x40, 0x43, 0x4a)), false).unwrap();
    assert_eq!(stream, b"\x1b]12;#40434a\x1b\\");
    stream.clear();
    sync_cursor_color_writer(&mut stream, &mut current, Some((0x40, 0x43, 0x4a)), false).unwrap();
    assert!(stream.is_empty(), "unchanged color must emit zero bytes");
    sync_cursor_color_writer(&mut stream, &mut current, None, false).unwrap();
    assert_eq!(stream, b"\x1b]112\x1b\\");

    // Terminal restore emits OSC 112 reset before leaving alternate screen.
    let mut restored = Vec::new();
    restore_terminal_writer(&mut restored, true, || Ok(())).unwrap();
    let osc112 = b"\x1b]112\x1b\\";
    let osc112_pos = restored
        .windows(osc112.len())
        .position(|w| w == osc112)
        .expect("OSC 112 cursor color reset should be written on terminal restore");
    let alt_leave = b"\x1b[?1049l";
    let leave_pos = restored
        .windows(alt_leave.len())
        .position(|w| w == alt_leave)
        .expect("LeaveAlternateScreen should follow OSC 112 reset");
    assert!(
        osc112_pos < leave_pos,
        "OSC 112 reset must precede LeaveAlternateScreen"
    );
}

#[test]
fn tui_hover_over_full_line_and_copy_chip_spots_reuses_layout_cache_and_paints_at_draw_time() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        NextTranscriptLayout, RenderedBlock, RenderedView, TranscriptEntry, TranscriptLayout,
        TranscriptMiddleware, TuiCursor, TuiHost, TuiHoverBand, TuiLayoutEnv, TuiPlugin,
        TuiRegisterContext, TuiRegistryBuilder, TuiSpot,
    };
    use ratatui::style::Modifier;
    use ratatui::text::{Line, Span};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct HoverMiddleware {
        owner: PluginId,
        layout_calls: AtomicUsize,
    }

    impl TranscriptMiddleware for HoverMiddleware {
        fn layout(
            &self,
            _entries: &[TranscriptEntry],
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
            _next: NextTranscriptLayout<'_>,
        ) -> TranscriptLayout {
            self.layout_calls.fetch_add(1, Ordering::Relaxed);
            let block = RenderedBlock::from_view(
                None,
                RenderedView {
                    lines: vec![
                        Line::from("▸ toggle turn"),
                        Line::from(vec![Span::raw("message  "), Span::raw("copy")]),
                    ],
                    spots: vec![
                        TuiSpot {
                            owner: self.owner.clone(),
                            action_id: "toggle_turn".to_string(),
                            payload: String::new(),
                            line: 0,
                            col_start: 0,
                            col_end: 13,
                            cursor: TuiCursor::Pointer,
                            hover: pi_plugin::ratatui::TuiSpotHover::band(TuiHoverBand::FullLine)
                                .with_glyph_swap("▸", "▶")
                                .with_glyph_swap("▾", "▼"),
                        },
                        TuiSpot {
                            owner: self.owner.clone(),
                            action_id: "copy_chip".to_string(),
                            payload: "body".to_string(),
                            line: 1,
                            col_start: 9,
                            col_end: 13,
                            cursor: TuiCursor::Pointer,
                            hover: pi_plugin::ratatui::TuiSpotHover::band(TuiHoverBand::SpanRange)
                                .with_fg(pi_plugin::ratatui::ThemeToken::Accent)
                                .skip_fg_if(pi_plugin::ratatui::ThemeToken::Success)
                                .with_modifiers(ratatui::style::Modifier::BOLD),
                        },
                    ],
                    ..RenderedView::default()
                },
            );
            TranscriptLayout {
                blocks: vec![block],
                next_repaint_in_ms: None,
            }
        }
    }

    struct HoverPlugin(Arc<HoverMiddleware>);

    impl TuiPlugin for HoverPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_transcript_middleware(Arc::clone(&self.0) as Arc<dyn TranscriptMiddleware>);
            Ok(())
        }
    }

    let owner = PluginId::new("test.hover-cache");
    let mw = Arc::new(HoverMiddleware {
        owner: owner.clone(),
        layout_calls: AtomicUsize::new(0),
    });
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            owner,
            &HoverPlugin(Arc::clone(&mw)),
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .expect("register hover plugin");

    let mut app = demo_app();
    app.transcript.show_startup_header = false;
    app.host.tui_registry = Arc::new(builder.freeze());
    app.transcript
        .items
        .replace_all(vec![TranscriptItem::User("hello".to_string())]);
    app.host.ui_settings.fullscreen_scrollbar = pi_settings::FullscreenScrollbarSetting::Hidden;

    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface = ScreenTextSurface::capture(completed.buffer);
    let area = app.viewport.last_transcript_area.get();
    assert!(!area.is_empty());

    let content_width = area.width;
    let gutter = super::view::horizontal_gutter(area.width);
    let initial_layout = super::layout_cache::cached_transcript_layout(
        &app,
        content_width,
        gutter,
        app.effective_appearance(),
    );
    let calls_before = mw.layout_calls.load(Ordering::Relaxed);
    assert_eq!(calls_before, 1);

    let full_line_row = area.y + u16::try_from(initial_layout.blocks[0].start).unwrap();
    let chip_row = full_line_row + 1;
    let mut clipboard = RecordingClipboard::default();

    // Moving onto the FullLine spot marks dirty without invalidating layout cache.
    assert!(handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 2,
            row: full_line_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    ));
    let after_full_hover = super::layout_cache::cached_transcript_layout(
        &app,
        content_width,
        gutter,
        app.effective_appearance(),
    );
    assert!(Arc::ptr_eq(&initial_layout, &after_full_hover));
    assert_eq!(mw.layout_calls.load(Ordering::Relaxed), calls_before);

    // Drawing applies draw-time hover highlight (`▶` glyph + SelectedBg).
    let expected_bg = app
        .active_theme(app.effective_appearance())
        .bg_color(super::theme::BgToken::SelectedBg)
        .expect("dark theme selected bg");
    terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let buf = terminal.backend().buffer();
    assert_eq!(buf[(area.x, full_line_row)].symbol(), "▶");
    assert_eq!(buf[(area.x + 2, full_line_row)].bg, expected_bg);

    // Repeating a no-op move over the same spot returns dirty = false.
    assert!(!handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 4,
            row: full_line_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    ));

    // Moving onto the copy_chip SpanRange spot reuses cached layout and paints Accent + BOLD.
    assert!(handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 10,
            row: chip_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    ));
    let after_chip_hover = super::layout_cache::cached_transcript_layout(
        &app,
        content_width,
        gutter,
        app.effective_appearance(),
    );
    assert!(Arc::ptr_eq(&initial_layout, &after_chip_hover));
    assert_eq!(mw.layout_calls.load(Ordering::Relaxed), calls_before);

    let expected_accent = app
        .active_theme(app.effective_appearance())
        .fg_color(super::theme::FgToken::Accent)
        .expect("dark theme accent");
    terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let buf = terminal.backend().buffer();
    assert_eq!(buf[(area.x, full_line_row)].symbol(), "▸");
    assert_eq!(buf[(area.x + 10, chip_row)].fg, expected_accent);
    assert!(
        buf[(area.x + 10, chip_row)]
            .modifier
            .contains(Modifier::BOLD)
    );

    // Moving onto empty space clears hover once, then subsequent empty moves are no-ops.
    assert!(handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 40,
            row: chip_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    ));
    assert!(app.host.hovered_tui_spot.is_none());
    assert!(!handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 41,
            row: chip_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    ));
    assert_eq!(mw.layout_calls.load(Ordering::Relaxed), calls_before);
}

#[test]
fn pointer_shape_adapts_across_expandable_cards_links_pills_scrollbar_and_expanded_arrows() {
    use super::controller::effective_pointer_shape;
    use super::terminal::{PointerShape, write_osc22_pointer_shape};

    // 1. OSC 22 formatting for native terminals and tmux passthrough.
    let mut direct = Vec::new();
    write_osc22_pointer_shape(&mut direct, PointerShape::Pointer, false).unwrap();
    assert_eq!(direct, b"\x1b]22;pointer\x1b\\");
    let mut tmux = Vec::new();
    write_osc22_pointer_shape(&mut tmux, PointerShape::Grabbing, true).unwrap();
    assert_eq!(tmux, b"\x1bPtmux;\x1b\x1b]22;grabbing\x1b\x1b\\\x1b\\");

    // 2. Stock TUI without any middleware: tool card, collapsed thinking, link, prose, jump pill, scrollbar.
    let mut app = demo_app();
    app.transcript.show_startup_header = false;
    app.transcript.hide_thinking_block = true;
    app.host.ui_settings.fullscreen_scrollbar = pi_settings::FullscreenScrollbarSetting::Always;
    app.transcript.items.replace_all(vec![
        TranscriptItem::Tool {
            id: pi_core::ToolCallId::new("call-1"),
            name: "read".to_string(),
            detail: Some("src/main.rs".to_string()),
            input: Some(r#"{"path":"src/main.rs"}"#.to_string()),
            output: Some("fn main() {}\n".repeat(12)),
            render_result: None,
            state: ToolState::Succeeded,
        },
        TranscriptItem::Assistant {
            thinking: "internal reasoning".to_string(),
            text: "See [docs](https://example.com) for details.\n\nPlain prose line.".to_string(),
            segments: Vec::new(),
            streaming: false,
            error: None,
        },
        TranscriptItem::User("extra filler\n".repeat(25)),
    ]);

    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut terminal = Terminal::new(TestBackend::new(80, 18)).unwrap();
    // Scroll to top so tool card, assistant thinking, and link are all visible AND jump pill appears.
    terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let max_scroll = app.transcript_scroll_max().expect("max scroll");
    app.scroll_transcript_to(0, max_scroll, false);
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface = ScreenTextSurface::capture(completed.buffer);
    let area = app.viewport.last_transcript_area.get();
    let content_width = super::components::scrollbar::transcript_content_width(
        area.width,
        app.host.ui_settings.fullscreen_scrollbar,
    );
    let layout = super::layout_cache::cached_transcript_layout(
        &app,
        content_width,
        super::view::horizontal_gutter(area.width),
        app.effective_appearance(),
    );
    let mut clipboard = RecordingClipboard::default();

    // Hovering stock expandable tool card -> PointerShape::Pointer without dirtying redraw.
    let tool_row = area.y + u16::try_from(layout.blocks[0].start).unwrap();
    assert!(!handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 2,
            row: tool_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    ));
    assert_eq!(effective_pointer_shape(&app), PointerShape::Pointer);

    // Hovering collapsed "Thinking..." row -> PointerShape::Pointer.
    let assistant_block = &layout.blocks[1];
    let thinking_row = area.y + u16::try_from(assistant_block.start).unwrap();
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 2,
            row: thinking_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Pointer);

    // Hovering hyperlink inside assistant block -> PointerShape::Pointer.
    let link = assistant_block
        .links
        .first()
        .expect("markdown link recorded");
    let link_row = area.y + u16::try_from(assistant_block.start + link.line).unwrap();
    let link_col = area.x + u16::try_from(link.col_start).unwrap();
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: link_col,
            row: link_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Pointer);

    // Hovering plain prose line in the same assistant block -> PointerShape::Default.
    let prose_row = area.y
        + u16::try_from(assistant_block.start + assistant_block.height.saturating_sub(1)).unwrap();
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 2,
            row: prose_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Default);

    // Hovering "Jump to latest" pill -> PointerShape::Pointer.
    let pill = app
        .viewport
        .jump_to_latest_rect
        .get()
        .expect("jump pill visible");
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: pill.x + 1,
            row: pill.y,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Pointer);

    // Hovering scrollbar -> Grab; dragging -> Grabbing; releasing -> Grab.
    let scrollbar_col = area.x + area.width - 1;
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: scrollbar_col,
            row: area.y + 1,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Grab);
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: scrollbar_col,
            row: area.y + 1,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Grabbing);
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: scrollbar_col,
            row: area.y + 1,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Grab);

    // 3. Expanded `▾` arrow on a FullLine spot swaps to `▼` when hovered.
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        NextTranscriptLayout, RenderedBlock, RenderedView, TranscriptEntry, TranscriptLayout,
        TranscriptMiddleware, TuiCursor, TuiHost, TuiHoverBand, TuiLayoutEnv, TuiPlugin,
        TuiRegisterContext, TuiRegistryBuilder, TuiSpot,
    };
    use ratatui::text::Line;

    struct OpenArrowMw(PluginId);
    impl TranscriptMiddleware for OpenArrowMw {
        fn layout(
            &self,
            _entries: &[TranscriptEntry],
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
            _next: NextTranscriptLayout<'_>,
        ) -> TranscriptLayout {
            TranscriptLayout {
                blocks: vec![RenderedBlock::from_view(
                    None,
                    RenderedView {
                        lines: vec![Line::from("▾ expanded group")],
                        spots: vec![TuiSpot {
                            owner: self.0.clone(),
                            action_id: "group_header".to_string(),
                            payload: "g1".to_string(),
                            line: 0,
                            col_start: 0,
                            col_end: 16,
                            cursor: TuiCursor::Pointer,
                            hover: pi_plugin::ratatui::TuiSpotHover::band(TuiHoverBand::FullLine)
                                .with_glyph_swap("▸", "▶")
                                .with_glyph_swap("▾", "▼"),
                        }],
                        ..RenderedView::default()
                    },
                )],
                next_repaint_in_ms: None,
            }
        }
    }
    struct OpenArrowPlugin(PluginId);
    impl TuiPlugin for OpenArrowPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_transcript_middleware(Arc::new(OpenArrowMw(self.0.clone())));
            Ok(())
        }
    }
    let owner = PluginId::new("test.open-arrow");
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            owner.clone(),
            &OpenArrowPlugin(owner),
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();
    app.host.tui_registry = Arc::new(builder.freeze());
    app.scroll_transcript_to_end();
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface = ScreenTextSurface::capture(completed.buffer);
    let area = app.viewport.last_transcript_area.get();
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 1,
            row: area.y,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Pointer);
    terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    assert_eq!(terminal.backend().buffer()[(area.x, area.y)].symbol(), "▼");
}

#[test]
fn tui_region_footer_hover_click_run_command_error_row_and_editor_hint_work() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::{
        TuiCursor, TuiEditorHint, TuiEffect, TuiHost, TuiLayoutEnv, TuiMouseButton, TuiMouseEvent,
        TuiMouseEventKind, TuiPlugin, TuiRegionPlacement, TuiRegionWidget, TuiRegisterContext,
        TuiRegistryBuilder,
    };
    use ratatui::buffer::Buffer;
    use ratatui::layout::Rect;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ClickableFooter {
        enabled: Arc<AtomicBool>,
    }

    impl TuiRegionWidget for ClickableFooter {
        fn id(&self) -> &str {
            "test-pill-footer"
        }

        fn placement(&self) -> TuiRegionPlacement {
            TuiRegionPlacement::Footer
        }

        fn desired_height(&self, _width: u16, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> u16 {
            u16::from(self.enabled.load(Ordering::Relaxed))
        }

        fn render(
            &self,
            area: Rect,
            buf: &mut Buffer,
            env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) {
            let label = format!(" [MODEL:{}] [CMD] ", env.active_model);
            buf.set_string(area.x, area.y, label, ratatui::style::Style::default());
        }

        fn hover_cursor(
            &self,
            local_x: u16,
            local_y: u16,
            _area: Rect,
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) -> TuiCursor {
            if local_y == 0 && (1..18).contains(&local_x) {
                TuiCursor::Pointer
            } else {
                TuiCursor::Default
            }
        }

        fn handle_mouse(
            &self,
            mouse: TuiMouseEvent,
            _area: Rect,
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) -> TuiEffect {
            if mouse.kind == TuiMouseEventKind::Press && mouse.button == TuiMouseButton::Left {
                if (1..18).contains(&mouse.x) {
                    return TuiEffect::RunCommand("/model".to_string());
                }
                if (19..25).contains(&mouse.x) {
                    return TuiEffect::RunCommand("/starline context".to_string());
                }
            }
            TuiEffect::None
        }
    }

    struct DemoHint;
    impl TuiEditorHint for DemoHint {
        fn id(&self) -> &str {
            "demo-hint"
        }

        fn hint(&self, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> Option<String> {
            Some("starline ready".to_string())
        }
    }

    struct DemoPlugin(Arc<AtomicBool>);
    impl TuiPlugin for DemoPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_tui_region(Arc::new(ClickableFooter {
                enabled: Arc::clone(&self.0),
            }));
            ctx.register_editor_hint(Arc::new(DemoHint));
            Ok(())
        }
    }

    let enabled = Arc::new(AtomicBool::new(true));
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("test.clickable-footer"),
            &DemoPlugin(Arc::clone(&enabled)),
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    app.composer.input.set_text("keep my draft");

    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface = ScreenTextSurface::capture(completed.buffer);
    let rendered = surface.plain_rows().join("\n");
    assert!(
        rendered.contains("[MODEL:gpt-5.6-sol]"),
        "custom footer should render model from TuiLayoutEnv:\n{rendered}"
    );
    assert!(
        rendered.contains("starline ready"),
        "registered TuiEditorHint should appear on composer top border:\n{rendered}"
    );

    let footer_row = 19u16;
    let mut clipboard = RecordingClipboard::default();

    // Hovering over the pill sets Pointer cursor; moving past it resets to Default.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: 4,
            row: footer_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Pointer);

    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: 40,
            row: footer_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Default);

    // Clicking [CMD] and [MODEL:...] queue RunCommand without touching the composer draft.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 21,
            row: footer_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 5,
            row: footer_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(
        app.host.pending_tui_commands,
        vec!["/starline context".to_string(), "/model".to_string()]
    );
    assert_eq!(app.composer.input.text(), "keep my draft");

    // Host renders transient error status below a custom footer region so errors stay visible.
    app.status = "Provider error: rate limited".to_string();
    let with_err = render_app(&app, 80, 20);
    assert!(with_err.contains("[MODEL:gpt-5.6-sol]"), "{with_err}");
    assert!(
        with_err.contains("Provider error: rate limited"),
        "{with_err}"
    );
    app.status = "Ready".to_string();

    // When desired_height() returns 0, the host falls back to the stock Pi footer.
    enabled.store(false, Ordering::Relaxed);
    let fallback = render_app(&app, 80, 20);
    assert!(
        !fallback.contains("[MODEL:gpt-5.6-sol]"),
        "disabled TuiRegionWidget must not render:\n{fallback}"
    );
    assert!(
        fallback.contains("gpt-5.6-sol"),
        "stock Pi footer should take over when footer region returns height 0:\n{fallback}"
    );
}

#[tokio::test]
async fn tui_popover_overlay_renders_above_anchor_and_dismisses_on_outside_click() {
    use pi_core::AbortHandle;
    use pi_plugin::ratatui::{
        TuiHost, TuiKeyCode, TuiKeyEvent, TuiMouseEvent, TuiOverlay, TuiOverlayPlacement,
        TuiOverlayUpdate,
    };
    use ratatui::buffer::Buffer;
    use ratatui::layout::Rect;
    use ratatui::style::Style;

    struct DemoPopover {
        clicks: usize,
    }

    impl TuiOverlay for DemoPopover {
        type Output = usize;

        fn title(&self) -> &str {
            "Demo Popover"
        }

        fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
            4u16.min(max_height)
        }

        fn placement(&self) -> TuiOverlayPlacement {
            TuiOverlayPlacement::Popover {
                anchor_x: 10,
                anchor_y: 19,
                max_width: 24,
                max_height: 4,
                outside_click: pi_plugin::ratatui::PopoverOutsideClick::DismissAndConsume,
            }
        }

        fn render(&self, area: Rect, buf: &mut Buffer, _host: &dyn TuiHost) {
            buf.set_string(
                area.x,
                area.y,
                format!("POPOVER clicks={}", self.clicks),
                Style::default(),
            );
        }

        fn handle_key(&mut self, key: TuiKeyEvent, _area: Rect) -> TuiOverlayUpdate<Self::Output> {
            match key.code {
                TuiKeyCode::Esc => TuiOverlayUpdate::Cancel,
                TuiKeyCode::Enter => TuiOverlayUpdate::Complete(self.clicks),
                _ => TuiOverlayUpdate::Ignored,
            }
        }

        fn handle_mouse(
            &mut self,
            mouse: TuiMouseEvent,
            _area: Rect,
        ) -> TuiOverlayUpdate<Self::Output> {
            if mouse.kind == pi_plugin::ratatui::TuiMouseEventKind::Press {
                self.clicks += 1;
                TuiOverlayUpdate::Handled
            } else {
                TuiOverlayUpdate::Ignored
            }
        }
    }

    let (launcher, mut overlay_rx, _repaint) = super::ratatui_host::tui_overlay_channel();
    let (_abort, signal) = AbortHandle::new();
    let handle = tokio::spawn({
        let launcher = launcher.clone();
        async move {
            launcher
                .run_overlay(DemoPopover { clicks: 0 }, signal)
                .await
        }
    });

    let req = overlay_rx.recv().await.expect("popover request received");
    let mut app = demo_app();
    app.composer.input.set_text("composer visible");
    // Popover does NOT push BottomPaneView::PluginOverlay.
    app.host.plugin_overlay = Some(req.overlay);
    app.host.plugin_overlay_signal = Some(req.signal);
    assert!(app.active_bottom_view().is_none());
    assert!(app.has_active_plugin_popover());

    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface = ScreenTextSurface::capture(completed.buffer);
    let rendered = surface.plain_rows().join("\n");
    assert!(rendered.contains("POPOVER clicks=0"), "{rendered}");
    assert!(
        rendered.contains("gpt-5.6-sol"),
        "footer must remain visible behind popover:\n{rendered}"
    );
    let pop_area = app.host.last_plugin_popover_area.get();
    assert!(!pop_area.is_empty());
    assert_eq!(
        pop_area.bottom(),
        19,
        "popover should sit above anchor_y=19"
    );

    let mut clipboard = RecordingClipboard::default();
    // Clicking inside the popover increments its click counter and keeps it open.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: pop_area.x + 2,
            row: pop_area.y,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert!(app.has_active_plugin_popover());
    let rendered_after = render_app(&app, 80, 20);
    assert!(
        rendered_after.contains("POPOVER clicks=1"),
        "{rendered_after}"
    );

    // Clicking outside the popover dismisses/cancels it.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 70,
            row: 2,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert!(!app.has_active_plugin_popover());
    assert_eq!(handle.await.unwrap().unwrap(), None);
}

#[tokio::test]
async fn bottom_pane_plugin_overlay_receives_mouse_and_popover_abort_closes_on_effect() {
    use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
    use pi_core::AbortHandle;
    use pi_plugin::ratatui::layout::Rect;
    use pi_plugin::ratatui::{
        TuiEffect, TuiHost, TuiKeyEvent, TuiMouseEvent, TuiMouseEventKind, TuiOverlay,
        TuiOverlayPlacement, TuiOverlayUpdate,
    };

    struct ClickableBottomOverlay {
        hovered: bool,
    }

    impl TuiOverlay for ClickableBottomOverlay {
        type Output = &'static str;

        fn title(&self) -> &str {
            "Clickable Bottom"
        }

        fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
            4u16.min(max_height)
        }

        fn render(&self, area: Rect, buf: &mut ratatui::buffer::Buffer, _host: &dyn TuiHost) {
            if !area.is_empty() {
                buf.set_string(
                    area.x,
                    area.y,
                    format!("BOTTOM hovered={}", self.hovered),
                    ratatui::style::Style::default(),
                );
            }
        }

        fn handle_key(&mut self, _key: TuiKeyEvent, _area: Rect) -> TuiOverlayUpdate<Self::Output> {
            TuiOverlayUpdate::Ignored
        }

        fn hover_cursor(
            &self,
            _mouse: TuiMouseEvent,
            _area: Rect,
        ) -> pi_plugin::ratatui::TuiCursor {
            pi_plugin::ratatui::TuiCursor::Pointer
        }

        fn handle_mouse(
            &mut self,
            mouse: TuiMouseEvent,
            _area: Rect,
        ) -> TuiOverlayUpdate<Self::Output> {
            match mouse.kind {
                TuiMouseEventKind::Move => {
                    self.hovered = true;
                    TuiOverlayUpdate::Handled
                }
                TuiMouseEventKind::Press => TuiOverlayUpdate::Complete("clicked"),
                _ => TuiOverlayUpdate::Ignored,
            }
        }
    }

    let (launcher, mut overlay_rx, _repaint) = super::ratatui_host::tui_overlay_channel();
    let (_abort, signal) = AbortHandle::new();
    let handle = tokio::spawn({
        let launcher = launcher.clone();
        async move {
            launcher
                .run_overlay(ClickableBottomOverlay { hovered: false }, signal)
                .await
        }
    });
    let req = overlay_rx.recv().await.expect("bottom overlay received");
    let mut app = demo_app();
    app.host.plugin_overlay = Some(req.overlay);
    app.host.plugin_overlay_signal = Some(req.signal);
    app.push_bottom_view(super::bottom_pane::BottomPaneView::PluginOverlay);

    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface = ScreenTextSurface::capture(completed.buffer);
    let area = app.host.last_plugin_bottom_pane_area.get();
    assert!(!area.is_empty());

    let mut clipboard = RecordingClipboard::default();
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x + 2,
            row: area.y,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(
        super::controller::effective_pointer_shape(&app),
        super::terminal::PointerShape::Pointer
    );
    assert!(render_app(&app, 80, 20).contains("BOTTOM hovered=true"));

    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: area.x + 2,
            row: area.y,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert!(app.active_bottom_view().is_none());
    assert_eq!(handle.await.unwrap().unwrap(), Some("clicked"));

    // Popover returning Effect(RunCommand) while aborting its handle closes immediately.
    struct ActionPopover {
        abort: Option<AbortHandle>,
    }

    impl TuiOverlay for ActionPopover {
        type Output = ();

        fn title(&self) -> &str {
            "Picker"
        }

        fn placement(&self) -> TuiOverlayPlacement {
            TuiOverlayPlacement::Popover {
                anchor_x: 4,
                anchor_y: 19,
                max_width: 30,
                max_height: 4,
                outside_click: pi_plugin::ratatui::PopoverOutsideClick::DismissAndConsume,
            }
        }

        fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
            4u16.min(max_height)
        }

        fn render(&self, area: Rect, buf: &mut ratatui::buffer::Buffer, _host: &dyn TuiHost) {
            if !area.is_empty() {
                buf.set_string(area.x, area.y, "PICKER", ratatui::style::Style::default());
            }
        }

        fn handle_key(&mut self, _key: TuiKeyEvent, _area: Rect) -> TuiOverlayUpdate<Self::Output> {
            TuiOverlayUpdate::Ignored
        }

        fn handle_mouse(
            &mut self,
            mouse: TuiMouseEvent,
            _area: Rect,
        ) -> TuiOverlayUpdate<Self::Output> {
            if mouse.kind == TuiMouseEventKind::Press {
                if let Some(abort) = self.abort.take() {
                    abort.abort();
                }
                TuiOverlayUpdate::Effect(TuiEffect::RunCommand("/thinking medium".to_string()))
            } else {
                TuiOverlayUpdate::Ignored
            }
        }
    }

    let (pop_abort, pop_signal) = AbortHandle::new();
    let pop_handle = tokio::spawn({
        let launcher = launcher.clone();
        async move {
            launcher
                .run_overlay(
                    ActionPopover {
                        abort: Some(pop_abort),
                    },
                    pop_signal,
                )
                .await
        }
    });
    let pop_req = overlay_rx.recv().await.expect("popover received");
    app.host.plugin_overlay = Some(pop_req.overlay);
    app.host.plugin_overlay_signal = Some(pop_req.signal);
    let completed2 = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface2 = ScreenTextSurface::capture(completed2.buffer);
    let pop_area = app.host.last_plugin_popover_area.get();
    assert!(!pop_area.is_empty());

    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: pop_area.x + 1,
            row: pop_area.y,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface2,
        &mut clipboard,
    );
    assert!(!app.has_active_plugin_popover());
    assert_eq!(
        app.host.pending_tui_commands,
        vec!["/thinking medium".to_string()]
    );
    let _ = pop_handle.await;
}

#[tokio::test]
async fn popover_close_and_outside_dismiss_do_not_click_through_to_transcript_on_mouse_up() {
    use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
    use pi_core::AbortHandle;
    use pi_plugin::ratatui::layout::Rect;
    use pi_plugin::ratatui::{
        TuiHost, TuiKeyEvent, TuiMouseEvent, TuiMouseEventKind, TuiOverlay, TuiOverlayPlacement,
        TuiOverlayUpdate,
    };

    struct ClosingPopover;

    impl TuiOverlay for ClosingPopover {
        type Output = ();

        fn title(&self) -> &str {
            "CloseOnClick"
        }

        fn placement(&self) -> TuiOverlayPlacement {
            TuiOverlayPlacement::Popover {
                anchor_x: 2,
                anchor_y: 12,
                max_width: 24,
                max_height: 4,
                outside_click: pi_plugin::ratatui::PopoverOutsideClick::DismissAndConsume,
            }
        }

        fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
            4u16.min(max_height)
        }

        fn render(&self, area: Rect, buf: &mut ratatui::buffer::Buffer, _host: &dyn TuiHost) {
            if !area.is_empty() {
                buf.set_string(area.x, area.y, "POP", ratatui::style::Style::default());
            }
        }

        fn handle_key(&mut self, _key: TuiKeyEvent, _area: Rect) -> TuiOverlayUpdate<Self::Output> {
            TuiOverlayUpdate::Ignored
        }

        fn handle_mouse(
            &mut self,
            mouse: TuiMouseEvent,
            _area: Rect,
        ) -> TuiOverlayUpdate<Self::Output> {
            if mouse.kind == TuiMouseEventKind::Press {
                TuiOverlayUpdate::Complete(())
            } else {
                TuiOverlayUpdate::Ignored
            }
        }
    }

    let mut app = demo_app();
    app.transcript.items.replace_all(vec![TranscriptItem::Tool {
        id: "call-behind-popover".into(),
        name: "bash".to_string(),
        detail: Some("echo hi".to_string()),
        input: Some(r#"{"command":"echo hi"}"#.to_string()),
        output: Some(
            "line1\nline2\nline3\nline4\nline5\nline6\nline7\nline8\nline9\nline10".to_string(),
        ),
        render_result: None,
        state: ToolState::Succeeded,
    }]);

    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
    let (launcher, mut overlay_rx, _repaint) = super::ratatui_host::tui_overlay_channel();
    let mut clipboard = RecordingClipboard::default();

    // First draw without popover to locate the collapsible tool row in the transcript.
    let base_completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let base_surface = ScreenTextSurface::capture(base_completed.buffer);
    let tool_row = base_surface
        .plain_rows()
        .iter()
        .position(|line| line.contains("echo hi"))
        .expect("tool row rendered") as u16;
    assert!(!app.item_expanded(0));

    // 1. Open popover overlapping the transcript, click inside to close it, then release mouse.
    let (_abort1, sig1) = AbortHandle::new();
    let h1 = tokio::spawn({
        let launcher = launcher.clone();
        async move { launcher.run_overlay(ClosingPopover, sig1).await }
    });
    let req1 = overlay_rx.recv().await.expect("popover 1");
    app.host.plugin_overlay = Some(req1.overlay);
    app.host.plugin_overlay_signal = Some(req1.signal);
    let c1 = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let s1 = ScreenTextSurface::capture(c1.buffer);
    let pop_area = app.host.last_plugin_popover_area.get();
    assert!(!pop_area.is_empty());

    let click_col = pop_area.x + 1;
    let click_row = pop_area.y;
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: click_col,
            row: click_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &s1,
        &mut clipboard,
    );
    assert!(!app.has_active_plugin_popover());
    // Releasing the mouse button over the tool row must NOT click through to the transcript.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: 4,
            row: tool_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &s1,
        &mut clipboard,
    );
    assert!(
        !app.item_expanded(0),
        "Up(Left) after popover-closing Down(Left) must not toggle transcript behind popover"
    );
    let _ = h1.await;

    // 2. Outside-click dismissal directly on the tool row must dismiss without toggling it.
    let (_abort2, sig2) = AbortHandle::new();
    let h2 = tokio::spawn({
        let launcher = launcher.clone();
        async move { launcher.run_overlay(ClosingPopover, sig2).await }
    });
    let req2 = overlay_rx.recv().await.expect("popover 2");
    app.host.plugin_overlay = Some(req2.overlay);
    app.host.plugin_overlay_signal = Some(req2.signal);
    let c2 = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let s2 = ScreenTextSurface::capture(c2.buffer);
    let outside_col = 40;
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: outside_col,
            row: tool_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &s2,
        &mut clipboard,
    );
    assert!(!app.has_active_plugin_popover());
    assert!(app.viewport.screen_selection.is_none());
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: outside_col,
            row: tool_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &s2,
        &mut clipboard,
    );
    assert!(
        !app.item_expanded(0),
        "outside-click dismissal must not click through to transcript"
    );
    let _ = h2.await;

    // 3. A subsequent normal click on the tool row works normally.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 4,
            row: tool_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &base_surface,
        &mut clipboard,
    );
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: 4,
            row: tool_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &base_surface,
        &mut clipboard,
    );
    assert!(
        app.item_expanded(0),
        "normal click after popover dismissal must still toggle transcript"
    );
}

#[test]
fn framed_transcript_middleware_shifts_links_for_hover_click_and_osc8() {
    use pi_plugin::ratatui::{
        AttachmentTransform, MarkdownOpts, NextTranscriptLayout, RenderedBlock, TranscriptEntry,
        TranscriptEntryKind, TranscriptLayout, TranscriptMiddleware, TuiHost, TuiLayoutEnv,
        TuiPlugin, TuiRegisterContext, TuiRegistryBuilder,
    };
    use ratatui::text::{Line, Span};
    use unicode_width::UnicodeWidthStr;

    struct FramedReplyMiddleware;
    impl TranscriptMiddleware for FramedReplyMiddleware {
        fn layout(
            &self,
            entries: &[TranscriptEntry],
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            _next: NextTranscriptLayout<'_>,
        ) -> TranscriptLayout {
            let mut blocks = Vec::new();
            for entry in entries {
                if let TranscriptEntryKind::Assistant { text, .. } = &entry.kind {
                    let rendered = host.render_markdown(
                        text,
                        MarkdownOpts {
                            width: Some(env.width.saturating_sub(6).max(10)),
                            padding_x: 0,
                            padding_y: 0,
                            code_block_indent: env.code_block_indent,
                            default_style: None,
                            hyperlinks: true,
                            streaming: false,
                            allow_mermaid: false,
                            show_images: false,
                            chip_prefix: None,
                            run_middleware: false,
                        },
                    );
                    let col_offset = env.pad + 2;
                    let prefix = format!("{}│ ", " ".repeat(env.pad));
                    let mut lines = vec![
                        Line::from(format!("{}╭─ assistant ─╮", " ".repeat(env.pad))),
                        Line::from(format!("{}│", " ".repeat(env.pad))),
                    ];
                    for mut body in rendered.lines {
                        body.spans.insert(0, Span::raw(prefix.clone()));
                        lines.push(body);
                    }
                    lines.push(Line::from(format!(
                        "{}╰─────────────╯",
                        " ".repeat(env.pad)
                    )));
                    let host_attachments = host.transform_attachments(
                        rendered.host_attachments,
                        AttachmentTransform {
                            skip_rows: 0,
                            max_rows: None,
                            max_cols: Some(env.width.saturating_sub(6).max(10)),
                            row_offset: 2,
                            col_offset,
                        },
                    );
                    blocks.push(RenderedBlock {
                        transcript_index: Some(entry.index),
                        extension_index: None,
                        group_key: None,
                        lines: Arc::new(lines),
                        spots: Arc::new(Vec::new()),
                        scroll_regions: Arc::new(Vec::new()),
                        background_spans: Arc::new(Vec::new()),
                        is_prompt_boundary: true,
                        working: false,
                        gap_before: Some(0),
                        host_attachments,
                    });
                }
            }
            TranscriptLayout {
                blocks,
                next_repaint_in_ms: None,
            }
        }
    }

    struct FramedReplyPlugin;
    impl TuiPlugin for FramedReplyPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_transcript_middleware(Arc::new(FramedReplyMiddleware));
            Ok(())
        }
    }

    let mut tui_builder = TuiRegistryBuilder::new();
    tui_builder
        .register_plugin(
            pi_core::PluginId::new("framed-reply"),
            &FramedReplyPlugin,
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();
    let mut regs = pi_plugin::RegistriesBuilder::new();
    tui_builder.install_into(&mut regs);
    let mut app = demo_app();
    app.transcript.show_startup_header = false;
    app.host.tui_registry = regs.freeze().tui_registry();
    app.transcript.items.replace_all(vec![TranscriptItem::Assistant {
        thinking: String::new(),
        text: "[查看 Deploy 部署单 #1042](https://deploy.example/1042) · [查看 `canary_rollout_r3` 频道](https://chat.example/canary)".to_string(),
        segments: Vec::new(),
        streaming: false,
        error: None,
    }]);

    let backend = TestBackend::new(96, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let surface = ScreenTextSurface::capture(completed.buffer);
    let area = app.viewport.last_transcript_area.get();
    let content_width = super::components::scrollbar::transcript_content_width(
        area.width,
        app.host.ui_settings.fullscreen_scrollbar,
    );
    let layout = super::layout_cache::cached_transcript_layout(
        &app,
        content_width,
        super::view::horizontal_gutter(area.width),
        app.effective_appearance(),
    );

    let block = &layout.blocks[0];
    assert_eq!(block.links.len(), 2, "links={:?}", block.links);
    let expected_row = 2usize;
    let body_text = block.lines[expected_row].to_string();
    for (link, label, url) in [
        (
            &block.links[0],
            "查看 Deploy 部署单 #1042",
            "https://deploy.example/1042",
        ),
        (
            &block.links[1],
            "查看 canary_rollout_r3 频道",
            "https://chat.example/canary",
        ),
    ] {
        assert_eq!(link.line, expected_row);
        assert_eq!(link.url, url);
        let before = body_text
            .split(label)
            .next()
            .expect("label rendered in framed body row");
        assert_eq!(link.col_start, UnicodeWidthStr::width(before));
        assert_eq!(link.col_end, link.col_start + UnicodeWidthStr::width(label));
    }

    let mut clipboard = RecordingClipboard::default();
    let header_screen_row = area.y + u16::try_from(block.start).unwrap();
    let link_screen_row = area.y + u16::try_from(block.start + expected_row).unwrap();
    let link_screen_col = area.x + u16::try_from(block.links[0].col_start).unwrap();

    // Hovering the top frame border at col 0 must NOT hit a ghost hyperlink.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: area.x,
            row: header_screen_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Default);

    // Hovering the actual framed link on row 2 yields PointerShape::Pointer.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Moved,
            column: link_screen_col,
            row: link_screen_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert_eq!(effective_pointer_shape(&app), PointerShape::Pointer);
}

#[tokio::test]
async fn abi_v3_popover_outside_click_passthrough_except_anchor_and_paste_and_complete_with_effect()
{
    use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
    use pi_core::AbortHandle;
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::layout::Rect;
    use pi_plugin::ratatui::{
        PopoverOutsideClick, TuiEffect, TuiHost, TuiKeyEvent, TuiLayoutEnv, TuiMouseEvent,
        TuiOverlay, TuiOverlayPlacement, TuiOverlayUpdate, TuiPlugin, TuiRegionPlacement,
        TuiRegionWidget, TuiRegisterContext, TuiRegistryBuilder,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FooterPills {
        left_clicks: AtomicUsize,
        right_clicks: AtomicUsize,
    }
    impl TuiRegionWidget for FooterPills {
        fn id(&self) -> &str {
            "pills"
        }
        fn placement(&self) -> TuiRegionPlacement {
            TuiRegionPlacement::Footer
        }
        fn desired_height(&self, _width: u16, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> u16 {
            1
        }
        fn render(
            &self,
            area: Rect,
            buf: &mut ratatui::buffer::Buffer,
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) {
            buf.set_string(area.x, area.y, "[LEFT]  [RIGHT]", Style::default());
        }
        fn handle_mouse(
            &self,
            mouse: TuiMouseEvent,
            _area: Rect,
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) -> TuiEffect {
            if mouse.kind == pi_plugin::ratatui::TuiMouseEventKind::Press {
                if mouse.x < 6 {
                    self.left_clicks.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.right_clicks.fetch_add(1, Ordering::Relaxed);
                }
                TuiEffect::Handled
            } else {
                TuiEffect::None
            }
        }
    }
    struct PillsPlugin(Arc<FooterPills>);
    impl TuiPlugin for PillsPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_tui_region(Arc::clone(&self.0) as Arc<dyn TuiRegionWidget>);
            Ok(())
        }
    }

    struct PastePopover {
        anchor: Rect,
        pasted: String,
    }
    impl TuiOverlay for PastePopover {
        type Output = String;
        fn title(&self) -> &str {
            "PastePopover"
        }
        fn placement(&self) -> TuiOverlayPlacement {
            TuiOverlayPlacement::Popover {
                anchor_x: self.anchor.x,
                anchor_y: self.anchor.y,
                max_width: 24,
                max_height: 3,
                outside_click: PopoverOutsideClick::DismissAndPassthroughExcept(self.anchor),
            }
        }
        fn desired_height(&self, _width: u16, max_height: u16) -> u16 {
            3u16.min(max_height)
        }
        fn render(&self, area: Rect, buf: &mut ratatui::buffer::Buffer, _host: &dyn TuiHost) {
            buf.set_string(area.x, area.y, &self.pasted, Style::default());
        }
        fn handle_key(&mut self, _key: TuiKeyEvent, _area: Rect) -> TuiOverlayUpdate<Self::Output> {
            TuiOverlayUpdate::Ignored
        }
        fn handle_paste(&mut self, text: &str) -> TuiOverlayUpdate<Self::Output> {
            self.pasted.push_str(text);
            TuiOverlayUpdate::CompleteWithEffect(
                self.pasted.clone(),
                TuiEffect::RunCommand("/status".to_string()),
            )
        }
    }

    let pills = Arc::new(FooterPills {
        left_clicks: AtomicUsize::new(0),
        right_clicks: AtomicUsize::new(0),
    });
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("test.pills"),
            &PillsPlugin(Arc::clone(&pills)),
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let (launcher, mut overlay_rx, repaint_notify) = super::ratatui_host::tui_overlay_channel();
    let repaint_waiter = tokio::spawn({
        let notify = Arc::clone(&repaint_notify);
        async move {
            notify.notified().await;
            true
        }
    });
    tokio::task::yield_now().await;
    launcher.repaint_handle().request_repaint();
    assert!(repaint_waiter.await.unwrap());

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
    let mut clipboard = RecordingClipboard::default();

    // First draw to locate the footer row.
    let c0 = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let s0 = ScreenTextSurface::capture(c0.buffer);
    let footer_row = s0
        .plain_rows()
        .iter()
        .position(|line| line.contains("[LEFT]"))
        .expect("footer pills rendered") as u16;
    let left_anchor = Rect::new(0, footer_row, 6, 1);

    // 1. Click on anchor rect dismisses popover WITHOUT re-firing [LEFT].
    let (_a1, sig1) = AbortHandle::new();
    let h1 = tokio::spawn({
        let launcher = launcher.clone();
        async move {
            launcher
                .run_overlay(
                    PastePopover {
                        anchor: left_anchor,
                        pasted: String::new(),
                    },
                    sig1,
                )
                .await
        }
    });
    let req1 = overlay_rx.recv().await.unwrap();
    app.host.plugin_overlay = Some(req1.overlay);
    app.host.plugin_overlay_signal = Some(req1.signal);
    let c1 = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let s1 = ScreenTextSurface::capture(c1.buffer);
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 2,
            row: footer_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &s1,
        &mut clipboard,
    );
    assert!(!app.has_active_plugin_popover());
    assert_eq!(pills.left_clicks.load(Ordering::Relaxed), 0);
    assert_eq!(h1.await.unwrap().unwrap(), None);

    // 2. Click outside anchor on [RIGHT] dismisses popover AND passes through to [RIGHT].
    let (_a2, sig2) = AbortHandle::new();
    let h2 = tokio::spawn({
        let launcher = launcher.clone();
        async move {
            launcher
                .run_overlay(
                    PastePopover {
                        anchor: left_anchor,
                        pasted: String::new(),
                    },
                    sig2,
                )
                .await
        }
    });
    let req2 = overlay_rx.recv().await.unwrap();
    app.host.plugin_overlay = Some(req2.overlay);
    app.host.plugin_overlay_signal = Some(req2.signal);
    let c2 = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let s2 = ScreenTextSurface::capture(c2.buffer);
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 10,
            row: footer_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &s2,
        &mut clipboard,
    );
    assert!(!app.has_active_plugin_popover());
    assert_eq!(pills.right_clicks.load(Ordering::Relaxed), 1);
    assert_eq!(h2.await.unwrap().unwrap(), None);

    // 3. Paste into popover invokes handle_paste and atomically completes + queues effect.
    let (_a3, sig3) = AbortHandle::new();
    let h3 = tokio::spawn({
        let launcher = launcher.clone();
        async move {
            launcher
                .run_overlay(
                    PastePopover {
                        anchor: left_anchor,
                        pasted: String::new(),
                    },
                    sig3,
                )
                .await
        }
    });
    let req3 = overlay_rx.recv().await.unwrap();
    app.host.plugin_overlay = Some(req3.overlay);
    app.host.plugin_overlay_signal = Some(req3.signal);
    assert!(super::controller::handle_paste(&mut app, "pasted-value"));
    assert!(!app.has_active_plugin_popover());
    assert_eq!(h3.await.unwrap().unwrap(), Some("pasted-value".to_string()));
    assert!(
        app.host
            .pending_tui_effects
            .contains(&TuiEffect::RunCommand("/status".to_string()))
    );
}

#[test]
fn cli_tui_host_render_diff_honors_context_lines() {
    use pi_plugin::ratatui::{DiffRenderRequest, TuiHost};

    let app = demo_app();
    let appearance = app.effective_appearance();
    let theme = app.active_theme(appearance);
    let md_app = app.effective_markdown_appearance(appearance);
    let host = super::ratatui_host::CliTuiHost::new(&app, &theme, appearance, md_app, None);
    let unified =
        "@@ -1,9 +1,9 @@\n ctx1\n ctx2\n ctx3\n ctx4\n-old\n+new\n ctx5\n ctx6\n ctx7\n ctx8\n";
    let rendered = host
        .render_diff(DiffRenderRequest {
            diff: unified,
            file_path: Some("demo.rs"),
            width: 80,
            split: false,
            split_min_width: 0,
            max_lines: None,
            context_lines: Some(1),
            show_expand_hint: false,
        })
        .expect("diff lines rendered");
    let text: Vec<String> = rendered.iter().map(ToString::to_string).collect();
    let joined = text.join("\n");
    assert!(joined.contains("old"), "{joined}");
    assert!(joined.contains("new"), "{joined}");
    assert!(joined.contains("ctx4"), "{joined}");
    assert!(joined.contains("ctx5"), "{joined}");
    assert!(
        !joined.contains("ctx1"),
        "outer context must be trimmed:\n{joined}"
    );
    assert!(
        !joined.contains("ctx8"),
        "outer context must be trimmed:\n{joined}"
    );
}

#[test]
fn chrome_and_region_revisions_do_not_invalidate_transcript_layout_cache() {
    use pi_plugin::PluginId;
    use pi_plugin::ratatui::layout::Rect;
    use pi_plugin::ratatui::{
        NextTranscriptLayout, TranscriptEntry, TranscriptLayout, TranscriptMiddleware, TuiHost,
        TuiLayoutEnv, TuiPlugin, TuiRegionPlacement, TuiRegionWidget, TuiRegisterContext,
        TuiRegistryBuilder,
    };
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    struct CountingMw(AtomicUsize);
    impl TranscriptMiddleware for CountingMw {
        fn layout(
            &self,
            entries: &[TranscriptEntry],
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            next: NextTranscriptLayout<'_>,
        ) -> TranscriptLayout {
            self.0.fetch_add(1, Ordering::Relaxed);
            next(entries, env, host)
        }
    }

    struct TickingFooter(AtomicU64);
    impl TuiRegionWidget for TickingFooter {
        fn id(&self) -> &str {
            "ticking-footer"
        }
        fn placement(&self) -> TuiRegionPlacement {
            TuiRegionPlacement::Footer
        }
        fn desired_height(&self, _w: u16, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> u16 {
            1
        }
        fn render(
            &self,
            area: Rect,
            buf: &mut ratatui::buffer::Buffer,
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) {
            let rev = self.0.load(Ordering::Relaxed);
            buf.set_string(area.x, area.y, format!("rev={rev}"), Style::default());
        }
        fn revision(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    struct SplitCachePlugin(Arc<CountingMw>, Arc<TickingFooter>);
    impl TuiPlugin for SplitCachePlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_transcript_middleware(Arc::clone(&self.0) as Arc<dyn TranscriptMiddleware>);
            ctx.register_tui_region(Arc::clone(&self.1) as Arc<dyn TuiRegionWidget>);
            Ok(())
        }
    }

    let mw = Arc::new(CountingMw(AtomicUsize::new(0)));
    let footer = Arc::new(TickingFooter(AtomicU64::new(1)));
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("test.split-cache"),
            &SplitCachePlugin(Arc::clone(&mw), Arc::clone(&footer)),
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());
    let layout1 =
        super::layout_cache::cached_transcript_layout(&app, 80, 1, app.effective_appearance());
    assert_eq!(mw.0.load(Ordering::Relaxed), 1);

    // Region revision + chrome_ui_revision advance -> transcript layout cache MUST stay hot.
    footer.0.fetch_add(1, Ordering::Relaxed);
    app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
    let layout2 =
        super::layout_cache::cached_transcript_layout(&app, 80, 1, app.effective_appearance());
    assert!(Arc::ptr_eq(&layout1, &layout2));
    assert_eq!(mw.0.load(Ordering::Relaxed), 1);

    // Transcript-affecting revision bump DOES rebuild layout cleanly.
    app.host.transcript_ui_revision = app.host.transcript_ui_revision.wrapping_add(1);
    let layout3 =
        super::layout_cache::cached_transcript_layout(&app, 80, 1, app.effective_appearance());
    assert!(!Arc::ptr_eq(&layout2, &layout3));
    assert_eq!(mw.0.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn background_scans_complete_off_ui_thread_and_discard_stale_requests() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("alpha.rs"), "fn alpha() {}\n").unwrap();
    let sessions_dir = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let current_session = sessions_dir.join("current.jsonl");

    let mut app = demo_app();
    app.session.cwd = dir.path().display().to_string();
    app.session.session_choices_source = Some((current_session, dir.path().to_path_buf()));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    app.set_background_scan_tx(tx);

    // 1. Triggering `@a` completion returns immediately without blocking and dispatches spawn_blocking.
    app.composer.input.set_text("@a");
    let immediate = super::slash_commands::cached_suggestions_for_app(&app);
    assert!(
        immediate.is_empty(),
        "initial async workspace scan should not block UI thread"
    );
    let scan_msg = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("workspace scan finishes in background")
        .expect("scan payload");
    assert!(app.apply_background_scan(scan_msg));
    let populated = super::slash_commands::cached_suggestions_for_app(&app);
    assert!(
        populated
            .iter()
            .any(|s| s.label.as_deref() == Some("alpha.rs")),
        "populated suggestions={populated:?}"
    );

    // 2. Stale session scan result is discarded when a newer request_id was issued.
    app.refresh_session_choices(false);
    assert!(app.host.session_scan_loading);
    let stale_id = app.host.session_scan_request_id.get();
    app.refresh_session_choices(true);
    let current_id = app.host.session_scan_request_id.get();
    assert_ne!(stale_id, current_id);
    assert!(
        !app.apply_background_scan(super::state::BackgroundScanResult::SessionChoices {
            request_id: stale_id,
            epoch: app.session.epoch,
            choices: Vec::new(),
        })
    );
    assert!(app.host.session_scan_loading);

    // Drain spawned scans and apply the matching current_id result.
    while let Ok(Some(msg)) =
        tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await
    {
        if app.apply_background_scan(msg) {
            break;
        }
    }
    assert!(!app.host.session_scan_loading);
}

#[test]
fn tidy_plugin_end_to_end_wheel_scrolls_standalone_and_level3_tools_with_chaining_and_reset() {
    use pi_plugin::ratatui::{TuiOverlayLauncher, TuiRegistryBuilder};
    use pi_plugin_tidy::{TidyCollapseTurns, TidyConfig, TidyPlugin};

    let dump =
        |buf: &ratatui::buffer::Buffer| ScreenTextSurface::capture(buf).plain_rows().join("\n");

    // ── Part 1: Standalone expanded tidy tool card + boundary scroll chaining ──
    let standalone_cfg = TidyConfig {
        enabled: true,
        collapse_turns: TidyCollapseTurns::Off,
        group_tools: false,
        ..TidyConfig::default()
    };
    let standalone_tidy = TidyPlugin::new(standalone_cfg);
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            PluginId::new("tidy"),
            &standalone_tidy,
            TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut app = demo_app();
    app.transcript.show_startup_header = false;
    app.host.ui_settings.fullscreen_scrollbar = pi_settings::FullscreenScrollbarSetting::Hidden;
    app.host.ui_settings.expanded_tool_max_lines = 8;
    app.host.tui_registry = Arc::new(builder.freeze());

    let long_output = (1..=30)
        .map(|i| format!("tidy-line-{i:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut items: Vec<TranscriptItem> = (0..10)
        .map(|i| TranscriptItem::User(format!("before-{i:02}")))
        .collect();
    let tool_idx = items.len();
    items.push(TranscriptItem::Tool {
        id: pi_core::ToolCallId::new("tidy-standalone"),
        name: "bash".to_string(),
        detail: Some("seq 1 30".to_string()),
        input: Some(r#"{"command":"seq 1 30"}"#.to_string()),
        output: Some(long_output.clone()),
        render_result: None,
        state: ToolState::Succeeded,
    });
    for i in 0..10 {
        items.push(TranscriptItem::User(format!("after-{i:02}")));
    }
    app.transcript.items.replace_all(items);
    app.toggle_item_expansion(tool_idx);

    let mut terminal = Terminal::new(TestBackend::new(80, 26)).unwrap();
    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    terminal.draw(|frame| draw(frame, &app, palette)).unwrap();

    let area = app.viewport.last_transcript_area.get();
    let layout = super::layout_cache::cached_transcript_layout(
        &app,
        area.width,
        super::view::horizontal_gutter(area.width),
        app.effective_appearance(),
    );
    let tool_block = layout
        .blocks
        .iter()
        .find(|b| b.transcript_index == Some(tool_idx))
        .expect("tidy standalone tool block");
    assert_eq!(tool_block.scroll_regions.len(), 1);
    let region = tool_block.scroll_regions[0].clone();
    let max_scroll = app.transcript_scroll_max().expect("max scroll");
    app.scroll_transcript_to(tool_block.start, max_scroll, false);
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let initial_screen = dump(completed.buffer);
    assert!(
        initial_screen.contains("1–8 / 31 ↕"),
        "expected tidy bottom scroll indicator:\n{initial_screen}"
    );
    let surface = ScreenTextSurface::capture(completed.buffer);
    let mut clipboard = RecordingClipboard::default();

    let outer_pinned = app.transcript_scroll_top(max_scroll);
    let hover_col = area.x + u16::try_from(region.col_start + 2).unwrap();
    let hover_row = area.y + u16::try_from(region.line_start + 1).unwrap();

    // Mouse ScrollDown advances inner tidy tool viewport without moving outer transcript.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: hover_col,
            row: hover_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    let first_offset = app.tool_scroll_offset(tool_idx as u64);
    assert!(first_offset > 0, "expected inner tidy scroll to advance");
    assert_eq!(app.transcript_scroll_top(max_scroll), outer_pinned);
    let completed = terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let after_scroll = dump(completed.buffer);
    let expected_range = format!("{}–{} / 31 ↕", first_offset + 1, first_offset + 8);
    assert!(
        after_scroll.contains(&expected_range),
        "expected {expected_range} after scroll:\n{after_scroll}"
    );

    // Scroll to bottom boundary, then one more ScrollDown chains to outer transcript.
    let inner_max = region
        .total_lines
        .saturating_sub(region.line_end - region.line_start);
    for _ in 0..30 {
        if app.tool_scroll_offset(tool_idx as u64) >= inner_max {
            break;
        }
        handle_mouse_event(
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: hover_col,
                row: hover_row,
                modifiers: KeyModifiers::NONE,
            },
            &mut app,
            &surface,
            &mut clipboard,
        );
    }
    assert_eq!(app.tool_scroll_offset(tool_idx as u64), inner_max);
    assert_eq!(app.transcript_scroll_top(max_scroll), outer_pinned);
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: hover_col,
            row: hover_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut app,
        &surface,
        &mut clipboard,
    );
    assert!(
        app.transcript_scroll_top(max_scroll) > outer_pinned,
        "bottom boundary wheel must chain to outer transcript"
    );

    // ── Part 2: Level-3 expanded tool inside an open tidy tool group + collapse ResetScroll ──
    let group_cfg = TidyConfig {
        enabled: true,
        collapse_turns: TidyCollapseTurns::Off,
        group_tools: true,
        group_open: true,
        ..TidyConfig::default()
    };
    let group_tidy = TidyPlugin::new(group_cfg);
    let mut g_builder = TuiRegistryBuilder::new();
    g_builder
        .register_plugin(
            PluginId::new("tidy"),
            &group_tidy,
            TuiOverlayLauncher::unavailable(),
        )
        .unwrap();

    let mut g_app = demo_app();
    g_app.transcript.show_startup_header = false;
    g_app.host.ui_settings.fullscreen_scrollbar = pi_settings::FullscreenScrollbarSetting::Hidden;
    g_app.host.ui_settings.expanded_tool_max_lines = 8;
    g_app.host.tui_registry = Arc::new(g_builder.freeze());
    g_app.transcript.items.replace_all(vec![
        TranscriptItem::Tool {
            id: pi_core::ToolCallId::new("grp-bash"),
            name: "bash".to_string(),
            detail: Some("seq 1 30".to_string()),
            input: Some(r#"{"command":"seq 1 30"}"#.to_string()),
            output: Some(long_output),
            render_result: None,
            state: ToolState::Succeeded,
        },
        TranscriptItem::Tool {
            id: pi_core::ToolCallId::new("grp-read"),
            name: "read".to_string(),
            detail: Some("Cargo.toml".to_string()),
            input: Some(r#"{"path":"Cargo.toml"}"#.to_string()),
            output: Some("[package]".to_string()),
            render_result: None,
            state: ToolState::Succeeded,
        },
    ]);

    let completed = terminal.draw(|frame| draw(frame, &g_app, palette)).unwrap();
    let g_area = g_app.viewport.last_transcript_area.get();
    let g_layout = super::layout_cache::cached_transcript_layout(
        &g_app,
        g_area.width,
        super::view::horizontal_gutter(g_area.width),
        g_app.effective_appearance(),
    );
    let group_block = g_layout
        .blocks
        .iter()
        .find(|b| b.tool_group_key.is_some())
        .expect("group block");
    let tool_spot = group_block
        .tui_spots
        .iter()
        .find(|s| s.action_id == "group_tool_row" && s.payload.ends_with("\n0"))
        .expect("group tool 0 spot")
        .clone();
    let g_surface = ScreenTextSurface::capture(completed.buffer);
    let spot_col = g_area.x + u16::try_from(tool_spot.col_start + 2).unwrap();
    let spot_row = g_area.y + u16::try_from(group_block.start + tool_spot.line).unwrap();

    // Click tool 0 row to expand at Level 3.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: spot_col,
            row: spot_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut g_app,
        &g_surface,
        &mut clipboard,
    );
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: spot_col,
            row: spot_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut g_app,
        &g_surface,
        &mut clipboard,
    );

    let completed = terminal.draw(|frame| draw(frame, &g_app, palette)).unwrap();
    let expanded_group_screen = dump(completed.buffer);
    assert!(
        expanded_group_screen.contains("↕ 1–8 / 31"),
        "expected Level-3 scroll footer:\n{expanded_group_screen}"
    );
    let e_layout = super::layout_cache::cached_transcript_layout(
        &g_app,
        g_area.width,
        super::view::horizontal_gutter(g_area.width),
        g_app.effective_appearance(),
    );
    let e_group = e_layout
        .blocks
        .iter()
        .find(|b| b.tool_group_key.is_some())
        .expect("expanded group block");
    assert_eq!(e_group.scroll_regions.len(), 1);
    let g_region = e_group.scroll_regions[0].clone();
    let g_surface = ScreenTextSurface::capture(completed.buffer);

    // Wheel scroll down inside Level-3 viewport.
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: g_area.x + u16::try_from(g_region.col_start + 2).unwrap(),
            row: g_area.y + u16::try_from(e_group.start + g_region.line_start + 1).unwrap(),
            modifiers: KeyModifiers::NONE,
        },
        &mut g_app,
        &g_surface,
        &mut clipboard,
    );
    let g_off = g_app.tool_scroll_offset(0);
    assert!(g_off > 0, "expected Level-3 tool scroll offset to advance");
    let completed = terminal.draw(|frame| draw(frame, &g_app, palette)).unwrap();
    let scrolled_group_screen = dump(completed.buffer);
    let expected_g_footer = format!("↕ {}–{} / 31", g_off + 1, g_off + 8);
    assert!(
        scrolled_group_screen.contains(&expected_g_footer),
        "expected {expected_g_footer}:\n{scrolled_group_screen}"
    );

    // Click tool 0 row again to collapse -> TuiEffect::ResetScroll clears offset back to 0!
    let g_surface = ScreenTextSurface::capture(completed.buffer);
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: spot_col,
            row: spot_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut g_app,
        &g_surface,
        &mut clipboard,
    );
    handle_mouse_event(
        MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: spot_col,
            row: spot_row,
            modifiers: KeyModifiers::NONE,
        },
        &mut g_app,
        &g_surface,
        &mut clipboard,
    );
    assert_eq!(
        g_app.tool_scroll_offset(0),
        0,
        "collapsing Level-3 tool must reset scroll offset via TuiEffect::ResetScroll"
    );
}

#[test]
fn replay_projects_durable_runs_tool_starts_text_phase_and_forwards_agent_settled_aborted() {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use pi_core::{
        AssistantMessage, ContentBlock, Message, ModelId, PluginId, ProviderId, StopReason,
        TextContent, TextPhase, ToolCall, ToolCallId, ToolReplay, ToolResultMessage, Usage,
        UserMessage,
        session::{AgentMessage, ProvisionedEntry, SessionEntry},
    };
    use pi_plugin::ratatui::{
        NextTranscriptLayout, TranscriptEntry, TranscriptLayout, TranscriptMiddleware,
        TranscriptRunOutcome, TranscriptRunSummary, TuiHost, TuiLayoutEnv, TuiLifecycleEvent,
        TuiPlugin, TuiRegisterContext, TuiRegistryBuilder,
    };
    use pi_session::{
        LaneRecord, LaneRecordEntry, MAIN_LANE, OperationIntent, OperationOutcome, SessionDocument,
        SessionHeader, SessionRecord, SessionStats, StepKind,
    };

    use crate::tui::ratatui_host::summarize_transcript_runs;
    use crate::tui::transcript::{RunReplayContext, push_history_record_with_meta_in_runs};

    let user_msg = Message::User(Arc::new(UserMessage::text("inspect", 1_000)));
    let asst_tool_msg = Message::Assistant(Arc::new(AssistantMessage {
        duration_ms: Some(1_000),
        ttft_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: vec![
            ContentBlock::Text(TextContent {
                text: "Checking file...".into(),
                text_signature: None,
                phase: Some(TextPhase::Commentary),
            }),
            ContentBlock::tool_call(ToolCall {
                id: ToolCallId::new("call-read-1"),
                name: "read".into(),
                namespace: None,
                arguments: serde_json::value::RawValue::from_string(r#"{"path":"a.rs"}"#.into())
                    .unwrap()
                    .into(),
                thought_signature: None,
            }),
        ],
        api: "responses".into(),
        provider: ProviderId::new("openai"),
        model: ModelId::new("gpt-5"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::ToolUse,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 2_000,
    }));
    let tool_res_msg = Message::ToolResult(Arc::new(ToolResultMessage {
        duration_ms: None,
        tool_call_id: ToolCallId::new("call-read-1"),
        tool_name: "read".into(),
        content: vec![ContentBlock::Text(TextContent::new("fn main() {}"))],
        details: None,
        usage: None,
        added_tool_names: None,
        is_error: false,
        timestamp_ms: 5_500,
    }));
    let asst_final_msg = Message::Assistant(Arc::new(AssistantMessage {
        duration_ms: Some(1_500),
        ttft_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: vec![ContentBlock::Text(TextContent {
            text: "Looks good.".into(),
            text_signature: None,
            phase: Some(TextPhase::FinalAnswer),
        })],
        api: "responses".into(),
        provider: ProviderId::new("openai"),
        model: ModelId::new("gpt-5"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::Stop,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 6_000,
    }));

    let make_session_record =
        |id: &str, seq: u64, parent_id: Option<&str>, ts: i64, msg: Message| {
            Arc::new(SessionRecord {
                id: id.into(),
                seq,
                parent_id: parent_id.map(str::to_string),
                timestamp_ms: ts,
                entry: Arc::new(SessionEntry::message(
                    AgentMessage::from_message(msg).unwrap(),
                )),
                raw: None,
            })
        };
    let records = vec![
        make_session_record("e-u1", 1, None, 1_000, user_msg.clone()),
        make_session_record("e-a1", 2, Some("e-u1"), 2_000, asst_tool_msg),
        make_session_record("e-t1", 3, Some("e-a1"), 5_500, tool_res_msg),
        make_session_record("e-a2", 4, Some("e-t1"), 6_000, asst_final_msg),
    ];
    let lane_records = vec![
        Arc::new(LaneRecord {
            id: "run-1".into(),
            seq: 1,
            lane: MAIN_LANE.into(),
            timestamp_ms: 1_000,
            record: Arc::new(LaneRecordEntry::OperationStarted {
                source_leaf_id: None,
                intent: OperationIntent::Run {
                    original_prompt: Vec::new(),
                    initial_messages: vec![ProvisionedEntry {
                        id: "e-u1".into(),
                        entry: Arc::new(SessionEntry::message(
                            AgentMessage::from_message(user_msg).unwrap(),
                        )),
                    }],
                    system_prompt_override: None,
                    resume_data: None,
                },
            }),
        }),
        Arc::new(LaneRecord {
            id: "step-1".into(),
            seq: 2,
            lane: MAIN_LANE.into(),
            timestamp_ms: 2_000,
            record: Arc::new(LaneRecordEntry::StepAttempt {
                run_id: "run-1".into(),
                step: StepKind::Assistant,
                attempt: 1,
                result_entry_id: "e-a1".into(),
                compaction_reason: None,
            }),
        }),
        Arc::new(LaneRecord {
            id: "tool-1".into(),
            seq: 3,
            lane: MAIN_LANE.into(),
            timestamp_ms: 3_500,
            record: Arc::new(LaneRecordEntry::ToolStarted {
                run_id: "run-1".into(),
                assistant_entry_id: "e-a1".into(),
                tool_index: 0,
                tool_call_id: "call-read-1".into(),
                tool_name: "read".into(),
                effective_args: serde_json::value::RawValue::from_string("{}".into())
                    .unwrap()
                    .into(),
                result_entry_id: "e-t1".into(),
                replay: ToolReplay::Safe,
            }),
        }),
        Arc::new(LaneRecord {
            id: "step-2".into(),
            seq: 4,
            lane: MAIN_LANE.into(),
            timestamp_ms: 6_000,
            record: Arc::new(LaneRecordEntry::StepAttempt {
                run_id: "run-1".into(),
                step: StepKind::Assistant,
                attempt: 1,
                result_entry_id: "e-a2".into(),
                compaction_reason: None,
            }),
        }),
        Arc::new(LaneRecord {
            id: "fin-1".into(),
            seq: 5,
            lane: MAIN_LANE.into(),
            timestamp_ms: 8_000,
            record: Arc::new(LaneRecordEntry::OperationFinished {
                run_id: "run-1".into(),
                outcome: OperationOutcome::Completed,
                error: None,
                suspend_reason: None,
            }),
        }),
    ];
    let doc = SessionDocument {
        header: SessionHeader::new("sess-runs"),
        entries: records.clone(),
        records: lane_records,
        lanes: Vec::new(),
        log: Vec::new(),
        name: None,
        labels: HashMap::new(),
        stats: SessionStats::default(),
    };

    let summarized_runs = summarize_transcript_runs(&doc);
    assert_eq!(summarized_runs.len(), 1);
    assert_eq!(summarized_runs[0].run_id, "run-1");
    assert_eq!(summarized_runs[0].started_at_ms, 1_000);
    assert_eq!(summarized_runs[0].finished_at_ms, Some(8_000));
    assert_eq!(summarized_runs[0].outcome, TranscriptRunOutcome::Completed);

    let run_ctx = RunReplayContext::from_runs(&summarized_runs);
    let mut items = Vec::new();
    let mut meta = HashMap::new();
    for record in &records {
        push_history_record_with_meta_in_runs(&mut items, &mut meta, record, Some(&run_ctx), None);
    }
    // Expected items: [0: User, 1: Assistant(Commentary), 2: Tool(read), 3: Assistant(FinalAnswer)]
    assert_eq!(items.len(), 4);
    assert_eq!(meta[&0].entry_id.as_deref(), Some("e-u1"));
    assert_eq!(meta[&0].run_id.as_deref(), Some("run-1"));
    assert_eq!(meta[&1].text_phase, Some(TextPhase::Commentary));
    assert_eq!(meta[&1].run_id.as_deref(), Some("run-1"));
    assert_eq!(meta[&2].run_id.as_deref(), Some("run-1"));
    assert_eq!(meta[&2].tool_started_at_ms, Some(3_500));
    assert_eq!(meta[&2].timestamp_ms, Some(5_500));
    assert_eq!(meta[&2].duration_ms, Some(2_000));
    assert_eq!(meta[&3].text_phase, Some(TextPhase::FinalAnswer));
    assert_eq!(meta[&3].run_id.as_deref(), Some("run-1"));

    // Verify `AgentSettled` forwards real `aborted: true`, `run_id`, and durable `run` summary.
    type SettledCapture = (bool, Option<String>, Option<TranscriptRunSummary>);
    #[derive(Default)]
    struct CaptureMiddleware {
        settled: Mutex<Option<SettledCapture>>,
    }
    impl TranscriptMiddleware for CaptureMiddleware {
        fn layout(
            &self,
            entries: &[TranscriptEntry],
            env: &TuiLayoutEnv<'_>,
            host: &dyn TuiHost,
            next: NextTranscriptLayout<'_>,
        ) -> TranscriptLayout {
            next(entries, env, host)
        }

        fn on_tui_event(&self, event: TuiLifecycleEvent<'_>, _now_ms: i64) {
            if let TuiLifecycleEvent::AgentSettled {
                aborted,
                run_id,
                run,
                ..
            } = event
            {
                *self.settled.lock().unwrap() =
                    Some((aborted, run_id.map(str::to_string), run.cloned()));
            }
        }
    }

    struct CapturePlugin(Arc<CaptureMiddleware>);
    impl TuiPlugin for CapturePlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_transcript_middleware(Arc::clone(&self.0) as Arc<dyn TranscriptMiddleware>);
            Ok(())
        }
    }

    let capture = Arc::new(CaptureMiddleware::default());
    let mut reg_builder = TuiRegistryBuilder::new();
    reg_builder
        .register_plugin(
            PluginId::new("capture"),
            &CapturePlugin(Arc::clone(&capture)),
            pi_plugin::ratatui::TuiOverlayLauncher::unavailable(),
        )
        .expect("register capture plugin");

    let mut app = App::for_test();
    app.host.tui_registry = Arc::new(reg_builder.freeze());
    app.session.active_run_id = Some("run-abort".into());
    let aborted_run = TranscriptRunSummary {
        run_id: "run-abort".into(),
        started_at_ms: 10_000,
        finished_at_ms: Some(12_000),
        outcome: TranscriptRunOutcome::Aborted,
        entry_ids: Vec::new(),
        tool_start_times: std::collections::BTreeMap::new(),
    };
    app.apply_session_event_with_runs(
        pi_session::AgentSessionEvent::AgentSettled { aborted: true },
        Some("run-abort".into()),
        Some(vec![aborted_run.clone()]),
    );

    let recorded = capture
        .settled
        .lock()
        .unwrap()
        .clone()
        .expect("AgentSettled must reach middleware");
    assert!(recorded.0);
    assert_eq!(recorded.1.as_deref(), Some("run-abort"));
    assert_eq!(recorded.2, Some(aborted_run));
}
