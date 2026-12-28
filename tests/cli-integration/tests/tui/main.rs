mod background_shells;
mod command_completions;
mod commands_and_pickers;
mod composer_and_selection;
mod presenters;
mod subagents;
mod transcript_and_layout;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use pi_coding::ProjectTrustService;
use pi_contract::CommandSpec;
use pi_core::{
    AgentEvent, ContentBlock, Message, ModelId, ModelSpec, ProviderId, StopReason, ToolCallId,
};
use pi_session::{
    AgentSessionEvent, CompactionEntry, PreparedSessionGeneration, QueueSnapshot, Session,
    SessionEntry, SessionGenerationRequest, SessionHeader, SessionInput, SessionManager,
    SessionOptions, SessionRecord, SessionRuntimeInventory,
};
use pi_tui_runtime::bottom_pane::*;
use pi_tui_runtime::clipboard::ClipboardWriter;
use pi_tui_runtime::components::ComposerInput;
use pi_tui_runtime::controller::*;
use pi_tui_runtime::event_loop::spawn_pending_edit_previews;
use pi_tui_runtime::layout_cache::*;
use pi_tui_runtime::message::AppMessage;
use pi_tui_runtime::session_catalog::*;
use pi_tui_runtime::slash_commands::*;
use pi_tui_runtime::state::*;
use pi_tui_runtime::terminal::*;
use pi_tui_runtime::text_selection::{ScreenSelection, ScreenTextSurface};
use pi_tui_runtime::transcript::*;
use pi_tui_runtime::view::*;
use pi_tui_runtime::*;
use ratatui::Terminal;
use ratatui::backend::{CrosstermBackend, TestBackend};
use ratatui::layout::{Position, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Line;
use ratatui::{TerminalOptions, Viewport};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use unicode_width::UnicodeWidthStr;

#[derive(Default)]
struct RecordingClipboard {
    text: Option<String>,
}

impl ClipboardWriter for RecordingClipboard {
    fn set_text(&mut self, text: &str) -> Result<(), String> {
        self.text = Some(text.to_string());
        Ok(())
    }
}

struct FailingClipboard;

fn billed_usage(input: u64, output: u64, cache_read: u64, cache_write: u64) -> pi_core::Usage {
    pi_core::Usage {
        input,
        output,
        cache_read,
        cache_write,
        total_tokens: input + output + cache_read + cache_write,
        ..pi_core::Usage::default()
    }
}

fn agent_message(message: Message) -> pi_session::AgentMessage {
    pi_session::AgentMessage::from_message(message).unwrap()
}

fn raw_json(value: serde_json::Value) -> Arc<serde_json::value::RawValue> {
    Arc::from(serde_json::value::to_raw_value(&value).unwrap())
}

impl ClipboardWriter for FailingClipboard {
    fn set_text(&mut self, _text: &str) -> Result<(), String> {
        Err("clipboard denied".to_string())
    }
}

pub(crate) fn coding_test_app() -> App {
    let mut app = App::for_test();
    app.host.presenters = Arc::new(pi_coding::builtin_tool_presenters());
    app
}

pub(crate) fn demo_app() -> App {
    let mut app = coding_test_app();
    app.transcript.items = pi_tui_runtime::transcript::TranscriptStore::from_vec(vec![
        TranscriptItem::User("把插件 reload 的边界再收紧一点。".to_string()),
        TranscriptItem::Assistant {
            thinking: String::new(),
            text: "我会保留正在运行的 session，并原子替换完整插件 generation。\n\n- 新请求看到新 generation\n- 当前请求继续使用旧 generation".to_string(),
            segments: Vec::new(),
            streaming: false,
            error: None,
        },
        TranscriptItem::Tool {
            render_result: None,
            id: ToolCallId::new("call-read"),
            name: "read".to_string(),
            detail: Some("crates/pi-runtime/src/lib.rs".to_string()),
            input: Some("{\n  \"path\": \"crates/pi-runtime/src/lib.rs\"\n}".to_string()),
            output: Some("file contents".to_string()),
            state: ToolState::Succeeded,
        },
        TranscriptItem::Shell {
            command: "cargo test -p pi-runtime".to_string(),
            output: "running 18 tests\ntest result: ok. 18 passed".to_string(),
            excluded_from_context: false,
            state: ShellState::Finished {
                exit_code: Some(0),
                cancelled: false,
                timed_out: false,
                truncated: false,
            },
        },
    ]);
    app.composer.input = ComposerInput::from_text("继续完善 reload 测试");
    app.session.queue = QueueSnapshot {
        steering: Vec::new(),
        follow_up: vec!["完成后跑完整测试".to_string()],
        items: Vec::new(),
    };
    app.session.command_specs = vec![CommandSpec {
        name: "skill:code-review".to_string(),
        description: "Review changes against repository standards".to_string(),
        argument_hint: Some("[task]".to_string()),
    }];
    app.session.model = "gpt-5.6-sol".to_string();
    app.session.thinking = "high".to_string();
    app.session.session_tokens = 12_450;
    app.session.session_usage = pi_core::Usage {
        input: 8_450,
        output: 4_000,
        total_tokens: 12_450,
        ..pi_core::Usage::default()
    };
    app.session.context_tokens = Some(8_192);
    app
}

fn render_app(app: &App, width: u16, height: u16) -> String {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).unwrap();
    let palette = UiPalette::from_background(Some(RgbColor::new(255, 255, 255)));
    terminal.draw(|frame| draw(frame, app, palette)).unwrap();
    let buffer = terminal.backend().buffer();
    let mut screen = String::new();
    for y in 0..height {
        let mut line = String::new();
        for x in 0..width {
            line.push_str(buffer[(x, y)].symbol());
        }
        screen.push_str(line.trim_end());
        screen.push('\n');
    }
    screen
}

fn mouse_event(kind: MouseEventKind) -> MouseEvent {
    MouseEvent {
        kind,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::NONE,
    }
}

fn blank_surface(width: u16, height: u16) -> ScreenTextSurface {
    let area = Rect::new(0, 0, width, height);
    ScreenTextSurface::capture(&ratatui::buffer::Buffer::empty(area))
}

fn drag_screen_selection(
    app: &mut App,
    surface: &ScreenTextSurface,
    start: (u16, u16),
    end: (u16, u16),
) {
    for (kind, (column, row)) in [
        (MouseEventKind::Down(MouseButton::Left), start),
        (MouseEventKind::Drag(MouseButton::Left), end),
        (MouseEventKind::Up(MouseButton::Left), end),
    ] {
        handle_mouse(
            MouseEvent {
                kind,
                column,
                row,
                modifiers: KeyModifiers::NONE,
            },
            app,
            surface,
        );
    }
}

fn contrast_ratio(foreground: Color, background: (u8, u8, u8)) -> f64 {
    let Color::Rgb(red, green, blue) = foreground else {
        panic!("expected a true-color syntax highlight, got {foreground:?}");
    };
    let foreground = relative_luminance((red, green, blue));
    let background = relative_luminance(background);
    let (lighter, darker) = if foreground > background {
        (foreground, background)
    } else {
        (background, foreground)
    };
    (lighter + 0.05) / (darker + 0.05)
}

fn relative_luminance((red, green, blue): (u8, u8, u8)) -> f64 {
    fn channel(value: u8) -> f64 {
        let value = f64::from(value) / 255.0;
        if value <= 0.04045 {
            value / 12.92
        } else {
            ((value + 0.055) / 1.055).powf(2.4)
        }
    }

    0.2126 * channel(red) + 0.7152 * channel(green) + 0.0722 * channel(blue)
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn find_buffer_row(
    buffer: &ratatui::buffer::Buffer,
    width: u16,
    height: u16,
    needle: &str,
) -> Option<u16> {
    (0..height).find(|&y| {
        let row = (0..width)
            .map(|x| buffer[(x, y)].symbol())
            .collect::<String>();
        row.contains(needle)
    })
}

fn find_buffer_position(
    buffer: &ratatui::buffer::Buffer,
    width: u16,
    height: u16,
    needle: &str,
) -> Option<(u16, u16)> {
    (0..height).find_map(|y| {
        (0..width)
            .find(|&x| {
                (x..width)
                    .map(|column| buffer[(column, y)].symbol())
                    .collect::<String>()
                    .starts_with(needle)
            })
            .map(|x| (x, y))
    })
}

struct TestTrustPort(ProjectTrustService);

impl pi_tui_runtime::TrustPort for TestTrustPort {
    fn is_trusted(&self, cwd: &std::path::Path) -> bool {
        matches!(
            self.0.evaluate_resource_access(cwd),
            Ok(pi_coding::ProjectTrustEvaluation::Known(true))
        )
    }

    fn manual_options(
        &self,
        cwd: &std::path::Path,
    ) -> Result<Vec<pi_tui_runtime::TrustOption>, String> {
        self.0
            .manual_options(cwd)
            .map(|opts| {
                opts.into_iter()
                    .map(|opt| pi_tui_runtime::TrustOption { label: opt.label })
                    .collect()
            })
            .map_err(|e| e.to_string())
    }

    fn apply_option(&self, cwd: &std::path::Path, option_index: usize) -> Result<bool, String> {
        let opts = self.0.manual_options(cwd).map_err(|e| e.to_string())?;
        let Some(opt) = opts.get(option_index) else {
            return Err(format!("invalid trust option index {option_index}"));
        };
        let trusted = self.0.apply_option(cwd, opt).map_err(|e| e.to_string())?;
        self.0.remember(cwd, trusted).map_err(|e| e.to_string())?;
        Ok(trusted)
    }
}

fn trust_port(service: ProjectTrustService) -> TestTrustPort {
    TestTrustPort(service)
}
