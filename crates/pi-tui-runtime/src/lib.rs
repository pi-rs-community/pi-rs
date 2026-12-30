#![allow(dead_code)]

//! Generic Ratatui TUI runtime (`pi-tui-runtime`) over [`SessionPort`].
//!
//! Drives both local in-process sessions ([`LocalSessionPort`]) and remote daemon/gateway
//! sessions ([`RpcClientSessionPort`] over `daemon.sock` or `WSS /v1/ws` `pi-rpc` v2) through
//! a single Ratatui presentation, Markdown/Tidy/Starline, approval, and session-picker engine.

use std::path::{Path, PathBuf};
use std::time::Duration;

pub mod attach;
mod bench_harness;
pub mod commands;
pub mod controller;
pub mod event_loop;
pub mod host;
pub mod model;
pub mod platform;
pub mod ports;
pub mod ui;
pub mod workspace_meta;

pub use attach::{
    AttachExit, app_from_remote_snapshot, apply_rpc_event_frame, render_attached_test_frame_lines,
    render_local_test_frame_lines, run_attached,
};
pub use bench_harness::bench_support;
pub use event_loop::{TuiHostHooks, run};
pub use host::{extensions, ratatui_host};
pub use model::state::InputHistory;
pub use model::transcript::{ShellState, ToolPreviewProvider, ToolState};
pub use pi_markdown as markdown;
pub use pi_tui_kit::{
    RgbColor, TerminalAppearance, components, diff, system_theme, text_selection, theme,
};
pub use platform::clipboard::{
    CLIPBOARD_COMMAND_TIMEOUT, ClipboardCopyCompleted, ClipboardCopyFeedback, ClipboardWorker,
    ClipboardWriter, SystemClipboard,
};
pub use platform::input::InputStream;
pub use platform::keybindings::{AppAction, KeybindingsManager};
pub use platform::terminal::{
    ScrollDirection, ScrollInputNormalizer, TerminalSession, UiPalette, hardware_cursor_enabled,
    install_terminal_panic_hook_once, mark_raw_terminal_active, select_project_trust,
    sync_ime_cursor, take_active_terminal_fullscreen,
};
pub use ports::{
    ApprovalDecisionInput, AuthPort, AuthPrompter, AuthProviderInfo, InitialSettingsSeed,
    LocalSessionPort, NoopAuthPort, NoopTrustPort, RemoteSessionSnapshot, RpcClientSessionPort,
    SessionPort, SessionSummary, SessionTakeoverTarget, TrustOption, TrustPort, TrustPromptRequest,
    TuiRuntimeChannels, open_browser,
};
pub use ui::{presentation, settings_view, tool_renderers};
pub use workspace_meta::{assistant_text, shell_command};

// Ergonomic intra-crate module aliases matching legacy `apps/pi-cli/src/tui/mod.rs`.
pub use commands as slash_commands;
pub use model::{message, search, session_catalog, state, transcript};
pub use platform::{clipboard, input, keybindings, terminal};
pub use ui::{bottom_pane, footer, layout_cache, login_dialog, pi_logo, view};

pub const ACTIVITY_ANIMATION_INTERVAL: Duration = Duration::from_millis(80);
pub const MIN_FRAME_INTERVAL: Duration = Duration::from_nanos(8_333_334);
pub const ACTIVITY_FRAME_COUNT: usize = 10;
pub const PAGE_SCROLL_OVERLAP: usize = 4;
pub const MAX_DRAINED_INPUT_PACKETS: usize = 256;
pub const COMPOSER_TEXT_OFFSET: u16 = 0;

pub const fn mermaid_rendering_mode(
    setting: pi_settings::MermaidModeSetting,
) -> pi_markdown::MermaidRenderingMode {
    match setting {
        pi_settings::MermaidModeSetting::Off => pi_markdown::MermaidRenderingMode::Off,
        pi_settings::MermaidModeSetting::Final => pi_markdown::MermaidRenderingMode::Final,
        pi_settings::MermaidModeSetting::Streaming => pi_markdown::MermaidRenderingMode::Streaming,
    }
}

pub const fn scrollbar_mode(
    setting: pi_settings::FullscreenScrollbarSetting,
) -> pi_tui_kit::ScrollbarMode {
    match setting {
        pi_settings::FullscreenScrollbarSetting::Hidden => pi_tui_kit::ScrollbarMode::Hidden,
        pi_settings::FullscreenScrollbarSetting::Auto => pi_tui_kit::ScrollbarMode::Auto,
        pi_settings::FullscreenScrollbarSetting::Always => pi_tui_kit::ScrollbarMode::Always,
    }
}

pub fn open_external_http_url(url: &str) -> Result<(), String> {
    pi_core::browser::open_external_http_url(url)
}

pub fn most_recent_session_path(
    probe_path: &Path,
    cwd: &Path,
    workspace_preset: Option<&str>,
) -> Option<PathBuf> {
    session_catalog::discover_session_choices_for_workspace(
        probe_path,
        cwd,
        workspace_preset,
        false,
    )
    .into_iter()
    .next()
    .map(|choice| choice.path)
}
