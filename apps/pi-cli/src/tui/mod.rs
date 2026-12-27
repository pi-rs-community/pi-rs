//! Interactive Ratatui frontend owning terminal presentation, input routing, and event loop orchestration.
//!
//! Organized into explicit layers:
//! - [`platform`]: terminal setup, raw input decoding, clipboard, keybindings, system theme detection
//! - [`model`]: decomposed [`App`] state, versioned transcript store, search, session catalog
//! - [`ui`]: pure Ratatui rendering, layout cache, diffing, bottom-pane modals, themes, components
//! - [`commands`]: built-in slash command registry, completion queries, unified router, async effects
//! - [`controller`]: keyboard, mouse, selection, and action dispatch
//! - [`host`]: Ratatui plugin ABI bridge and JS/host UI extension surface
//! - [`event_loop`]: async Tokio event loop and frame scheduling

use std::path::{Path, PathBuf};
use std::time::Duration;

mod bench_harness;
pub(in crate::tui) mod commands;
pub(in crate::tui) mod controller;
pub(in crate::tui) mod event_loop;
pub(in crate::tui) mod host;
pub(in crate::tui) mod model;
pub(in crate::tui) mod platform;
pub(in crate::tui) mod ui;

#[cfg(test)]
mod tests;

// Public crate-level exports preserved for CLI/modes/markdown callers.
pub(crate) use bench_harness::bench_support;
pub(crate) use event_loop::{TuiHostHooks, run};
pub(crate) use host::{extensions, ratatui_host};
#[cfg(feature = "daemon")]
pub(crate) use model::state::InputHistory;
pub(crate) use model::transcript::{ShellState, ToolPreviewProvider, ToolState};
#[cfg(feature = "daemon")]
pub(crate) use pi_tui_kit::components::ComposerInput;
#[cfg(feature = "daemon")]
pub(crate) use pi_tui_kit::text_selection::{ScreenSelection, ScreenTextSurface};
pub(crate) use pi_tui_kit::theme;
#[cfg(feature = "daemon")]
pub(crate) use platform::clipboard::{ClipboardWriter, SystemClipboard};
#[cfg(feature = "daemon")]
pub(crate) use platform::input::InputStream;
#[cfg(feature = "daemon")]
pub(crate) use platform::keybindings::{AppAction, KeybindingsManager};
#[cfg(all(test, feature = "daemon"))]
pub(crate) use platform::terminal::RgbColor;
#[cfg(all(test, feature = "daemon"))]
pub(crate) use platform::terminal::TerminalAppearance;
#[cfg(feature = "daemon")]
pub(crate) use platform::terminal::{
    ScrollDirection, ScrollInputNormalizer, UiPalette, hardware_cursor_enabled, sync_ime_cursor,
};
pub(crate) use platform::terminal::{
    TerminalSession, install_terminal_panic_hook_once, mark_raw_terminal_active,
    select_project_trust, take_active_terminal_fullscreen,
};
pub(crate) use ui::{presentation, settings_view, tool_renderers};

// Ergonomic intra-TUI module aliases so internal layers keep concise imports.
pub(in crate::tui) use commands as slash_commands;
pub(in crate::tui) use model::{message, search, session_catalog, state, transcript};
pub(in crate::tui) use pi_tui_kit::{components, diff, system_theme, text_selection};
pub(in crate::tui) use platform::{clipboard, input, keybindings, terminal};
pub(in crate::tui) use ui::{bottom_pane, footer, layout_cache, login_dialog, pi_logo, view};

pub(in crate::tui) const fn mermaid_rendering_mode(
    setting: pi_settings::MermaidModeSetting,
) -> pi_markdown::MermaidRenderingMode {
    match setting {
        pi_settings::MermaidModeSetting::Off => pi_markdown::MermaidRenderingMode::Off,
        pi_settings::MermaidModeSetting::Final => pi_markdown::MermaidRenderingMode::Final,
        pi_settings::MermaidModeSetting::Streaming => pi_markdown::MermaidRenderingMode::Streaming,
    }
}

pub(in crate::tui) const fn scrollbar_mode(
    setting: pi_settings::FullscreenScrollbarSetting,
) -> pi_tui_kit::ScrollbarMode {
    match setting {
        pi_settings::FullscreenScrollbarSetting::Hidden => pi_tui_kit::ScrollbarMode::Hidden,
        pi_settings::FullscreenScrollbarSetting::Auto => pi_tui_kit::ScrollbarMode::Auto,
        pi_settings::FullscreenScrollbarSetting::Always => pi_tui_kit::ScrollbarMode::Always,
    }
}

pub(crate) const ACTIVITY_ANIMATION_INTERVAL: Duration = Duration::from_millis(80);
pub(crate) const MIN_FRAME_INTERVAL: Duration = Duration::from_nanos(8_333_334);
pub(crate) const ACTIVITY_FRAME_COUNT: usize = 10;
pub(in crate::tui) const PAGE_SCROLL_OVERLAP: usize = 4;
pub(in crate::tui) const MAX_DRAINED_INPUT_PACKETS: usize = 256;
#[cfg(test)]
pub(in crate::tui) const COMPOSER_TEXT_OFFSET: u16 = 0;

pub(crate) fn most_recent_session_path(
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

#[cfg(feature = "daemon")]
pub(crate) fn render_standalone_tool_presentation(
    doc: &pi_contract::Presentation,
    width: usize,
    expand_hint: &str,
    theme: &theme::Theme,
) -> Vec<ratatui::text::Line<'static>> {
    let preferences = pi_contract::PresentationPreferences::default();
    presentation::render_presentation(
        doc,
        &presentation::PresentationRenderCtx {
            pad: 1,
            width: width.max(1),
            expand_hint,
            code_indent: "  ",
            hyperlinks: false,
            mermaid_mode: pi_settings::MermaidModeSetting::Off,
            show_images: false,
            animation_frame: 0,
            preferences,
            theme,
        },
    )
    .lines
}
