#![forbid(unsafe_code)]
#![allow(dead_code)]

//! Reusable Ratatui TUI toolkit (`pi-tui-kit`):
//! - Compile-time built-in static themes + custom JSON theme engine (`theme`)
//! - Adaptive terminal `system` theme generator (`system_theme`)
//! - Unified and side-by-side split diff renderers + context trimmer (`diff`, `diff_context`)
//! - Screen text surface & mouse selection (`text_selection`)
//! - Shared chrome & widget primitives (`components`)
//! - Layered JSON settings store (`store`), fast `.git/HEAD` branch lookup (`git`),
//!   and compact token/duration formatters (`format`)

pub mod color;
pub mod color_math;
pub mod components;
pub mod diff;
pub mod diff_context;
pub mod format;
pub mod git;
pub mod store;
pub mod system_theme;
pub mod text_selection;
pub mod theme;

pub use color::{RgbColor, TerminalAppearance};
pub use color_math::quantize_rgb_to_256;
pub use components::scrollbar::ScrollbarMode;
pub use diff::{SplitDiffOptions, SplitDiffRenderer, trim_diff_context};
pub use diff_context::PI_DIFF_CONTEXT;
pub use format::{format_compact_duration, format_compact_tokens, format_elapsed_secs};
pub use git::detect_git_branch;
pub use system_theme::{
    SystemTheme, SystemThemeInput, TerminalColors, generate_system_theme, relative_luminance,
    wcag_contrast,
};
pub use text_selection::{ScreenSelection, ScreenTextSurface, SelectionGranularity};
pub use theme::{
    BgToken, DiscoveredTheme, ExportColors, FgToken, SYSTEM_THEME_NAME, SurfaceColors, Theme,
    ThemeFileStamp, available_theme_names, builtin_theme_appearance, builtin_theme_description,
    builtin_theme_names, color_to_rgb, discover_theme_files, parse_auto_theme_setting,
    supports_truecolor,
};
