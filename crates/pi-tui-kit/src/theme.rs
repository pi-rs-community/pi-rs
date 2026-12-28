//! Pi-compatible semantic theme engine (`ThemeTokens`, `dark`/`light`/`system`, and custom JSON themes).
//!
//! Mirrors `legacy/pi/packages/coding-agent/src/modes/interactive/theme/{theme-tokens,theme,dark.json,light.json}`
//! and `legacy/pi/packages/tui/src/{oklab,colors}.ts`.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use ratatui_core::style::{Color, Modifier, Style};
use serde_json::Value;

use crate::color::TerminalAppearance;
pub use crate::color_math::quantize_rgb_to_256;
use crate::color_math::{indexed_to_rgb, parse_theme_color, resolve_var_ref};
pub use crate::color_math::{
    okhsl_to_rgb, oklab_to_okhsl_lightness, oklch_to_rgb, parse_color_str, rgb_to_okhsl,
    rgb_to_oklab, rgb_to_oklch,
};

pub const SYSTEM_THEME_NAME: &str = "system";

include!(concat!(env!("OUT_DIR"), "/builtin_themes.rs"));

impl CompiledBuiltinTheme {
    pub fn to_theme(self) -> Theme {
        let mut slots = BTreeMap::new();
        for &(k, v) in self.slots {
            slots.insert(k.to_string(), v);
        }
        Theme {
            name: self.name.to_string(),
            appearance: self.appearance,
            fg_colors: self.fg_colors,
            bg_colors: self.bg_colors,
            dim_tokens: [false; FgToken::ALL.len()],
            slots,
            quantized: false,
            export: ExportColors {
                page_bg: self.export_page_bg,
                card_bg: self.export_card_bg,
                info_bg: self.export_info_bg,
            },
            surfaces: SurfaceColors {
                canvas_bg: self.surface_canvas_bg,
                code_block_bg: self.surface_code_block_bg,
                inline_code_bg: self.surface_inline_code_bg,
            },
            source_path: None,
        }
    }
}

pub type FgToken = pi_tui_sdk::ThemeToken;
pub type BgToken = pi_tui_sdk::ThemeBgToken;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExportColors {
    pub page_bg: Option<Color>,
    pub card_bg: Option<Color>,
    pub info_bg: Option<Color>,
}

/// Optional TUI surface colors derived from `colors.{canvasBg,mdCodeBlockBg,mdCodeBg}`
/// (falling back to `export.{pageBg,cardBg}`) for named themes. Cleared for `system`
/// and when `themeBackground` is disabled so transparent terminals stay untouched.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SurfaceColors {
    pub canvas_bg: Option<Color>,
    pub code_block_bg: Option<Color>,
    pub inline_code_bg: Option<Color>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Theme {
    pub name: String,
    pub appearance: TerminalAppearance,
    fg_colors: [Option<Color>; FgToken::ALL.len()],
    bg_colors: [Option<Color>; BgToken::ALL.len()],
    dim_tokens: [bool; FgToken::ALL.len()],
    slots: BTreeMap<String, Color>,
    quantized: bool,
    pub export: ExportColors,
    surfaces: SurfaceColors,
    pub source_path: Option<PathBuf>,
}

impl Theme {
    pub fn from_raw_tokens(
        name: String,
        appearance: TerminalAppearance,
        fg_colors: [Option<Color>; FgToken::ALL.len()],
        bg_colors: [Option<Color>; BgToken::ALL.len()],
        dim_tokens: [bool; FgToken::ALL.len()],
    ) -> Self {
        Self {
            name,
            appearance,
            fg_colors,
            bg_colors,
            dim_tokens,
            slots: BTreeMap::new(),
            quantized: false,
            export: ExportColors::default(),
            surfaces: SurfaceColors::default(),
            source_path: None,
        }
    }

    pub fn clear_ansi_hues_for_pending(&mut self) {
        self.fg_colors.fill(None);
    }

    pub fn clear_surface_backgrounds(&mut self) {
        self.surfaces = SurfaceColors::default();
    }

    pub fn canvas_bg(&self) -> Option<Color> {
        self.surfaces.canvas_bg
    }

    /// Preferred hardware cursor RGB color (for OSC 12) when this theme paints an opaque canvas
    /// background, or `None` for transparent/`system` themes that inherit the terminal's own
    /// background and cursor color.
    pub fn hardware_cursor_rgb(&self) -> Option<(u8, u8, u8)> {
        let canvas_bg = self.canvas_bg()?;
        if let Some(rgb) = self.fg_color(FgToken::Text).and_then(color_to_rgb) {
            return Some(rgb);
        }
        let bg_rgb = color_to_rgb(canvas_bg)?;
        let luma = crate::system_theme::relative_luminance(crate::color::RgbColor {
            red: bg_rgb.0,
            green: bg_rgb.1,
            blue: bg_rgb.2,
        });
        Some(if luma >= 0.25 {
            (0x28, 0x2c, 0x34)
        } else {
            (0xe4, 0xe4, 0xe7)
        })
    }

    pub fn code_block_bg(&self) -> Option<Color> {
        self.surfaces.code_block_bg
    }

    pub fn inline_code_bg(&self) -> Option<Color> {
        self.surfaces.inline_code_bg
    }

    pub fn quantized_256(&self) -> Self {
        let mut copy = self.clone();
        copy.quantized = true;
        let quantize_opt = |slot: &mut Option<Color>| {
            if let Some(Color::Rgb(r, g, b)) = *slot {
                *slot = Some(Color::Indexed(quantize_rgb_to_256(r, g, b)));
            }
        };
        for slot in &mut copy.fg_colors {
            quantize_opt(slot);
        }
        for slot in &mut copy.bg_colors {
            quantize_opt(slot);
        }
        for color in copy.slots.values_mut() {
            if let Color::Rgb(r, g, b) = *color {
                *color = Color::Indexed(quantize_rgb_to_256(r, g, b));
            }
        }
        quantize_opt(&mut copy.export.page_bg);
        quantize_opt(&mut copy.export.card_bg);
        quantize_opt(&mut copy.export.info_bg);
        quantize_opt(&mut copy.surfaces.canvas_bg);
        quantize_opt(&mut copy.surfaces.code_block_bg);
        quantize_opt(&mut copy.surfaces.inline_code_bg);
        copy
    }
    pub fn builtin_dark() -> Self {
        find_builtin_theme("dark")
            .expect("compiled dark theme is present")
            .to_theme()
    }

    pub fn builtin_light() -> Self {
        find_builtin_theme("light")
            .expect("compiled light theme is present")
            .to_theme()
    }

    pub fn markdown_theme(&self) -> pi_markdown::MarkdownTheme {
        pi_markdown::MarkdownTheme::from_tui_theme(
            self,
            self.inline_code_bg(),
            self.code_block_bg(),
        )
    }

    pub fn system(appearance: TerminalAppearance) -> Self {
        let mut base = match appearance {
            TerminalAppearance::Dark => Self::builtin_dark(),
            TerminalAppearance::Light => Self::builtin_light(),
        };
        base.name = SYSTEM_THEME_NAME.to_string();
        base.clear_surface_backgrounds();
        base
    }

    /// Pi `indexedColors` tier (`legacy/pi/.../system-theme.ts`) for terminals that
    /// report neither an OSC 11 background nor `COLORFGBG`.
    ///
    /// Body tokens stay `None` (`Color::Reset`), secondary neutral tokens use SGR 2
    /// (`Modifier::DIM`), colored tokens use ANSI slots 1-13, and panel backgrounds
    /// stay `None` so output remains readable on both light and dark profiles.
    pub fn system_ansi(appearance: TerminalAppearance) -> Self {
        let mut fg_colors = [None; FgToken::ALL.len()];
        let mut dim_tokens = [false; FgToken::ALL.len()];
        for &token in FgToken::ALL {
            match token {
                FgToken::Text | FgToken::UserMessageText | FgToken::ToolTitle => {}
                FgToken::Muted
                | FgToken::Dim
                | FgToken::ThinkingText
                | FgToken::ToolOutput
                | FgToken::MdLinkUrl
                | FgToken::MdQuote
                | FgToken::MdQuoteBorder
                | FgToken::MdHr
                | FgToken::MdCodeBlockBorder
                | FgToken::ToolDiffContext
                | FgToken::SyntaxComment
                | FgToken::SyntaxOperator
                | FgToken::SyntaxPunctuation
                | FgToken::ScrollbarTrack
                | FgToken::ScrollbarThumb
                | FgToken::SearchMatchText
                | FgToken::BorderMuted
                | FgToken::CustomMessageText
                | FgToken::ThinkingOff => {
                    dim_tokens[token.index()] = true;
                }
                FgToken::Accent
                | FgToken::BorderAccent
                | FgToken::CustomMessageLabel
                | FgToken::MdCode
                | FgToken::MdListBullet
                | FgToken::SyntaxType
                | FgToken::SyntaxNumber
                | FgToken::ThinkingHigh => {
                    fg_colors[token.index()] = Some(Color::Indexed(5));
                }
                FgToken::Border
                | FgToken::MdLink
                | FgToken::SyntaxKeyword
                | FgToken::ThinkingMinimal
                | FgToken::ThinkingLow => {
                    fg_colors[token.index()] = Some(Color::Indexed(4));
                }
                FgToken::SyntaxVariable | FgToken::ThinkingMedium => {
                    fg_colors[token.index()] = Some(Color::Indexed(6));
                }
                FgToken::Success
                | FgToken::MdCodeBlock
                | FgToken::ToolDiffAdded
                | FgToken::BashMode
                | FgToken::SyntaxString => {
                    fg_colors[token.index()] = Some(Color::Indexed(2));
                }
                FgToken::Error | FgToken::ToolDiffRemoved | FgToken::ThinkingMax => {
                    fg_colors[token.index()] = Some(Color::Indexed(1));
                }
                FgToken::Warning | FgToken::MdHeading | FgToken::SyntaxFunction => {
                    fg_colors[token.index()] = Some(Color::Indexed(3));
                }
                FgToken::ThinkingXhigh => {
                    fg_colors[token.index()] = Some(Color::Indexed(13));
                }
            }
        }
        Self {
            name: SYSTEM_THEME_NAME.to_string(),
            appearance,
            fg_colors,
            bg_colors: [None; BgToken::ALL.len()],
            dim_tokens,
            slots: BTreeMap::new(),
            quantized: false,
            export: ExportColors::default(),
            surfaces: SurfaceColors::default(),
            source_path: None,
        }
    }

    pub fn resolve(
        requested: Option<&str>,
        appearance: TerminalAppearance,
        agent_dir: Option<&Path>,
        cwd: Option<&Path>,
        project_trusted: bool,
        extra_themes: &[String],
    ) -> Self {
        let raw = requested
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(SYSTEM_THEME_NAME);
        let name = if let Some((light_name, dark_name)) = parse_auto_theme_setting(raw) {
            match appearance {
                TerminalAppearance::Light => light_name,
                TerminalAppearance::Dark => dark_name,
            }
        } else {
            raw
        };
        if name.eq_ignore_ascii_case(SYSTEM_THEME_NAME) {
            return Self::system(appearance);
        }

        for candidate in discover_theme_files(agent_dir, cwd, project_trusted, extra_themes) {
            if candidate.name.eq_ignore_ascii_case(name)
                && let Ok(content) = std::fs::read_to_string(&candidate.path)
                && let Ok(mut theme) = Self::from_json_str(&candidate.name, &content, appearance)
            {
                theme.source_path = Some(candidate.path);
                return theme;
            }
        }

        if let Some(spec) = find_builtin_theme(name) {
            return spec.to_theme();
        }

        Self::system(appearance)
    }

    pub fn from_json_str(
        fallback_name: &str,
        raw_json: &str,
        fallback_appearance: TerminalAppearance,
    ) -> Result<Self, String> {
        let content = raw_json.strip_prefix('\u{feff}').unwrap_or(raw_json);
        let document: Value = serde_json::from_str(content)
            .map_err(|error| format!("invalid theme JSON: {error}"))?;
        let object = document
            .as_object()
            .ok_or_else(|| "theme top-level value must be an object".to_string())?;
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .unwrap_or(fallback_name)
            .to_string();
        let declared_appearance = match object.get("appearance").and_then(Value::as_str) {
            Some("dark") => Some(TerminalAppearance::Dark),
            Some("light") => Some(TerminalAppearance::Light),
            Some(other) => return Err(format!("unsupported theme appearance: {other}")),
            None => None,
        };
        let empty_vars = serde_json::Map::new();
        let vars = object
            .get("vars")
            .and_then(Value::as_object)
            .unwrap_or(&empty_vars);
        let colors = object
            .get("colors")
            .and_then(Value::as_object)
            .ok_or_else(|| "theme document missing 'colors' object".to_string())?;

        let mut fg_colors = [None; FgToken::ALL.len()];
        let mut fg_present = [false; FgToken::ALL.len()];
        let mut fg_samples = Vec::new();
        for &token in FgToken::ALL {
            if let Some(raw_value) = colors.get(token.key()) {
                let resolved = resolve_var_ref(raw_value, vars, &mut BTreeSet::new())?;
                let color = parse_theme_color(&resolved)?;
                if let Some(color) = color {
                    fg_samples.push(color);
                }
                fg_colors[token.index()] = color;
                fg_present[token.index()] = true;
            } else if token.fallback().is_none() {
                return Err(format!(
                    "missing required foreground theme token '{}'",
                    token.key()
                ));
            }
        }
        for &token in FgToken::ALL {
            if !fg_present[token.index()]
                && let Some(fallback) = token.fallback()
            {
                fg_colors[token.index()] = fg_colors[fallback.index()];
            }
        }

        let mut bg_colors = [None; BgToken::ALL.len()];
        let mut bg_present = [false; BgToken::ALL.len()];
        let mut bg_samples = Vec::new();
        for &token in BgToken::ALL {
            if let Some(raw_value) = colors.get(token.key()) {
                let resolved = resolve_var_ref(raw_value, vars, &mut BTreeSet::new())?;
                let color = parse_theme_color(&resolved)?;
                if let Some(color) = color {
                    bg_samples.push(color);
                }
                bg_colors[token.index()] = color;
                bg_present[token.index()] = true;
            } else if token.fallback().is_none() {
                return Err(format!(
                    "missing required background theme token '{}'",
                    token.key()
                ));
            }
        }
        for &token in BgToken::ALL {
            if !bg_present[token.index()]
                && let Some(fallback) = token.fallback()
            {
                bg_colors[token.index()] = bg_colors[fallback.index()];
            }
        }

        let appearance = declared_appearance
            .or_else(|| infer_appearance(&fg_samples, &bg_samples))
            .unwrap_or(fallback_appearance);

        let export = if let Some(export_obj) = object.get("export").and_then(Value::as_object) {
            let parse_export = |key: &str| -> Result<Option<Color>, String> {
                let Some(raw) = export_obj.get(key) else {
                    return Ok(None);
                };
                let resolved = resolve_var_ref(raw, vars, &mut BTreeSet::new())?;
                parse_theme_color(&resolved)
            };
            ExportColors {
                page_bg: parse_export("pageBg")?,
                card_bg: parse_export("cardBg")?,
                info_bg: parse_export("infoBg")?,
            }
        } else {
            ExportColors::default()
        };

        let parse_optional_color = |key: &str| -> Result<Option<Color>, String> {
            let Some(raw) = colors.get(key) else {
                return Ok(None);
            };
            let resolved = resolve_var_ref(raw, vars, &mut BTreeSet::new())?;
            parse_theme_color(&resolved)
        };
        let canvas_bg = parse_optional_color("canvasBg")?.or(export.page_bg);
        let code_block_bg = parse_optional_color("mdCodeBlockBg")?.or(export.card_bg);
        let inline_code_bg = parse_optional_color("mdCodeBg")?.or(export.card_bg);
        let surfaces = SurfaceColors {
            canvas_bg,
            code_block_bg,
            inline_code_bg,
        };

        let mut slots = BTreeMap::new();
        if let Some(slots_obj) = object.get("slots").and_then(Value::as_object) {
            for (slot_key, raw_value) in slots_obj {
                let resolved = resolve_var_ref(raw_value, vars, &mut BTreeSet::new())?;
                if let Some(color) = parse_theme_color(&resolved)? {
                    slots.insert(slot_key.clone(), color);
                }
            }
        }

        Ok(Self {
            name,
            appearance,
            fg_colors,
            bg_colors,
            dim_tokens: [false; FgToken::ALL.len()],
            slots,
            quantized: false,
            export,
            surfaces,
            source_path: None,
        })
    }

    pub fn fg_color(&self, token: FgToken) -> Option<Color> {
        self.fg_colors[token.index()]
    }

    pub fn bg_color(&self, token: BgToken) -> Option<Color> {
        self.bg_colors[token.index()]
    }

    pub fn fg(&self, token: FgToken) -> Style {
        let mut style = Style::default();
        if let Some(color) = self.fg_color(token) {
            style = style.fg(color);
        }
        if self.dim_tokens[token.index()]
            || (matches!(token, FgToken::Dim) && self.fg_color(token).is_none())
        {
            style = style.add_modifier(Modifier::DIM);
        }
        style
    }

    pub fn bg(&self, token: BgToken) -> Style {
        let mut style = Style::default();
        if let Some(color) = self.bg_color(token) {
            style = style.bg(color);
        }
        style
    }

    pub fn thinking_border(&self, level: &str) -> Style {
        let token = match level.trim().to_ascii_lowercase().as_str() {
            "off" | "" => FgToken::ThinkingOff,
            "minimal" => FgToken::ThinkingMinimal,
            "low" => FgToken::ThinkingLow,
            "medium" => FgToken::ThinkingMedium,
            "high" => FgToken::ThinkingHigh,
            "xhigh" => FgToken::ThinkingXhigh,
            "max" => FgToken::ThinkingMax,
            _ => FgToken::Border,
        };
        self.fg(token)
    }

    pub fn slot_color(&self, key: &str) -> Option<Color> {
        self.slots.get(key).copied()
    }

    /// Resolves a configured color string (`#rgb`, `#rrggbb`, any theme token name, or theme slot)
    /// into a Ratatui foreground [`Style`], quantizing to 256 colors when needed.
    pub fn resolve_color_name(&self, name: &str, fallback: FgToken) -> Style {
        let trimmed = name.trim();
        if let Some((r, g, b)) = pi_tui_sdk::parse_hex_rgb(trimmed) {
            return Style::default().fg(self.rgb_color(r, g, b));
        }
        if let Some(&slot_color) = self.slots.get(trimmed) {
            return Style::default().fg(slot_color);
        }
        if let Some(token) = FgToken::from_key(trimmed) {
            return self.fg(token);
        }
        self.fg(fallback)
    }

    /// Returns a Ratatui [`Color`] from an `(r, g, b)` triple, honoring 256-color quantization.
    pub fn rgb_color(&self, r: u8, g: u8, b: u8) -> Color {
        if self.quantized {
            Color::Indexed(quantize_rgb_to_256(r, g, b))
        } else {
            Color::Rgb(r, g, b)
        }
    }

    /// Extracts an approximate `(r, g, b)` triple for a resolved foreground token (for diff tint blending).
    pub fn fg_token_rgb(&self, token: FgToken) -> Option<(u8, u8, u8)> {
        self.fg_color(token).and_then(color_to_rgb)
    }

    pub fn resolve_style_color(
        &self,
        color: &pi_contract::StyleColor,
        is_bg: bool,
    ) -> Option<Color> {
        match color {
            pi_contract::StyleColor::Semantic { color: sem } => {
                if is_bg {
                    self.resolve_semantic_bg(*sem)
                } else {
                    self.fg_color(semantic_to_fg_token(*sem))
                }
            }
            pi_contract::StyleColor::Slot { key, fallback } => {
                let raw = key.as_ref().trim();
                if let Some((r, g, b)) = pi_tui_sdk::parse_hex_rgb(raw) {
                    return Some(self.rgb_color(r, g, b));
                }
                if let Some(&slot_color) = self.slots.get(raw) {
                    return Some(slot_color);
                }
                if is_bg {
                    if let Some(bg_tok) = BgToken::ALL.iter().copied().find(|t| t.key() == raw) {
                        return self.bg_color(bg_tok);
                    }
                    if let Some(fg_tok) = FgToken::from_key(raw) {
                        return self.fg_color(fg_tok);
                    }
                    self.resolve_semantic_bg(*fallback)
                } else {
                    if let Some(fg_tok) = FgToken::from_key(raw) {
                        return self.fg_color(fg_tok);
                    }
                    self.fg_color(semantic_to_fg_token(*fallback))
                }
            }
            pi_contract::StyleColor::Rgb { r, g, b } => Some(self.rgb_color(*r, *g, *b)),
        }
    }

    pub fn resolve_fg_style(&self, color: &pi_contract::StyleColor) -> Style {
        match color {
            pi_contract::StyleColor::Semantic { color: sem } => self.fg(semantic_to_fg_token(*sem)),
            pi_contract::StyleColor::Slot { key, fallback } => {
                let raw = key.as_ref().trim();
                if let Some((r, g, b)) = pi_tui_sdk::parse_hex_rgb(raw) {
                    Style::default().fg(self.rgb_color(r, g, b))
                } else if let Some(&slot_color) = self.slots.get(raw) {
                    Style::default().fg(slot_color)
                } else if let Some(fg_tok) = FgToken::from_key(raw) {
                    self.fg(fg_tok)
                } else {
                    self.fg(semantic_to_fg_token(*fallback))
                }
            }
            pi_contract::StyleColor::Rgb { r, g, b } => {
                Style::default().fg(self.rgb_color(*r, *g, *b))
            }
        }
    }

    pub fn resolve_view_style(&self, view_style: &pi_contract::ViewStyle) -> Style {
        let mut style = match &view_style.fg {
            Some(fg) => self.resolve_fg_style(fg),
            None => Style::default(),
        };
        if let Some(bg) = &view_style.bg
            && let Some(color) = self.resolve_style_color(bg, true)
        {
            style = style.bg(color);
        }
        let m = view_style.modifiers;
        if m.bold {
            style = style.add_modifier(Modifier::BOLD);
        }
        if m.italic {
            style = style.add_modifier(Modifier::ITALIC);
        }
        if m.dim {
            style = style.add_modifier(Modifier::DIM);
        }
        if m.underline {
            style = style.add_modifier(Modifier::UNDERLINED);
        }
        if m.strikethrough {
            style = style.add_modifier(Modifier::CROSSED_OUT);
        }
        style
    }

    fn resolve_semantic_bg(&self, color: pi_contract::SemanticColor) -> Option<Color> {
        match color {
            pi_contract::SemanticColor::SelectedBg => self.bg_color(BgToken::SelectedBg),
            pi_contract::SemanticColor::ToolPendingBg => self.bg_color(BgToken::ToolPendingBg),
            pi_contract::SemanticColor::ToolSuccessBg => self.bg_color(BgToken::ToolSuccessBg),
            pi_contract::SemanticColor::ToolErrorBg => self.bg_color(BgToken::ToolErrorBg),
            pi_contract::SemanticColor::CustomMessageBg => self.bg_color(BgToken::CustomMessageBg),
            other => self.fg_color(semantic_to_fg_token(other)),
        }
    }
}

pub fn color_to_rgb(color: Color) -> Option<(u8, u8, u8)> {
    match color {
        Color::Rgb(r, g, b) => Some((r, g, b)),
        Color::Indexed(idx) => Some(xterm256_to_rgb(idx)),
        _ => None,
    }
}

fn xterm256_to_rgb(idx: u8) -> (u8, u8, u8) {
    const ANSI16: [(u8, u8, u8); 16] = [
        (0, 0, 0),
        (128, 0, 0),
        (0, 128, 0),
        (128, 128, 0),
        (0, 0, 128),
        (128, 0, 128),
        (0, 128, 128),
        (192, 192, 192),
        (128, 128, 128),
        (255, 0, 0),
        (0, 255, 0),
        (255, 255, 0),
        (0, 0, 255),
        (255, 0, 255),
        (0, 255, 255),
        (255, 255, 255),
    ];
    const CUBE: [u8; 6] = [0, 95, 135, 175, 215, 255];
    if idx < 16 {
        ANSI16[usize::from(idx)]
    } else if idx < 232 {
        let n = idx - 16;
        let r = n / 36;
        let g = (n % 36) / 6;
        let b = n % 6;
        (
            CUBE[usize::from(r)],
            CUBE[usize::from(g)],
            CUBE[usize::from(b)],
        )
    } else {
        let level = 8 + (idx - 232) * 10;
        (level, level, level)
    }
}

fn semantic_to_fg_token(color: pi_contract::SemanticColor) -> FgToken {
    match color {
        pi_contract::SemanticColor::Text
        | pi_contract::SemanticColor::SelectedBg
        | pi_contract::SemanticColor::ToolPendingBg
        | pi_contract::SemanticColor::ToolSuccessBg
        | pi_contract::SemanticColor::ToolErrorBg
        | pi_contract::SemanticColor::CustomMessageBg => FgToken::Text,
        pi_contract::SemanticColor::Muted => FgToken::Muted,
        pi_contract::SemanticColor::Dim => FgToken::Dim,
        pi_contract::SemanticColor::Accent => FgToken::Accent,
        pi_contract::SemanticColor::Info => FgToken::MdLink,
        pi_contract::SemanticColor::Success => FgToken::Success,
        pi_contract::SemanticColor::Warning => FgToken::Warning,
        pi_contract::SemanticColor::Error => FgToken::Error,
        pi_contract::SemanticColor::Border => FgToken::Border,
        pi_contract::SemanticColor::BorderAccent => FgToken::BorderAccent,
        pi_contract::SemanticColor::BorderMuted => FgToken::BorderMuted,
        pi_contract::SemanticColor::ThinkingText => FgToken::ThinkingText,
        pi_contract::SemanticColor::ToolTitle => FgToken::ToolTitle,
        pi_contract::SemanticColor::ToolOutput => FgToken::ToolOutput,
        pi_contract::SemanticColor::CustomMessageLabel => FgToken::CustomMessageLabel,
        pi_contract::SemanticColor::CustomMessageText => FgToken::CustomMessageText,
        pi_contract::SemanticColor::BashMode => FgToken::BashMode,
        pi_contract::SemanticColor::MdHeading => FgToken::MdHeading,
        pi_contract::SemanticColor::MdLink => FgToken::MdLink,
        pi_contract::SemanticColor::MdLinkUrl => FgToken::MdLinkUrl,
        pi_contract::SemanticColor::MdCode => FgToken::MdCode,
        pi_contract::SemanticColor::MdCodeBlock => FgToken::MdCodeBlock,
        pi_contract::SemanticColor::MdQuote => FgToken::MdQuote,
        pi_contract::SemanticColor::MdListBullet => FgToken::MdListBullet,
        pi_contract::SemanticColor::ToolDiffAdded => FgToken::ToolDiffAdded,
        pi_contract::SemanticColor::ToolDiffRemoved => FgToken::ToolDiffRemoved,
        pi_contract::SemanticColor::ToolDiffContext => FgToken::ToolDiffContext,
        pi_contract::SemanticColor::SyntaxComment => FgToken::SyntaxComment,
        pi_contract::SemanticColor::SyntaxKeyword => FgToken::SyntaxKeyword,
        pi_contract::SemanticColor::SyntaxFunction => FgToken::SyntaxFunction,
        pi_contract::SemanticColor::SyntaxVariable => FgToken::SyntaxVariable,
        pi_contract::SemanticColor::SyntaxString => FgToken::SyntaxString,
        pi_contract::SemanticColor::SyntaxNumber => FgToken::SyntaxNumber,
        pi_contract::SemanticColor::SyntaxType => FgToken::SyntaxType,
        pi_contract::SemanticColor::SyntaxOperator => FgToken::SyntaxOperator,
        pi_contract::SemanticColor::SyntaxPunctuation => FgToken::SyntaxPunctuation,
    }
}

/// Parse Pi's `"lightTheme/darkTheme"` automatic appearance-pair setting.
pub fn parse_auto_theme_setting(value: &str) -> Option<(&str, &str)> {
    let trimmed = value.trim();
    let (light, dark) = trimmed.split_once('/')?;
    if dark.contains('/') {
        return None;
    }
    let light = light.trim();
    let dark = dark.trim();
    if light.is_empty() || dark.is_empty() {
        return None;
    }
    Some((light, dark))
}

/// Detect whether the terminal advertises 24-bit truecolor support.
pub fn supports_truecolor() -> bool {
    if let Ok(colorterm) = std::env::var("COLORTERM") {
        let lower = colorterm.to_ascii_lowercase();
        if lower.contains("truecolor") || lower.contains("24bit") {
            return true;
        }
    }
    if let Ok(term) = std::env::var("TERM") {
        let lower = term.to_ascii_lowercase();
        if lower.contains("direct") || lower.contains("truecolor") {
            return true;
        }
    }
    matches!(
        std::env::var("TERM_PROGRAM").as_deref(),
        Ok("iTerm.app" | "WezTerm" | "ghostty" | "kitty" | "vscode" | "WarpTerminal")
    ) || std::env::var("WT_SESSION").is_ok()
}

/// Lightweight custom-theme file stamp for hot-reloading edited theme JSON files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThemeFileStamp {
    pub path: PathBuf,
    pub modified: Option<std::time::SystemTime>,
    pub len: u64,
}

impl ThemeFileStamp {
    pub fn capture(path: &Path) -> Option<Self> {
        let metadata = std::fs::metadata(path).ok()?;
        Some(Self {
            path: path.to_path_buf(),
            modified: metadata.modified().ok(),
            len: metadata.len(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredTheme {
    pub name: String,
    pub path: PathBuf,
}

fn find_builtin_theme(name: &str) -> Option<&'static CompiledBuiltinTheme> {
    COMPILED_BUILTIN_THEMES
        .iter()
        .find(|spec| spec.name.eq_ignore_ascii_case(name))
}

pub fn builtin_theme_description(name: &str) -> Option<&'static str> {
    if name.eq_ignore_ascii_case(SYSTEM_THEME_NAME) {
        return Some("Follow terminal appearance");
    }
    find_builtin_theme(name).map(|spec| spec.description)
}

pub fn builtin_theme_appearance(name: &str) -> Option<TerminalAppearance> {
    find_builtin_theme(name).map(|spec| spec.appearance)
}

pub fn builtin_theme_names() -> Vec<String> {
    let mut names = Vec::with_capacity(COMPILED_BUILTIN_THEMES.len() + 1);
    names.push(SYSTEM_THEME_NAME.to_string());
    names.extend(
        COMPILED_BUILTIN_THEMES
            .iter()
            .map(|spec| spec.name.to_string()),
    );
    names
}

pub fn available_theme_names(
    agent_dir: Option<&Path>,
    cwd: Option<&Path>,
    project_trusted: bool,
    extra_themes: &[String],
) -> Vec<String> {
    let mut names = builtin_theme_names();
    let mut seen: BTreeSet<String> = names.iter().map(|n| n.to_ascii_lowercase()).collect();
    for discovered in discover_theme_files(agent_dir, cwd, project_trusted, extra_themes) {
        let key = discovered.name.to_ascii_lowercase();
        if seen.insert(key) {
            names.push(discovered.name);
        }
    }
    names
}

pub fn discover_theme_files(
    agent_dir: Option<&Path>,
    cwd: Option<&Path>,
    project_trusted: bool,
    extra_themes: &[String],
) -> Vec<DiscoveredTheme> {
    let mut by_name = BTreeMap::<String, DiscoveredTheme>::new();
    let mut dirs = Vec::new();
    if let Some(agent_dir) = agent_dir {
        dirs.push(agent_dir.join("themes"));
    }
    if project_trusted && let Some(cwd) = cwd {
        dirs.push(cwd.join(".pi").join("themes"));
    }
    for dir in dirs {
        collect_theme_dir(&dir, &mut by_name);
    }
    for configured in extra_themes {
        let candidate = PathBuf::from(configured);
        let resolved = if candidate.is_absolute() {
            candidate
        } else if let Some(cwd) = cwd {
            cwd.join(candidate)
        } else {
            candidate
        };
        if resolved.is_dir() {
            collect_theme_dir(&resolved, &mut by_name);
        } else if resolved.extension().is_some_and(|ext| ext == "json")
            && let Some(stem) = resolved.file_stem().and_then(|stem| stem.to_str())
        {
            by_name.insert(
                stem.to_ascii_lowercase(),
                DiscoveredTheme {
                    name: stem.to_string(),
                    path: resolved,
                },
            );
        }
    }
    by_name.into_values().collect()
}

fn collect_theme_dir(dir: &Path, out: &mut BTreeMap<String, DiscoveredTheme>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_file() && path.extension().is_some_and(|ext| ext == "json"))
        .collect::<Vec<_>>();
    paths.sort();
    for path in paths {
        if let Some(stem) = path.file_stem().and_then(|stem| stem.to_str())
            && !stem.is_empty()
        {
            out.insert(
                stem.to_ascii_lowercase(),
                DiscoveredTheme {
                    name: stem.to_string(),
                    path,
                },
            );
        }
    }
}

impl pi_tui_sdk::TuiTheme for Theme {
    fn appearance(&self) -> pi_tui_sdk::TuiAppearance {
        if self.fg_color(FgToken::Text).is_none() && self.fg_color(FgToken::Muted).is_none() {
            pi_tui_sdk::TuiAppearance::Ansi
        } else {
            match self.appearance {
                TerminalAppearance::Dark => pi_tui_sdk::TuiAppearance::Dark,
                TerminalAppearance::Light => pi_tui_sdk::TuiAppearance::Light,
            }
        }
    }

    fn fg(&self, token: FgToken) -> Style {
        Theme::fg(self, token)
    }

    fn fg_color(&self, token: FgToken) -> Option<Color> {
        Theme::fg_color(self, token)
    }

    fn bg(&self, token: BgToken) -> Option<Color> {
        Theme::bg_color(self, token)
    }

    fn resolve_color(&self, spec: &str) -> Option<Color> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some((r, g, b)) = pi_tui_sdk::parse_hex_rgb(trimmed) {
            return Some(self.rgb_color(r, g, b));
        }
        if let Some(color) = self.slot_color(trimmed) {
            return Some(color);
        }
        if let Some(token) = FgToken::from_key(trimmed) {
            return self.fg_color(token);
        }
        if let Some(bg) = BgToken::from_key(trimmed) {
            return self.bg_color(bg);
        }
        parse_color_str(trimmed).ok().map(|c| match c {
            Color::Rgb(r, g, b) if self.quantized => Color::Indexed(quantize_rgb_to_256(r, g, b)),
            other => other,
        })
    }

    fn rgb(&self, r: u8, g: u8, b: u8) -> Color {
        self.rgb_color(r, g, b)
    }

    fn quantize_256(&self) -> bool {
        self.quantized
    }

    fn ascii_only(&self) -> bool {
        false
    }
}

fn infer_appearance(fg_colors: &[Color], bg_colors: &[Color]) -> Option<TerminalAppearance> {
    let avg = |samples: &[Color]| -> Option<f64> {
        let mut sum = 0.0;
        let mut count = 0usize;
        for sample in samples {
            let (r, g, b) = match *sample {
                Color::Rgb(r, g, b) => (r, g, b),
                Color::Indexed(idx) if idx >= 16 => indexed_to_rgb(idx),
                _ => continue,
            };
            let [l, _, _] = rgb_to_oklab(r, g, b);
            sum += l;
            count += 1;
        }
        (count > 0).then(|| sum / (count as f64))
    };
    let fg = avg(fg_colors);
    let bg = avg(bg_colors);
    match (fg, bg) {
        (Some(fg), Some(bg)) => Some(if bg < fg {
            TerminalAppearance::Dark
        } else {
            TerminalAppearance::Light
        }),
        (None, Some(bg)) => Some(if bg < 0.5 {
            TerminalAppearance::Dark
        } else {
            TerminalAppearance::Light
        }),
        (Some(fg), None) => Some(if fg > 0.5 {
            TerminalAppearance::Dark
        } else {
            TerminalAppearance::Light
        }),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BUILTIN_DARK_JSON: &str = include_str!("../themes/dark.json");
    const BUILTIN_LIGHT_JSON: &str = include_str!("../themes/light.json");

    #[test]
    fn compiled_builtin_themes_match_runtime_json_parser_bit_for_bit() {
        let compiled_dark = Theme::builtin_dark();
        let parsed_dark =
            Theme::from_json_str("dark", BUILTIN_DARK_JSON, TerminalAppearance::Dark).unwrap();
        assert_eq!(compiled_dark, parsed_dark);

        let compiled_light = Theme::builtin_light();
        let parsed_light =
            Theme::from_json_str("light", BUILTIN_LIGHT_JSON, TerminalAppearance::Light).unwrap();
        assert_eq!(compiled_light, parsed_light);
    }

    #[test]
    fn okhsl_matches_legacy_pi_reference_vectors() {
        // Matches legacy/pi/packages/tui/test/colors.test.ts: okhsl(29.23 100% 56.8%) == rgb(255, 0, 0)
        assert_eq!(
            parse_color_str("okhsl(29.23 100% 56.8%)").unwrap(),
            Color::Rgb(255, 0, 0)
        );
        assert_eq!(
            parse_color_str("OKHSL(250deg 60% 55%)").unwrap(),
            parse_color_str("okhsl(250 0.6 0.55)").unwrap()
        );
        assert!(parse_color_str("okhsl(250 160% 55%)").is_err());
    }

    #[test]
    fn builtin_dark_and_light_themes_load_with_all_tokens() {
        let dark = Theme::builtin_dark();
        let light = Theme::builtin_light();
        assert_eq!(dark.appearance, TerminalAppearance::Dark);
        assert_eq!(light.appearance, TerminalAppearance::Light);
        assert!(dark.bg_color(BgToken::ToolPendingBg).is_some());
        assert!(dark.bg_color(BgToken::ToolSuccessBg).is_some());
        assert!(dark.bg_color(BgToken::ToolErrorBg).is_some());
        assert!(dark.fg_color(FgToken::ToolDiffAdded).is_some());
        assert!(dark.fg_color(FgToken::ToolDiffRemoved).is_some());
        assert!(dark.fg_color(FgToken::ThinkingMax).is_some());
    }

    #[test]
    fn custom_theme_resolves_vars_fallbacks_and_detects_cycles() {
        let mut base: Value = serde_json::from_str(BUILTIN_DARK_JSON).unwrap();
        {
            let obj = base.as_object_mut().unwrap();
            obj.insert("name".into(), Value::String("custom-test".into()));
            let colors = obj.get_mut("colors").unwrap().as_object_mut().unwrap();
            colors.remove("thinkingMax");
            colors.remove("searchMatchBg");
        }
        let parsed =
            Theme::from_json_str("custom-test", &base.to_string(), TerminalAppearance::Dark)
                .expect("optional tokens fall back cleanly");
        assert_eq!(
            parsed.fg_color(FgToken::ThinkingMax),
            parsed.fg_color(FgToken::ThinkingXhigh)
        );
        assert_eq!(
            parsed.bg_color(BgToken::SearchMatchBg),
            parsed.bg_color(BgToken::SelectedBg)
        );

        {
            let obj = base.as_object_mut().unwrap();
            let vars = obj.get_mut("vars").unwrap().as_object_mut().unwrap();
            vars.insert("loopA".into(), Value::String("loopB".into()));
            vars.insert("loopB".into(), Value::String("loopA".into()));
            obj.get_mut("colors")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert("accent".into(), Value::String("loopA".into()));
        }
        assert!(
            Theme::from_json_str("broken", &base.to_string(), TerminalAppearance::Dark).is_err()
        );
    }

    #[test]
    fn auto_theme_pair_quantization_and_osc_parsers_match_legacy_pi() {
        assert_eq!(
            parse_auto_theme_setting("light/dark"),
            Some(("light", "dark"))
        );
        assert_eq!(parse_auto_theme_setting("single"), None);
        assert_eq!(parse_auto_theme_setting("a/b/c"), None);

        let dark_from_pair = Theme::resolve(
            Some("light/dark"),
            TerminalAppearance::Dark,
            None,
            None,
            false,
            &[],
        );
        let light_from_pair = Theme::resolve(
            Some("light/dark"),
            TerminalAppearance::Light,
            None,
            None,
            false,
            &[],
        );
        assert_eq!(dark_from_pair.name, "dark");
        assert_eq!(light_from_pair.name, "light");

        let quantized = dark_from_pair.quantized_256();
        assert!(matches!(
            quantized.fg_color(FgToken::Accent),
            Some(Color::Indexed(_))
        ));
    }

    #[test]
    fn builtin_popular_themes_load_with_complete_tokens_contrast_and_distinct_borders() {
        use crate::color::RgbColor;
        use crate::system_theme::wcag_contrast;

        let expected: &[(&str, TerminalAppearance)] = &[
            ("vesper", TerminalAppearance::Dark),
            ("forge", TerminalAppearance::Dark),
            ("ink", TerminalAppearance::Dark),
            ("rust", TerminalAppearance::Dark),
            ("ayu", TerminalAppearance::Dark),
            ("geist", TerminalAppearance::Dark),
            ("tokyo-night", TerminalAppearance::Dark),
            ("catppuccin", TerminalAppearance::Dark),
            ("emerald", TerminalAppearance::Dark),
            ("dark", TerminalAppearance::Dark),
            ("paper-light", TerminalAppearance::Light),
            ("atelier", TerminalAppearance::Light),
            ("parchment", TerminalAppearance::Light),
            ("light", TerminalAppearance::Light),
        ];

        let names = available_theme_names(None, None, false, &[]);
        assert_eq!(names[0], "system");
        assert_eq!(names.len(), 1 + expected.len());
        assert!(builtin_theme_description("system").is_some());
        assert!(builtin_theme_description("dark").is_some());
        assert!(builtin_theme_description("light").is_some());
        assert!(builtin_theme_description("nonexistent-custom").is_none());
        assert_eq!(builtin_theme_appearance("system"), None);
        assert_eq!(
            builtin_theme_appearance("vesper"),
            Some(TerminalAppearance::Dark)
        );
        assert_eq!(
            builtin_theme_appearance("paper-light"),
            Some(TerminalAppearance::Light)
        );

        let to_rgb = |color: Color| -> RgbColor {
            let (r, g, b) = color_to_rgb(color).expect("builtin theme token must be RGB");
            RgbColor::new(r, g, b)
        };

        for &(name, expected_appearance) in expected {
            assert!(
                names.iter().any(|candidate| candidate == name),
                "missing builtin theme {name} from available_theme_names"
            );
            assert!(
                builtin_theme_description(name).is_some(),
                "missing description for builtin theme {name}"
            );

            let fallback_appearance = match expected_appearance {
                TerminalAppearance::Dark => TerminalAppearance::Light,
                TerminalAppearance::Light => TerminalAppearance::Dark,
            };
            let theme = Theme::resolve(Some(name), fallback_appearance, None, None, false, &[]);
            assert_eq!(theme.name, name);
            assert_eq!(theme.appearance, expected_appearance);
            assert!(theme.source_path.is_none());

            for &fg in FgToken::ALL {
                assert!(
                    theme.fg_color(fg).is_some(),
                    "builtin theme {name} missing foreground token '{}'",
                    fg.key()
                );
            }
            for &bg in BgToken::ALL {
                assert!(
                    theme.bg_color(bg).is_some(),
                    "builtin theme {name} missing background token '{}'",
                    bg.key()
                );
            }
            assert_ne!(
                theme.fg_color(FgToken::Border),
                theme.fg_color(FgToken::BorderAccent),
                "builtin theme {name} must distinguish border and borderAccent"
            );

            let page_bg = to_rgb(
                theme
                    .export
                    .page_bg
                    .unwrap_or_else(|| panic!("builtin theme {name} missing export.pageBg")),
            );
            assert!(
                theme.export.card_bg.is_some() && theme.export.info_bg.is_some(),
                "builtin theme {name} missing export.cardBg or export.infoBg"
            );
            let text_rgb = to_rgb(theme.fg_color(FgToken::Text).unwrap());
            let page_contrast = wcag_contrast(text_rgb, page_bg);
            assert!(
                page_contrast >= 4.5,
                "builtin theme {name} text on pageBg contrast {page_contrast:.2} < 4.5"
            );

            let user_text = to_rgb(theme.fg_color(FgToken::UserMessageText).unwrap());
            let user_bg = to_rgb(theme.bg_color(BgToken::UserMessageBg).unwrap());
            let user_contrast = wcag_contrast(user_text, user_bg);
            assert!(
                user_contrast >= 4.5,
                "builtin theme {name} userMessageText on userMessageBg contrast {user_contrast:.2} < 4.5"
            );

            let canvas_bg = to_rgb(
                theme
                    .canvas_bg()
                    .unwrap_or_else(|| panic!("builtin theme {name} missing canvas_bg")),
            );
            assert_eq!(canvas_bg, page_bg);
            let code_block_bg = to_rgb(
                theme
                    .code_block_bg()
                    .unwrap_or_else(|| panic!("builtin theme {name} missing code_block_bg")),
            );
            let code_block_fg = to_rgb(theme.fg_color(FgToken::MdCodeBlock).unwrap());
            let code_block_contrast = wcag_contrast(code_block_fg, code_block_bg);
            assert!(
                code_block_contrast >= 4.5,
                "builtin theme {name} mdCodeBlock on mdCodeBlockBg contrast {code_block_contrast:.2} < 4.5"
            );
            let inline_code_bg = to_rgb(
                theme
                    .inline_code_bg()
                    .unwrap_or_else(|| panic!("builtin theme {name} missing inline_code_bg")),
            );
            let inline_code_fg = to_rgb(theme.fg_color(FgToken::MdCode).unwrap());
            let inline_code_contrast = wcag_contrast(inline_code_fg, inline_code_bg);
            assert!(
                inline_code_contrast >= 4.5,
                "builtin theme {name} mdCode on mdCodeBg contrast {inline_code_contrast:.2} < 4.5"
            );
        }

        let sys_dark = Theme::system(TerminalAppearance::Dark);
        assert_eq!(sys_dark.canvas_bg(), None);
        assert_eq!(sys_dark.code_block_bg(), None);
        assert_eq!(sys_dark.inline_code_bg(), None);

        let quantized_vesper = Theme::resolve(
            Some("vesper"),
            TerminalAppearance::Dark,
            None,
            None,
            false,
            &[],
        )
        .quantized_256();
        assert!(matches!(
            quantized_vesper.canvas_bg(),
            Some(Color::Indexed(_))
        ));
        assert!(matches!(
            quantized_vesper.code_block_bg(),
            Some(Color::Indexed(_))
        ));
        assert!(matches!(
            quantized_vesper.inline_code_bg(),
            Some(Color::Indexed(_))
        ));

        let auto_light = Theme::resolve(
            Some("paper-light/vesper"),
            TerminalAppearance::Light,
            None,
            None,
            false,
            &[],
        );
        let auto_dark = Theme::resolve(
            Some("paper-light/vesper"),
            TerminalAppearance::Dark,
            None,
            None,
            false,
            &[],
        );
        assert_eq!(auto_light.name, "paper-light");
        assert_eq!(auto_dark.name, "vesper");
    }

    #[test]
    fn custom_theme_file_overrides_builtin_preset_without_duplicating_name() {
        let dir = tempfile::tempdir().unwrap();
        let themes_dir = dir.path().join("themes");
        std::fs::create_dir_all(&themes_dir).unwrap();

        let mut custom: Value = serde_json::from_str(BUILTIN_DARK_JSON).unwrap();
        custom["name"] = Value::String("tokyo-night".into());
        custom["colors"]["accent"] = Value::String("#123456".into());
        let custom_path = themes_dir.join("tokyo-night.json");
        std::fs::write(&custom_path, custom.to_string()).unwrap();

        let mut system_override: Value = serde_json::from_str(BUILTIN_DARK_JSON).unwrap();
        system_override["name"] = Value::String("system".into());
        system_override["colors"]["accent"] = Value::String("#abcdef".into());
        std::fs::write(themes_dir.join("system.json"), system_override.to_string()).unwrap();

        let resolved = Theme::resolve(
            Some("tokyo-night"),
            TerminalAppearance::Dark,
            Some(dir.path()),
            None,
            false,
            &[],
        );
        assert_eq!(resolved.source_path.as_deref(), Some(custom_path.as_path()));
        assert_eq!(
            resolved.fg_color(FgToken::Accent),
            Some(Color::Rgb(0x12, 0x34, 0x56))
        );

        let system = Theme::resolve(
            Some("system"),
            TerminalAppearance::Dark,
            Some(dir.path()),
            None,
            false,
            &[],
        );
        assert!(system.source_path.is_none());

        let names = available_theme_names(Some(dir.path()), None, false, &[]);
        assert_eq!(
            names
                .iter()
                .filter(|name| name.eq_ignore_ascii_case("tokyo-night"))
                .count(),
            1
        );
    }

    #[test]
    fn hardware_cursor_rgb_tracks_opaque_canvas_themes_and_leaves_system_theme_default() {
        use crate::color::RgbColor;
        use crate::system_theme::relative_luminance;

        assert_eq!(
            Theme::system(TerminalAppearance::Dark).hardware_cursor_rgb(),
            None
        );
        assert_eq!(
            Theme::system(TerminalAppearance::Light).hardware_cursor_rgb(),
            None
        );
        assert_eq!(
            Theme::system_ansi(TerminalAppearance::Dark).hardware_cursor_rgb(),
            None
        );

        let light = Theme::builtin_light();
        let (lr, lg, lb) = light
            .hardware_cursor_rgb()
            .expect("opaque light theme should emit dark hardware cursor color");
        assert!(
            relative_luminance(RgbColor {
                red: lr,
                green: lg,
                blue: lb,
            }) < 0.25,
            "light theme cursor RGB ({lr}, {lg}, {lb}) should be dark for contrast"
        );

        let paper = Theme::resolve(
            Some("paper-light"),
            TerminalAppearance::Dark,
            None,
            None,
            false,
            &[],
        );
        let (pr, pg, pb) = paper
            .hardware_cursor_rgb()
            .expect("paper-light theme should emit dark hardware cursor color");
        assert!(
            relative_luminance(RgbColor {
                red: pr,
                green: pg,
                blue: pb,
            }) < 0.25,
            "paper-light cursor RGB ({pr}, {pg}, {pb}) should be dark"
        );

        let dark = Theme::builtin_dark();
        let (dr, dg, db) = dark
            .hardware_cursor_rgb()
            .expect("opaque dark theme should emit light hardware cursor color");
        assert!(
            relative_luminance(RgbColor {
                red: dr,
                green: dg,
                blue: db,
            }) > 0.5,
            "dark theme cursor RGB ({dr}, {dg}, {db}) should be light for contrast"
        );

        // Custom opaque light theme omitting `text` still yields a high-contrast dark fallback.
        let mut custom_val: Value = serde_json::from_str(BUILTIN_LIGHT_JSON).unwrap();
        custom_val["colors"]["text"] = Value::String(String::new());
        let custom = Theme::from_json_str(
            "custom-light",
            &custom_val.to_string(),
            TerminalAppearance::Light,
        )
        .unwrap();
        let (cr, cg, cb) = custom.hardware_cursor_rgb().expect(
            "opaque canvas theme without text token must still choose a contrasting cursor",
        );
        assert!(
            relative_luminance(RgbColor {
                red: cr,
                green: cg,
                blue: cb,
            }) < 0.2,
            "fallback cursor on light canvas ({cr}, {cg}, {cb}) should be dark"
        );
    }
}
