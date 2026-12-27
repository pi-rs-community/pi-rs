//! Interactive `/settings`, `/theme`, `/hotkeys`, and `/scoped-models` bottom-pane pickers.
//!
//! Ported from `legacy/pi/packages/coding-agent/src/modes/interactive/components/{settings-selector,theme-selector,scoped-models-selector}.ts`.

#![allow(dead_code)]

use pi_settings::{
    DefaultProjectTrust, DoubleEscapeActionSetting, FullscreenExitOutputSetting,
    FullscreenScrollbarSetting, MermaidModeSetting, NoticeSettings, PresentationDensitySetting,
    PresentationIconSetSetting, QueueModeSetting, QuietStartupSetting, SettingsManager,
    SettingsValues, TransportSetting, TreeFilterModeSetting, TuiModeSetting, UiSettingUpdate,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettingRowKind {
    Theme,
    ThinkingLevel,
    HideThinking,
    AutoCompact,
    SteeringMode,
    FollowUpMode,
    Transport,
    TuiMode,
    FullscreenExitOutput,
    FullscreenScrollbar,
    FullscreenCopyOnSelect,
    ThemeBackground,
    QuietStartup,
    EditorPaddingX,
    PasteCollapseLines,
    ExpandedToolMaxLines,
    OutputPad,
    PresentationDensity,
    PresentationIconSet,
    AutocompleteMaxVisible,
    ShowHardwareCursor,
    DoubleEscapeAction,
    TreeFilterMode,
    MermaidMode,
    ShowImages,
    AutoResizeImages,
    BlockImages,
    SkillCommands,
    DefaultProjectTrust,
}

impl SettingRowKind {
    pub const ALL: &'static [Self] = &[
        Self::Theme,
        Self::ThinkingLevel,
        Self::HideThinking,
        Self::AutoCompact,
        Self::SteeringMode,
        Self::FollowUpMode,
        Self::Transport,
        Self::TuiMode,
        Self::FullscreenExitOutput,
        Self::FullscreenScrollbar,
        Self::FullscreenCopyOnSelect,
        Self::ThemeBackground,
        Self::QuietStartup,
        Self::EditorPaddingX,
        Self::PasteCollapseLines,
        Self::ExpandedToolMaxLines,
        Self::OutputPad,
        Self::PresentationDensity,
        Self::PresentationIconSet,
        Self::AutocompleteMaxVisible,
        Self::ShowHardwareCursor,
        Self::DoubleEscapeAction,
        Self::TreeFilterMode,
        Self::MermaidMode,
        Self::ShowImages,
        Self::AutoResizeImages,
        Self::BlockImages,
        Self::SkillCommands,
        Self::DefaultProjectTrust,
    ];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Theme => "Theme",
            Self::ThinkingLevel => "Thinking level",
            Self::HideThinking => "Hide thinking",
            Self::AutoCompact => "Auto-compact",
            Self::SteeringMode => "Steering mode",
            Self::FollowUpMode => "Follow-up mode",
            Self::Transport => "Transport",
            Self::TuiMode => "TUI mode",
            Self::FullscreenExitOutput => "Fullscreen exit output",
            Self::FullscreenScrollbar => "Fullscreen scrollbar",
            Self::FullscreenCopyOnSelect => "Copy on select",
            Self::ThemeBackground => "Theme background",
            Self::QuietStartup => "Quiet startup",
            Self::EditorPaddingX => "Editor padding",
            Self::PasteCollapseLines => "Paste collapse lines",
            Self::ExpandedToolMaxLines => "Expanded tool max lines",
            Self::OutputPad => "Output padding",
            Self::PresentationDensity => "Card density",
            Self::PresentationIconSet => "Card icons",
            Self::AutocompleteMaxVisible => "Autocomplete max items",
            Self::ShowHardwareCursor => "Hardware cursor",
            Self::DoubleEscapeAction => "Double-escape action",
            Self::TreeFilterMode => "Tree filter mode",
            Self::MermaidMode => "Mermaid diagrams",
            Self::ShowImages => "Show images",
            Self::AutoResizeImages => "Auto-resize images",
            Self::BlockImages => "Block images",
            Self::SkillCommands => "Skill commands",
            Self::DefaultProjectTrust => "Default project trust",
        }
    }

    pub const fn description(self) -> &'static str {
        match self {
            Self::Theme => "Color scheme for interactive TUI (enter to pick with live preview)",
            Self::ThinkingLevel => "Reasoning depth for the active model",
            Self::HideThinking => "Collapse assistant thinking blocks to 'Thinking...'",
            Self::AutoCompact => "Automatically summarize context near the model window limit",
            Self::SteeringMode => "How queued steering messages are delivered during a turn",
            Self::FollowUpMode => "How queued follow-up messages are batched after a turn",
            Self::Transport => "Preferred streaming transport for supported providers",
            Self::TuiMode => {
                "Interactive terminal mode (fullscreen alt-screen or regular main-screen)"
            }
            Self::FullscreenExitOutput => {
                "What to print on main screen when exiting fullscreen mode"
            }
            Self::FullscreenScrollbar => {
                "Scrollbar visibility in fullscreen mode (auto, always, or hidden)"
            }
            Self::FullscreenCopyOnSelect => {
                "Automatically copy dragged text selections in fullscreen mode"
            }
            Self::ThemeBackground => {
                "Fill canvas and code surfaces for named themes (system stays transparent)"
            }
            Self::QuietStartup => "Suppress startup banner and/or loaded resource listing",
            Self::EditorPaddingX => "Horizontal padding inside the prompt editor (0-3)",
            Self::PasteCollapseLines => {
                "Collapse multiline pastes into placeholders at N lines (2-11, or off)"
            }
            Self::ExpandedToolMaxLines => {
                "Max visible body lines for expanded tools before inner scrolling (0 = unlimited)"
            }
            Self::OutputPad => "Horizontal padding inside transcript cards (0 or 1)",
            Self::PresentationDensity => {
                "Transcript card spacing and preview limits (comfortable or compact)"
            }
            Self::PresentationIconSet => {
                "Glyph style for card rails, spinners, and status icons (unicode or ascii)"
            }
            Self::AutocompleteMaxVisible => {
                "Maximum visible suggestions in autocomplete dropdown (3-20)"
            }
            Self::ShowHardwareCursor => "Show terminal hardware cursor for IME / accessibility",
            Self::DoubleEscapeAction => {
                "Action triggered by pressing Esc twice with an empty editor"
            }
            Self::TreeFilterMode => "Default entry filter when opening /tree",
            Self::MermaidMode => {
                "Render mermaid code blocks as diagrams (streaming, final, or off)"
            }
            Self::ShowImages => "Render inline images in supported terminals",
            Self::AutoResizeImages => "Fit attached images within 2000x2000",
            Self::BlockImages => "Omit image blocks before provider submission",
            Self::SkillCommands => {
                "Show /skill:<name> commands in autocomplete (manual /skill:<name> still works)"
            }
            Self::DefaultProjectTrust => "Global trust policy for unseen project folders",
        }
    }
}

#[derive(Clone, Debug)]
pub struct UiSettingsState {
    pub theme_name: String,
    pub theme_background: bool,
    pub hide_thinking_block: bool,
    pub hidden_thinking_label: String,
    pub auto_compact: bool,
    pub steering_mode: QueueModeSetting,
    pub follow_up_mode: QueueModeSetting,
    pub transport: TransportSetting,
    pub tui_mode: TuiModeSetting,
    pub fullscreen_exit_output: FullscreenExitOutputSetting,
    pub fullscreen_scrollbar: FullscreenScrollbarSetting,
    pub fullscreen_copy_on_select: bool,
    pub quiet_startup: QuietStartupSetting,
    pub editor_padding_x: u8,
    pub paste_collapse_lines: u8,
    pub expanded_tool_max_lines: u16,
    pub output_pad: u8,
    pub presentation_density: PresentationDensitySetting,
    pub presentation_icon_set: PresentationIconSetSetting,
    pub autocomplete_max_visible: u8,
    pub show_hardware_cursor: Option<bool>,
    pub double_escape_action: DoubleEscapeActionSetting,
    pub tree_filter_mode: TreeFilterModeSetting,
    pub code_block_indent: String,
    pub mermaid_mode: MermaidModeSetting,
    pub show_images: bool,
    pub image_width_cells: u16,
    pub auto_resize_images: bool,
    pub block_images: bool,
    pub enable_skill_commands: bool,
    pub notices: NoticeSettings,
    pub default_project_trust: DefaultProjectTrust,
    pub enabled_models: Option<Vec<String>>,
    pub extra_themes: Vec<String>,
    pub project_trusted: bool,
}

impl Default for UiSettingsState {
    fn default() -> Self {
        let defaults = SettingsValues::default();
        Self {
            theme_name: crate::theme::SYSTEM_THEME_NAME.to_string(),
            theme_background: defaults.theme_background,
            hide_thinking_block: defaults.hide_thinking_block,
            hidden_thinking_label: "Thinking...".to_string(),
            auto_compact: defaults.compaction.enabled,
            steering_mode: defaults.steering_mode,
            follow_up_mode: defaults.follow_up_mode,
            transport: defaults.transport,
            tui_mode: defaults.tui_mode,
            fullscreen_exit_output: defaults.fullscreen_exit_output,
            fullscreen_scrollbar: defaults.fullscreen_scrollbar,
            fullscreen_copy_on_select: defaults.fullscreen_copy_on_select,
            quiet_startup: defaults.quiet_startup,
            editor_padding_x: defaults.editor_padding_x,
            paste_collapse_lines: defaults.paste_collapse_lines,
            expanded_tool_max_lines: defaults.expanded_tool_max_lines,
            output_pad: defaults.output_pad,
            presentation_density: defaults.presentation_density,
            presentation_icon_set: defaults.presentation_icon_set,
            autocomplete_max_visible: defaults.autocomplete_max_visible,
            show_hardware_cursor: defaults.show_hardware_cursor,
            double_escape_action: defaults.double_escape_action,
            tree_filter_mode: defaults.tree_filter_mode,
            code_block_indent: defaults.markdown.code_block_indent,
            mermaid_mode: defaults.markdown.mermaid,
            show_images: defaults.terminal.show_images,
            image_width_cells: defaults.terminal.image_width_cells,
            auto_resize_images: defaults.images.auto_resize,
            block_images: defaults.images.block_images,
            enable_skill_commands: defaults.enable_skill_commands,
            notices: defaults.notices,
            default_project_trust: defaults.default_project_trust,
            enabled_models: defaults.enabled_models,
            extra_themes: defaults.themes,
            project_trusted: false,
        }
    }
}

impl UiSettingsState {
    #[cfg(any(test, feature = "test-support"))]
    pub fn load(agent_dir: &std::path::Path, cwd: &std::path::Path, project_trusted: bool) -> Self {
        Self::load_with_preset(agent_dir, cwd, project_trusted, None)
    }

    pub fn load_with_preset(
        agent_dir: &std::path::Path,
        cwd: &std::path::Path,
        project_trusted: bool,
        workspace_preset: Option<&str>,
    ) -> Self {
        let context = crate::workspace_meta::workspace_settings_context(
            agent_dir,
            cwd,
            workspace_preset,
            project_trusted,
        );
        let snapshot = SettingsManager::new(agent_dir).load(&context);
        Self::from_snapshot(&snapshot, project_trusted)
    }

    pub fn from_snapshot(snapshot: &pi_settings::SettingsSnapshot, project_trusted: bool) -> Self {
        let eff = snapshot.effective();
        Self {
            theme_name: eff
                .theme
                .clone()
                .unwrap_or_else(|| crate::theme::SYSTEM_THEME_NAME.to_string()),
            theme_background: eff.theme_background,
            hide_thinking_block: eff.hide_thinking_block,
            hidden_thinking_label: "Thinking...".to_string(),
            auto_compact: eff.compaction.enabled,
            steering_mode: eff.steering_mode,
            follow_up_mode: eff.follow_up_mode,
            transport: eff.transport,
            tui_mode: eff.tui_mode,
            fullscreen_exit_output: eff.fullscreen_exit_output,
            fullscreen_scrollbar: eff.fullscreen_scrollbar,
            fullscreen_copy_on_select: eff.fullscreen_copy_on_select,
            quiet_startup: eff.quiet_startup,
            editor_padding_x: eff.editor_padding_x,
            paste_collapse_lines: eff.paste_collapse_lines,
            expanded_tool_max_lines: eff.expanded_tool_max_lines,
            output_pad: eff.output_pad,
            presentation_density: eff.presentation_density,
            presentation_icon_set: eff.presentation_icon_set,
            autocomplete_max_visible: eff.autocomplete_max_visible,
            show_hardware_cursor: eff.show_hardware_cursor,
            double_escape_action: eff.double_escape_action,
            tree_filter_mode: eff.tree_filter_mode,
            code_block_indent: eff.markdown.code_block_indent.clone(),
            mermaid_mode: eff.markdown.mermaid,
            show_images: eff.terminal.show_images,
            image_width_cells: eff.terminal.image_width_cells,
            auto_resize_images: eff.images.auto_resize,
            block_images: eff.images.block_images,
            enable_skill_commands: eff.enable_skill_commands,
            notices: eff.notices,
            default_project_trust: snapshot.default_project_trust(),
            enabled_models: eff.enabled_models.clone(),
            extra_themes: eff.themes.clone(),
            project_trusted,
        }
    }

    pub fn effective_expanded_tool_max_lines(&self, viewport_height: u16) -> Option<usize> {
        let configured = usize::from(self.expanded_tool_max_lines);
        if configured == 0 {
            return None;
        }
        if viewport_height > 0 {
            Some(configured.min((usize::from(viewport_height) / 2).max(6)))
        } else {
            Some(configured)
        }
    }

    pub fn presentation_preferences(&self) -> pi_contract::PresentationPreferences {
        pi_contract::PresentationPreferences {
            density: match self.presentation_density {
                PresentationDensitySetting::Comfortable => {
                    pi_contract::PresentationDensity::Comfortable
                }
                PresentationDensitySetting::Compact => pi_contract::PresentationDensity::Compact,
            },
            icon_set: match self.presentation_icon_set {
                PresentationIconSetSetting::Unicode => pi_contract::PresentationIconSet::Unicode,
                PresentationIconSetSetting::Ascii => pi_contract::PresentationIconSet::Ascii,
            },
        }
    }

    pub fn value_label(&self, row: SettingRowKind, current_thinking: &str) -> String {
        match row {
            SettingRowKind::Theme => self.theme_name.clone(),
            SettingRowKind::ThinkingLevel => current_thinking.to_string(),
            SettingRowKind::HideThinking => on_off(self.hide_thinking_block),
            SettingRowKind::AutoCompact => on_off(self.auto_compact),
            SettingRowKind::SteeringMode => match self.steering_mode {
                QueueModeSetting::OneAtATime => "one-at-a-time".to_string(),
                QueueModeSetting::All => "all".to_string(),
            },
            SettingRowKind::FollowUpMode => match self.follow_up_mode {
                QueueModeSetting::OneAtATime => "one-at-a-time".to_string(),
                QueueModeSetting::All => "all".to_string(),
            },
            SettingRowKind::Transport => match self.transport {
                TransportSetting::Auto => "auto".to_string(),
                TransportSetting::Sse => "sse".to_string(),
                TransportSetting::Websocket => "websocket".to_string(),
                TransportSetting::WebsocketCached => "websocket-cached".to_string(),
            },
            SettingRowKind::TuiMode => self.tui_mode.as_str().to_string(),
            SettingRowKind::FullscreenExitOutput => {
                self.fullscreen_exit_output.as_str().to_string()
            }
            SettingRowKind::FullscreenScrollbar => self.fullscreen_scrollbar.as_str().to_string(),
            SettingRowKind::FullscreenCopyOnSelect => on_off(self.fullscreen_copy_on_select),
            SettingRowKind::ThemeBackground => on_off(self.theme_background),
            SettingRowKind::QuietStartup => self.quiet_startup.label().to_string(),
            SettingRowKind::EditorPaddingX => self.editor_padding_x.to_string(),
            SettingRowKind::PasteCollapseLines => match self.paste_collapse_lines {
                0 => "off".to_string(),
                11 => "default (>10)".to_string(),
                n => format!("{n} lines"),
            },
            SettingRowKind::ExpandedToolMaxLines => match self.expanded_tool_max_lines {
                0 => "off".to_string(),
                n => format!("{n} lines"),
            },
            SettingRowKind::OutputPad => self.output_pad.to_string(),
            SettingRowKind::PresentationDensity => self.presentation_density.as_str().to_string(),
            SettingRowKind::PresentationIconSet => self.presentation_icon_set.as_str().to_string(),
            SettingRowKind::AutocompleteMaxVisible => self.autocomplete_max_visible.to_string(),
            SettingRowKind::ShowHardwareCursor => on_off(
                self.show_hardware_cursor
                    .unwrap_or_else(crate::terminal::hardware_cursor_enabled),
            ),
            SettingRowKind::DoubleEscapeAction => self.double_escape_action.as_str().to_string(),
            SettingRowKind::TreeFilterMode => self.tree_filter_mode.as_str().to_string(),
            SettingRowKind::MermaidMode => self.mermaid_mode.as_str().to_string(),
            SettingRowKind::ShowImages => on_off(self.show_images),
            SettingRowKind::AutoResizeImages => on_off(self.auto_resize_images),
            SettingRowKind::BlockImages => on_off(self.block_images),
            SettingRowKind::SkillCommands => on_off(self.enable_skill_commands),
            SettingRowKind::DefaultProjectTrust => match self.default_project_trust {
                DefaultProjectTrust::Ask => "ask".to_string(),
                DefaultProjectTrust::Always => "always".to_string(),
                DefaultProjectTrust::Never => "never".to_string(),
            },
        }
    }

    pub fn cycle_row(&mut self, row: SettingRowKind) -> Option<UiSettingUpdate> {
        Some(match row {
            SettingRowKind::Theme | SettingRowKind::ThinkingLevel => return None,
            SettingRowKind::HideThinking => {
                self.hide_thinking_block = !self.hide_thinking_block;
                UiSettingUpdate::HideThinkingBlock(self.hide_thinking_block)
            }
            SettingRowKind::AutoCompact => {
                self.auto_compact = !self.auto_compact;
                UiSettingUpdate::AutoCompaction(self.auto_compact)
            }
            SettingRowKind::SteeringMode => {
                self.steering_mode = match self.steering_mode {
                    QueueModeSetting::OneAtATime => QueueModeSetting::All,
                    QueueModeSetting::All => QueueModeSetting::OneAtATime,
                };
                UiSettingUpdate::SteeringMode(self.steering_mode)
            }
            SettingRowKind::FollowUpMode => {
                self.follow_up_mode = match self.follow_up_mode {
                    QueueModeSetting::OneAtATime => QueueModeSetting::All,
                    QueueModeSetting::All => QueueModeSetting::OneAtATime,
                };
                UiSettingUpdate::FollowUpMode(self.follow_up_mode)
            }
            SettingRowKind::Transport => {
                self.transport = match self.transport {
                    TransportSetting::Auto => TransportSetting::Sse,
                    TransportSetting::Sse => TransportSetting::Websocket,
                    TransportSetting::Websocket => TransportSetting::WebsocketCached,
                    TransportSetting::WebsocketCached => TransportSetting::Auto,
                };
                UiSettingUpdate::Transport(self.transport)
            }
            SettingRowKind::TuiMode => {
                self.tui_mode = match self.tui_mode {
                    TuiModeSetting::Fullscreen => TuiModeSetting::Regular,
                    TuiModeSetting::Regular => TuiModeSetting::Fullscreen,
                };
                UiSettingUpdate::TuiMode(self.tui_mode)
            }
            SettingRowKind::FullscreenExitOutput => {
                self.fullscreen_exit_output = match self.fullscreen_exit_output {
                    FullscreenExitOutputSetting::Transcript => {
                        FullscreenExitOutputSetting::ResumeHint
                    }
                    FullscreenExitOutputSetting::ResumeHint => {
                        FullscreenExitOutputSetting::Transcript
                    }
                };
                UiSettingUpdate::FullscreenExitOutput(self.fullscreen_exit_output)
            }
            SettingRowKind::FullscreenScrollbar => {
                self.fullscreen_scrollbar = match self.fullscreen_scrollbar {
                    FullscreenScrollbarSetting::Auto => FullscreenScrollbarSetting::Always,
                    FullscreenScrollbarSetting::Always => FullscreenScrollbarSetting::Hidden,
                    FullscreenScrollbarSetting::Hidden => FullscreenScrollbarSetting::Auto,
                };
                UiSettingUpdate::FullscreenScrollbar(self.fullscreen_scrollbar)
            }
            SettingRowKind::FullscreenCopyOnSelect => {
                self.fullscreen_copy_on_select = !self.fullscreen_copy_on_select;
                UiSettingUpdate::FullscreenCopyOnSelect(self.fullscreen_copy_on_select)
            }
            SettingRowKind::ThemeBackground => {
                self.theme_background = !self.theme_background;
                UiSettingUpdate::ThemeBackground(self.theme_background)
            }
            SettingRowKind::QuietStartup => {
                self.quiet_startup = match self.quiet_startup {
                    QuietStartupSetting::Off => QuietStartupSetting::Header,
                    QuietStartupSetting::Header => QuietStartupSetting::All,
                    QuietStartupSetting::All => QuietStartupSetting::Off,
                };
                UiSettingUpdate::QuietStartup(self.quiet_startup)
            }
            SettingRowKind::EditorPaddingX => {
                self.editor_padding_x = (self.editor_padding_x + 1) % 4;
                UiSettingUpdate::EditorPaddingX(self.editor_padding_x)
            }
            SettingRowKind::PasteCollapseLines => {
                self.paste_collapse_lines = match self.paste_collapse_lines {
                    11 => 5,
                    5 => 3,
                    3 => 2,
                    2 => 0,
                    _ => 11,
                };
                UiSettingUpdate::PasteCollapseLines(self.paste_collapse_lines)
            }
            SettingRowKind::ExpandedToolMaxLines => {
                self.expanded_tool_max_lines = match self.expanded_tool_max_lines {
                    0 => 12,
                    1..=12 => 24,
                    13..=24 => 40,
                    25..=40 => 60,
                    _ => 0,
                };
                UiSettingUpdate::ExpandedToolMaxLines(self.expanded_tool_max_lines)
            }
            SettingRowKind::OutputPad => {
                self.output_pad = if self.output_pad == 0 { 1 } else { 0 };
                UiSettingUpdate::OutputPad(self.output_pad)
            }
            SettingRowKind::PresentationDensity => {
                self.presentation_density = match self.presentation_density {
                    PresentationDensitySetting::Comfortable => PresentationDensitySetting::Compact,
                    PresentationDensitySetting::Compact => PresentationDensitySetting::Comfortable,
                };
                UiSettingUpdate::PresentationDensity(self.presentation_density)
            }
            SettingRowKind::PresentationIconSet => {
                self.presentation_icon_set = match self.presentation_icon_set {
                    PresentationIconSetSetting::Unicode => PresentationIconSetSetting::Ascii,
                    PresentationIconSetSetting::Ascii => PresentationIconSetSetting::Unicode,
                };
                UiSettingUpdate::PresentationIconSet(self.presentation_icon_set)
            }
            SettingRowKind::AutocompleteMaxVisible => {
                self.autocomplete_max_visible = match self.autocomplete_max_visible {
                    0..=4 => 5,
                    5..=7 => 8,
                    8..=11 => 12,
                    12..=19 => 20,
                    _ => 3,
                };
                UiSettingUpdate::AutocompleteMaxVisible(self.autocomplete_max_visible)
            }
            SettingRowKind::ShowHardwareCursor => {
                let next = !self
                    .show_hardware_cursor
                    .unwrap_or_else(crate::terminal::hardware_cursor_enabled);
                self.show_hardware_cursor = Some(next);
                UiSettingUpdate::ShowHardwareCursor(next)
            }
            SettingRowKind::DoubleEscapeAction => {
                self.double_escape_action = match self.double_escape_action {
                    DoubleEscapeActionSetting::Tree => DoubleEscapeActionSetting::Fork,
                    DoubleEscapeActionSetting::Fork => DoubleEscapeActionSetting::None,
                    DoubleEscapeActionSetting::None => DoubleEscapeActionSetting::Tree,
                };
                UiSettingUpdate::DoubleEscapeAction(self.double_escape_action)
            }
            SettingRowKind::TreeFilterMode => {
                self.tree_filter_mode = match self.tree_filter_mode {
                    TreeFilterModeSetting::Default => TreeFilterModeSetting::NoTools,
                    TreeFilterModeSetting::NoTools => TreeFilterModeSetting::UserOnly,
                    TreeFilterModeSetting::UserOnly => TreeFilterModeSetting::LabeledOnly,
                    TreeFilterModeSetting::LabeledOnly => TreeFilterModeSetting::All,
                    TreeFilterModeSetting::All => TreeFilterModeSetting::Default,
                };
                UiSettingUpdate::TreeFilterMode(self.tree_filter_mode)
            }
            SettingRowKind::MermaidMode => {
                self.mermaid_mode = match self.mermaid_mode {
                    MermaidModeSetting::Streaming => MermaidModeSetting::Final,
                    MermaidModeSetting::Final => MermaidModeSetting::Off,
                    MermaidModeSetting::Off => MermaidModeSetting::Streaming,
                };
                UiSettingUpdate::MermaidMode(self.mermaid_mode)
            }
            SettingRowKind::ShowImages => {
                self.show_images = !self.show_images;
                UiSettingUpdate::ShowImages(self.show_images)
            }
            SettingRowKind::AutoResizeImages => {
                self.auto_resize_images = !self.auto_resize_images;
                UiSettingUpdate::AutoResizeImages(self.auto_resize_images)
            }
            SettingRowKind::BlockImages => {
                self.block_images = !self.block_images;
                UiSettingUpdate::BlockImages(self.block_images)
            }
            SettingRowKind::SkillCommands => {
                self.enable_skill_commands = !self.enable_skill_commands;
                UiSettingUpdate::EnableSkillCommands(self.enable_skill_commands)
            }
            SettingRowKind::DefaultProjectTrust => {
                self.default_project_trust = match self.default_project_trust {
                    DefaultProjectTrust::Ask => DefaultProjectTrust::Always,
                    DefaultProjectTrust::Always => DefaultProjectTrust::Never,
                    DefaultProjectTrust::Never => DefaultProjectTrust::Ask,
                };
                UiSettingUpdate::DefaultProjectTrust(self.default_project_trust)
            }
        })
    }
}

fn on_off(value: bool) -> String {
    if value {
        "true".to_string()
    } else {
        "false".to_string()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ScopedModelsPicker {
    pub items: Vec<(String, String, bool)>,
    pub dirty: bool,
}

impl ScopedModelsPicker {
    pub fn from_models(models: &[pi_core::ModelSpec], enabled_models: Option<&[String]>) -> Self {
        let items = models
            .iter()
            .map(|m| {
                let key = format!("{}/{}", m.provider, m.id);
                let checked = enabled_models.is_none_or(|enabled| {
                    enabled
                        .iter()
                        .any(|pat| pat == &key || pat == m.id.as_str())
                });
                (key, m.name.clone(), checked)
            })
            .collect();
        Self {
            items,
            dirty: false,
        }
    }

    pub fn toggle(&mut self, index: usize) {
        if let Some(item) = self.items.get_mut(index) {
            item.2 = !item.2;
            self.dirty = true;
        }
    }

    pub fn toggle_provider_at(&mut self, index: usize) {
        let Some(provider) = self
            .items
            .get(index)
            .and_then(|(key, _, _)| key.split('/').next())
            .map(ToString::to_string)
        else {
            return;
        };
        let all_enabled = self
            .items
            .iter()
            .filter(|(key, _, _)| key.split('/').next() == Some(provider.as_str()))
            .all(|(_, _, checked)| *checked);
        let next = !all_enabled;
        for (key, _, checked) in &mut self.items {
            if key.split('/').next() == Some(provider.as_str()) {
                *checked = next;
            }
        }
        self.dirty = true;
    }

    pub fn move_item(&mut self, index: usize, delta: isize) -> Option<usize> {
        let target = index.checked_add_signed(delta)?;
        if index >= self.items.len() || target >= self.items.len() {
            return None;
        }
        self.items.swap(index, target);
        self.dirty = true;
        Some(target)
    }

    pub fn set_all(&mut self, value: bool) {
        for item in &mut self.items {
            item.2 = value;
        }
        self.dirty = true;
    }

    pub fn enabled_count(&self) -> usize {
        self.items.iter().filter(|(_, _, checked)| *checked).count()
    }

    pub fn selected_keys(&self) -> Option<Vec<String>> {
        if self.items.iter().all(|(_, _, checked)| *checked) {
            None
        } else {
            Some(
                self.items
                    .iter()
                    .filter(|(_, _, checked)| *checked)
                    .map(|(key, _, _)| key.clone())
                    .collect(),
            )
        }
    }
}
