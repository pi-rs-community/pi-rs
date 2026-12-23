//! Pi-compatible keyboard shortcut registry, `<agent-dir>/keybindings.json` loader,
//! and `/hotkeys` reference formatter.
//!
//! Ported from `legacy/pi/packages/coding-agent/src/core/keybindings.ts`.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct KeybindingPlatform {
    pub(crate) is_macos: bool,
    pub(crate) is_windows: bool,
    pub(crate) is_wsl: bool,
}

impl KeybindingPlatform {
    pub(crate) fn current() -> Self {
        Self {
            is_macos: cfg!(target_os = "macos"),
            is_windows: cfg!(windows),
            is_wsl: crate::tui::clipboard::is_wsl_session(),
        }
    }

    #[inline]
    pub(crate) const fn use_windows_keybindings(self) -> bool {
        self.is_windows || self.is_wsl
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum AppAction {
    Interrupt,
    Clear,
    Exit,
    Suspend,
    PauseRun,
    BackgroundTask,
    ThinkingCycle,
    ThinkingSave,
    ModelCycleForward,
    ModelCycleBackward,
    ModelSelect,
    ToolsExpand,
    ThinkingToggle,
    ExternalEditor,
    CopyMessage,
    FollowUp,
    Dequeue,
    PasteImage,
    SessionNew,
    SessionTree,
    SessionFork,
    SessionResume,
    EditorDeleteToLineEnd,
    AltScreenSearch,
    AltScreenSearchNext,
    AltScreenSearchPrevious,
    AltScreenSearchClose,
    AltScreenPreviousPrompt,
    AltScreenNextPrompt,
    AltScreenBottom,
    ModelsSave,
    ModelsEnableAll,
    ModelsClearAll,
    ModelsToggleProvider,
    ModelsReorderUp,
    ModelsReorderDown,
    SessionToggleNamedFilter,
    SessionTogglePath,
    SessionToggleSort,
    SessionRename,
    SessionDelete,
}

impl AppAction {
    pub(crate) const ALL: &'static [Self] = &[
        Self::Interrupt,
        Self::Clear,
        Self::Exit,
        Self::Suspend,
        Self::PauseRun,
        Self::BackgroundTask,
        Self::ThinkingCycle,
        Self::ThinkingSave,
        Self::ModelCycleForward,
        Self::ModelCycleBackward,
        Self::ModelSelect,
        Self::ToolsExpand,
        Self::ThinkingToggle,
        Self::ExternalEditor,
        Self::CopyMessage,
        Self::FollowUp,
        Self::Dequeue,
        Self::PasteImage,
        Self::SessionNew,
        Self::SessionTree,
        Self::SessionFork,
        Self::SessionResume,
        Self::EditorDeleteToLineEnd,
        Self::AltScreenSearch,
        Self::AltScreenSearchNext,
        Self::AltScreenSearchPrevious,
        Self::AltScreenSearchClose,
        Self::AltScreenPreviousPrompt,
        Self::AltScreenNextPrompt,
        Self::AltScreenBottom,
        Self::ModelsSave,
        Self::ModelsEnableAll,
        Self::ModelsClearAll,
        Self::ModelsToggleProvider,
        Self::ModelsReorderUp,
        Self::ModelsReorderDown,
        Self::SessionToggleNamedFilter,
        Self::SessionTogglePath,
        Self::SessionToggleSort,
        Self::SessionRename,
        Self::SessionDelete,
    ];

    const HOTKEY_ACTIONS: &'static [Self] = &[
        Self::Interrupt,
        Self::Clear,
        Self::Exit,
        Self::Suspend,
        Self::PauseRun,
        Self::BackgroundTask,
        Self::EditorDeleteToLineEnd,
        Self::ThinkingCycle,
        Self::ThinkingSave,
        Self::ModelCycleForward,
        Self::ModelCycleBackward,
        Self::ModelSelect,
        Self::ToolsExpand,
        Self::ThinkingToggle,
        Self::ExternalEditor,
        Self::CopyMessage,
        Self::FollowUp,
        Self::Dequeue,
        Self::PasteImage,
        Self::AltScreenSearch,
        Self::AltScreenPreviousPrompt,
        Self::AltScreenNextPrompt,
        Self::AltScreenBottom,
        Self::SessionNew,
        Self::SessionTree,
        Self::SessionFork,
        Self::SessionResume,
    ];

    const fn is_global_composer_action(self) -> bool {
        matches!(
            self,
            Self::Interrupt
                | Self::Clear
                | Self::Exit
                | Self::Suspend
                | Self::PauseRun
                | Self::BackgroundTask
                | Self::ThinkingCycle
                | Self::ThinkingSave
                | Self::ModelCycleForward
                | Self::ModelCycleBackward
                | Self::ModelSelect
                | Self::ToolsExpand
                | Self::ThinkingToggle
                | Self::ExternalEditor
                | Self::CopyMessage
                | Self::FollowUp
                | Self::Dequeue
                | Self::PasteImage
                | Self::SessionNew
                | Self::SessionTree
                | Self::SessionFork
                | Self::SessionResume
                | Self::EditorDeleteToLineEnd
                | Self::AltScreenSearch
                | Self::AltScreenPreviousPrompt
                | Self::AltScreenNextPrompt
                | Self::AltScreenBottom
        )
    }

    pub(crate) const fn id(self) -> &'static str {
        match self {
            Self::Interrupt => "app.interrupt",
            Self::Clear => "app.clear",
            Self::Exit => "app.exit",
            Self::Suspend => "app.suspend",
            Self::PauseRun => "app.run.pause",
            Self::BackgroundTask => "app.task.background",
            Self::ThinkingCycle => "app.thinking.cycle",
            Self::ThinkingSave => "app.thinking.save",
            Self::ModelCycleForward => "app.model.cycleForward",
            Self::ModelCycleBackward => "app.model.cycleBackward",
            Self::ModelSelect => "app.model.select",
            Self::ToolsExpand => "app.tools.expand",
            Self::ThinkingToggle => "app.thinking.toggle",
            Self::ExternalEditor => "app.editor.external",
            Self::CopyMessage => "app.message.copy",
            Self::FollowUp => "app.message.followUp",
            Self::Dequeue => "app.message.dequeue",
            Self::PasteImage => "app.clipboard.pasteImage",
            Self::SessionNew => "app.session.new",
            Self::SessionTree => "app.session.tree",
            Self::SessionFork => "app.session.fork",
            Self::SessionResume => "app.session.resume",
            Self::EditorDeleteToLineEnd => "tui.editor.deleteToLineEnd",
            Self::AltScreenSearch => "tui.altScreen.search",
            Self::AltScreenSearchNext => "tui.altScreen.searchNext",
            Self::AltScreenSearchPrevious => "tui.altScreen.searchPrevious",
            Self::AltScreenSearchClose => "tui.altScreen.searchClose",
            Self::AltScreenPreviousPrompt => "tui.altScreen.previousPrompt",
            Self::AltScreenNextPrompt => "tui.altScreen.nextPrompt",
            Self::AltScreenBottom => "tui.altScreen.bottom",
            Self::ModelsSave => "app.models.save",
            Self::ModelsEnableAll => "app.models.enableAll",
            Self::ModelsClearAll => "app.models.clearAll",
            Self::ModelsToggleProvider => "app.models.toggleProvider",
            Self::ModelsReorderUp => "app.models.reorderUp",
            Self::ModelsReorderDown => "app.models.reorderDown",
            Self::SessionToggleNamedFilter => "app.session.toggleNamedFilter",
            Self::SessionTogglePath => "app.session.togglePath",
            Self::SessionToggleSort => "app.session.toggleSort",
            Self::SessionRename => "app.session.rename",
            Self::SessionDelete => "app.session.delete",
        }
    }

    const fn legacy_alias(self) -> Option<&'static str> {
        match self {
            Self::Interrupt => Some("interrupt"),
            Self::Clear => Some("clear"),
            Self::Exit => Some("exit"),
            Self::Suspend => Some("suspend"),
            Self::ThinkingCycle => Some("cycleThinkingLevel"),
            Self::ModelCycleForward => Some("cycleModelForward"),
            Self::ModelCycleBackward => Some("cycleModelBackward"),
            Self::ModelSelect => Some("selectModel"),
            Self::ToolsExpand => Some("expandTools"),
            Self::ThinkingToggle => Some("toggleThinking"),
            Self::ExternalEditor => Some("externalEditor"),
            Self::FollowUp => Some("followUp"),
            Self::Dequeue => Some("dequeue"),
            Self::PasteImage => Some("pasteImage"),
            Self::SessionNew => Some("newSession"),
            Self::SessionTree => Some("tree"),
            Self::SessionFork => Some("fork"),
            Self::SessionResume => Some("resume"),
            Self::EditorDeleteToLineEnd => Some("deleteToLineEnd"),
            Self::SessionToggleNamedFilter => Some("toggleSessionNamedFilter"),
            Self::SessionTogglePath => Some("toggleSessionPath"),
            Self::SessionToggleSort => Some("toggleSessionSort"),
            Self::SessionRename => Some("renameSession"),
            Self::SessionDelete => Some("deleteSession"),
            _ => None,
        }
    }

    pub(crate) const fn description(self) -> &'static str {
        match self {
            Self::Interrupt => "Cancel or abort",
            Self::Clear => "Clear editor (or interrupt/quit when empty)",
            Self::Exit => "Exit when editor is empty",
            Self::Suspend => "Suspend to background",
            Self::PauseRun => "Pause active run at safepoint",
            Self::BackgroundTask => "Move running task to background",
            Self::ThinkingCycle => "Cycle thinking level",
            Self::ThinkingSave => "Save thinking level for current model",
            Self::ModelCycleForward => "Cycle to next model",
            Self::ModelCycleBackward => "Cycle to previous model",
            Self::ModelSelect => "Open model selector",
            Self::ToolsExpand => "Toggle tool & summary output",
            Self::ThinkingToggle => "Toggle thinking blocks",
            Self::ExternalEditor => "Open external editor ($VISUAL/$EDITOR)",
            Self::CopyMessage => "Copy selection or last assistant message",
            Self::FollowUp => "Queue follow-up message",
            Self::Dequeue => "Restore queued messages to editor",
            Self::PasteImage => "Paste files on macOS, images, or text from clipboard",
            Self::SessionNew => "Start a new session",
            Self::SessionTree => "Open session tree",
            Self::SessionFork => "Fork current session",
            Self::SessionResume => "Resume a session",
            Self::EditorDeleteToLineEnd => "Delete to end of line",
            Self::AltScreenSearch => "Search transcript",
            Self::AltScreenSearchNext => "Next search match",
            Self::AltScreenSearchPrevious => "Previous search match",
            Self::AltScreenSearchClose => "Close transcript search",
            Self::AltScreenPreviousPrompt => "Jump to previous prompt",
            Self::AltScreenNextPrompt => "Jump to next prompt",
            Self::AltScreenBottom => "Jump to latest message",
            Self::ModelsSave => "Save model selection",
            Self::ModelsEnableAll => "Enable all models",
            Self::ModelsClearAll => "Clear all models",
            Self::ModelsToggleProvider => "Toggle all models for provider",
            Self::ModelsReorderUp => "Move model up in order",
            Self::ModelsReorderDown => "Move model down in order",
            Self::SessionToggleNamedFilter => "Toggle named session filter",
            Self::SessionTogglePath => "Toggle session path display",
            Self::SessionToggleSort => "Toggle session sort mode",
            Self::SessionRename => "Rename session",
            Self::SessionDelete => "Delete session",
        }
    }

    fn default_specs(self, platform: KeybindingPlatform) -> Vec<KeySpec> {
        let windows_kb = platform.use_windows_keybindings();
        match self {
            Self::Interrupt => vec![KeySpec::new(KeyCode::Esc, KeyModifiers::NONE)],
            Self::Clear => vec![KeySpec::ctrl('c')],
            Self::Exit => vec![KeySpec::ctrl('d')],
            Self::Suspend => {
                // Only native Windows lacks job-control SIGTSTP; WSL retains Ctrl+Z.
                if platform.is_windows {
                    Vec::new()
                } else {
                    vec![KeySpec::ctrl('z')]
                }
            }
            Self::PauseRun => vec![KeySpec::new(KeyCode::Pause, KeyModifiers::NONE)],
            Self::BackgroundTask => vec![KeySpec::ctrl('b')],
            Self::ThinkingCycle => vec![
                KeySpec::new(KeyCode::BackTab, KeyModifiers::SHIFT),
                KeySpec::new(KeyCode::BackTab, KeyModifiers::NONE),
                KeySpec::new(KeyCode::Tab, KeyModifiers::SHIFT),
            ],
            Self::ThinkingSave => vec![KeySpec::ctrl('s')],
            Self::ModelCycleForward => vec![KeySpec::ctrl('p')],
            Self::ModelCycleBackward => {
                if windows_kb {
                    vec![KeySpec::alt('p')]
                } else {
                    vec![
                        KeySpec::new(
                            KeyCode::Char('p'),
                            KeyModifiers::CONTROL | KeyModifiers::SHIFT,
                        ),
                        KeySpec::new(
                            KeyCode::Char('P'),
                            KeyModifiers::CONTROL | KeyModifiers::SHIFT,
                        ),
                    ]
                }
            }
            Self::ModelSelect => vec![KeySpec::ctrl('l')],
            Self::ToolsExpand => vec![KeySpec::ctrl('o')],
            Self::ThinkingToggle => vec![KeySpec::ctrl('t')],
            Self::ExternalEditor => vec![KeySpec::ctrl('g')],
            Self::CopyMessage => vec![KeySpec::ctrl('x')],
            Self::FollowUp => {
                if windows_kb {
                    vec![KeySpec::ctrl('q')]
                } else {
                    vec![KeySpec::new(KeyCode::Enter, KeyModifiers::ALT)]
                }
            }
            Self::Dequeue => {
                if windows_kb {
                    vec![KeySpec::alt('q')]
                } else {
                    vec![KeySpec::new(KeyCode::Up, KeyModifiers::ALT)]
                }
            }
            Self::PasteImage => {
                if windows_kb {
                    vec![KeySpec::alt('v'), KeySpec::ctrl('v')]
                } else {
                    vec![KeySpec::ctrl('v')]
                }
            }
            Self::SessionNew | Self::SessionTree | Self::SessionFork | Self::SessionResume => {
                Vec::new()
            }
            Self::EditorDeleteToLineEnd => vec![KeySpec::ctrl('k')],
            Self::AltScreenSearch => {
                if windows_kb {
                    vec![KeySpec::ctrl('f')]
                } else {
                    vec![
                        KeySpec::new(
                            KeyCode::Char('f'),
                            KeyModifiers::CONTROL | KeyModifiers::SHIFT,
                        ),
                        KeySpec::new(
                            KeyCode::Char('F'),
                            KeyModifiers::CONTROL | KeyModifiers::SHIFT,
                        ),
                    ]
                }
            }
            Self::AltScreenSearchNext => vec![
                KeySpec::new(KeyCode::Enter, KeyModifiers::NONE),
                KeySpec::ctrl('g'),
            ],
            Self::AltScreenSearchPrevious => vec![
                KeySpec::new(KeyCode::Enter, KeyModifiers::SHIFT),
                KeySpec::new(
                    KeyCode::Char('g'),
                    KeyModifiers::CONTROL | KeyModifiers::SHIFT,
                ),
            ],
            Self::AltScreenSearchClose => vec![KeySpec::new(KeyCode::Esc, KeyModifiers::NONE)],
            Self::AltScreenPreviousPrompt => {
                if windows_kb {
                    vec![KeySpec::new(KeyCode::Up, KeyModifiers::CONTROL)]
                } else {
                    vec![
                        KeySpec::new(KeyCode::Up, KeyModifiers::CONTROL | KeyModifiers::SHIFT),
                        KeySpec::new(KeyCode::Up, KeyModifiers::CONTROL),
                    ]
                }
            }
            Self::AltScreenNextPrompt => {
                if windows_kb {
                    vec![KeySpec::new(KeyCode::Down, KeyModifiers::CONTROL)]
                } else {
                    vec![
                        KeySpec::new(KeyCode::Down, KeyModifiers::CONTROL | KeyModifiers::SHIFT),
                        KeySpec::new(KeyCode::Down, KeyModifiers::CONTROL),
                    ]
                }
            }
            Self::AltScreenBottom => vec![KeySpec::new(KeyCode::End, KeyModifiers::CONTROL)],
            Self::ModelsSave => vec![KeySpec::ctrl('s')],
            Self::ModelsEnableAll => vec![KeySpec::ctrl('a')],
            Self::ModelsClearAll => vec![KeySpec::ctrl('x')],
            Self::ModelsToggleProvider => vec![KeySpec::ctrl('p')],
            Self::ModelsReorderUp => vec![KeySpec::new(KeyCode::Up, KeyModifiers::ALT)],
            Self::ModelsReorderDown => vec![KeySpec::new(KeyCode::Down, KeyModifiers::ALT)],
            Self::SessionToggleNamedFilter => vec![KeySpec::ctrl('n')],
            Self::SessionTogglePath => vec![KeySpec::ctrl('p')],
            Self::SessionToggleSort => vec![KeySpec::ctrl('s')],
            Self::SessionRename => vec![KeySpec::ctrl('r')],
            Self::SessionDelete => vec![KeySpec::ctrl('d')],
        }
    }
}

fn format_key_part(part: &str, platform: KeybindingPlatform, capitalize: bool) -> String {
    let display_part = if platform.is_macos && part.eq_ignore_ascii_case("alt") {
        "option"
    } else {
        part
    };
    if !capitalize {
        return display_part.to_string();
    }
    let mut chars = display_part.chars();
    match chars.next() {
        Some(first) => {
            let mut out = first.to_uppercase().to_string();
            out.push_str(chars.as_str());
            out
        }
        None => String::new(),
    }
}

/// Format a Pi key expression (`"alt+up"`, `"ctrl+p/shift+ctrl+p"`, `"alt+↑↓"`) for display,
/// matching `legacy/pi/packages/coding-agent/src/modes/interactive/components/keybinding-hints.ts`.
pub(crate) fn format_key_text(raw: &str, platform: KeybindingPlatform, capitalize: bool) -> String {
    raw.split('/')
        .map(|entry| {
            entry
                .split('+')
                .map(|part| format_key_part(part, platform, capitalize))
                .collect::<Vec<_>>()
                .join("+")
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct KeySpec {
    pub(crate) code: KeyCode,
    pub(crate) modifiers: KeyModifiers,
}

impl KeySpec {
    pub(crate) const fn new(code: KeyCode, modifiers: KeyModifiers) -> Self {
        Self { code, modifiers }
    }

    pub(crate) const fn ctrl(ch: char) -> Self {
        Self {
            code: KeyCode::Char(ch),
            modifiers: KeyModifiers::CONTROL,
        }
    }

    pub(crate) const fn alt(ch: char) -> Self {
        Self {
            code: KeyCode::Char(ch),
            modifiers: KeyModifiers::ALT,
        }
    }

    pub(crate) fn matches(self, event: KeyEvent) -> bool {
        let relevant_mask =
            KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SHIFT | KeyModifiers::SUPER;
        let event_mods = event.modifiers & relevant_mask;
        match (self.code, event.code) {
            (KeyCode::BackTab, KeyCode::BackTab) => {
                let without_shift = event_mods - KeyModifiers::SHIFT;
                without_shift == (self.modifiers - KeyModifiers::SHIFT)
            }
            (KeyCode::Char(expected), KeyCode::Char(actual)) => {
                if !expected.eq_ignore_ascii_case(&actual) {
                    return false;
                }
                if self.modifiers.contains(KeyModifiers::SHIFT) {
                    // Crossterm may report uppercase Char('P') with or without SHIFT when Kitty protocol is off
                    let ctrl_alt_match = (event_mods - KeyModifiers::SHIFT)
                        == (self.modifiers - KeyModifiers::SHIFT);
                    ctrl_alt_match
                        && (event_mods.contains(KeyModifiers::SHIFT) || actual.is_ascii_uppercase())
                } else {
                    event_mods == self.modifiers && !actual.is_ascii_uppercase()
                }
            }
            (expected, actual) => expected == actual && event_mods == self.modifiers,
        }
    }

    pub(crate) fn display_for(self, platform: KeybindingPlatform, capitalize: bool) -> String {
        let mut parts = Vec::new();
        if self.modifiers.contains(KeyModifiers::SHIFT) && !matches!(self.code, KeyCode::BackTab) {
            parts.push("shift".to_string());
        }
        if self.modifiers.contains(KeyModifiers::CONTROL) {
            parts.push("ctrl".to_string());
        }
        if self.modifiers.contains(KeyModifiers::ALT) {
            parts.push("alt".to_string());
        }
        if self.modifiers.contains(KeyModifiers::SUPER) {
            parts.push("cmd".to_string());
        }
        let key_str = match self.code {
            KeyCode::BackTab => {
                parts.insert(0, "shift".to_string());
                "tab".to_string()
            }
            KeyCode::Tab => "tab".to_string(),
            KeyCode::Enter => "enter".to_string(),
            KeyCode::Esc => "escape".to_string(),
            KeyCode::Backspace => "backspace".to_string(),
            KeyCode::Delete => "delete".to_string(),
            KeyCode::Up => "up".to_string(),
            KeyCode::Down => "down".to_string(),
            KeyCode::Left => "left".to_string(),
            KeyCode::Right => "right".to_string(),
            KeyCode::PageUp => "pageUp".to_string(),
            KeyCode::PageDown => "pageDown".to_string(),
            KeyCode::Home => "home".to_string(),
            KeyCode::End => "end".to_string(),
            KeyCode::Char(' ') => "space".to_string(),
            KeyCode::Char(c) => c.to_ascii_lowercase().to_string(),
            KeyCode::F(n) => format!("f{n}"),
            _ => "?".to_string(),
        };
        parts.push(key_str);
        format_key_text(&parts.join("+"), platform, capitalize)
    }

    pub(crate) fn display(self) -> String {
        self.display_for(KeybindingPlatform::current(), false)
    }
}

pub(crate) fn parse_key_id(raw: &str) -> Option<KeySpec> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        return None;
    }
    let segments = trimmed.split('+').collect::<Vec<_>>();
    let mut modifiers = KeyModifiers::NONE;
    for &modifier in &segments[..segments.len().saturating_sub(1)] {
        match modifier {
            "ctrl" | "control" => modifiers |= KeyModifiers::CONTROL,
            "alt" | "opt" | "option" | "meta" => modifiers |= KeyModifiers::ALT,
            "shift" => modifiers |= KeyModifiers::SHIFT,
            "cmd" | "super" | "win" => modifiers |= KeyModifiers::SUPER,
            _ => return None,
        }
    }
    let key_part = *segments.last()?;
    if key_part == "tab" && modifiers.contains(KeyModifiers::SHIFT) {
        return Some(KeySpec::new(KeyCode::BackTab, modifiers));
    }
    let code = match key_part {
        "esc" | "escape" => KeyCode::Esc,
        "enter" | "return" => KeyCode::Enter,
        "tab" => KeyCode::Tab,
        "space" => KeyCode::Char(' '),
        "backspace" => KeyCode::Backspace,
        "delete" => KeyCode::Delete,
        "up" => KeyCode::Up,
        "down" => KeyCode::Down,
        "left" => KeyCode::Left,
        "right" => KeyCode::Right,
        "pageup" => KeyCode::PageUp,
        "pagedown" => KeyCode::PageDown,
        "home" => KeyCode::Home,
        "end" => KeyCode::End,
        s if s.starts_with('f') && s.len() > 1 => {
            let num: u8 = s[1..].parse().ok()?;
            KeyCode::F(num)
        }
        s if s.chars().count() == 1 => KeyCode::Char(s.chars().next()?),
        _ => return None,
    };
    Some(KeySpec::new(code, modifiers))
}

#[derive(Clone, Debug)]
pub(crate) struct KeybindingsManager {
    platform: KeybindingPlatform,
    bindings: BTreeMap<AppAction, Vec<KeySpec>>,
    has_unmodified_char_binding: bool,
    fingerprint: u64,
}

impl Default for KeybindingsManager {
    fn default() -> Self {
        Self::for_platform(KeybindingPlatform::current())
    }
}

fn compute_has_unmodified_char_binding(bindings: &BTreeMap<AppAction, Vec<KeySpec>>) -> bool {
    bindings
        .iter()
        .filter(|(action, _)| action.is_global_composer_action())
        .flat_map(|(_, specs)| specs.iter())
        .any(|spec| {
            matches!(spec.code, KeyCode::Char(_))
                && (spec.modifiers - KeyModifiers::SHIFT).is_empty()
        })
}

fn compute_bindings_fingerprint(
    platform: KeybindingPlatform,
    bindings: &BTreeMap<AppAction, Vec<KeySpec>>,
) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    platform.hash(&mut hasher);
    for (&action, specs) in bindings {
        action.hash(&mut hasher);
        specs.len().hash(&mut hasher);
        for spec in specs {
            spec.display_for(platform, false).hash(&mut hasher);
        }
    }
    hasher.finish()
}

impl KeybindingsManager {
    pub(crate) fn for_platform(platform: KeybindingPlatform) -> Self {
        let mut bindings = BTreeMap::new();
        for &action in AppAction::ALL {
            bindings.insert(action, action.default_specs(platform));
        }
        let has_unmodified_char_binding = compute_has_unmodified_char_binding(&bindings);
        let fingerprint = compute_bindings_fingerprint(platform, &bindings);
        Self {
            platform,
            bindings,
            has_unmodified_char_binding,
            fingerprint,
        }
    }

    pub(crate) fn load(agent_dir: Option<&Path>) -> Self {
        Self::load_for_platform(agent_dir, KeybindingPlatform::current())
    }

    pub(crate) fn load_for_platform(
        agent_dir: Option<&Path>,
        platform: KeybindingPlatform,
    ) -> Self {
        let mut manager = Self::for_platform(platform);
        let Some(agent_dir) = agent_dir else {
            return manager;
        };
        let path = agent_dir.join("keybindings.json");
        let Ok(raw) = std::fs::read_to_string(path) else {
            return manager;
        };
        let content = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(content) else {
            return manager;
        };
        for &action in AppAction::ALL {
            let entry = map
                .get(action.id())
                .or_else(|| action.legacy_alias().and_then(|alias| map.get(alias)));
            let Some(entry) = entry else {
                continue;
            };
            match entry {
                Value::String(single) => {
                    if let Some(spec) = parse_key_id(single) {
                        manager.bindings.insert(action, vec![spec]);
                    }
                }
                Value::Array(items) => {
                    let parsed = items
                        .iter()
                        .filter_map(Value::as_str)
                        .filter_map(parse_key_id)
                        .collect::<Vec<_>>();
                    manager.bindings.insert(action, parsed);
                }
                Value::Null => {
                    manager.bindings.insert(action, Vec::new());
                }
                _ => {}
            }
        }
        manager.has_unmodified_char_binding =
            compute_has_unmodified_char_binding(&manager.bindings);
        manager.fingerprint = compute_bindings_fingerprint(manager.platform, &manager.bindings);
        manager
    }

    #[inline]
    pub(crate) const fn platform(&self) -> KeybindingPlatform {
        self.platform
    }

    #[inline]
    pub(crate) const fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    #[inline]
    pub(crate) fn has_unmodified_char_binding(&self) -> bool {
        self.has_unmodified_char_binding
    }

    pub(crate) fn matches(&self, key: KeyEvent, action: AppAction) -> bool {
        self.bindings
            .get(&action)
            .is_some_and(|specs| specs.iter().any(|spec| spec.matches(key)))
    }

    pub(crate) fn first_key_text(&self, action: AppAction) -> Option<String> {
        self.bindings
            .get(&action)
            .and_then(|specs| specs.first())
            .map(|spec| spec.display_for(self.platform, false))
    }

    pub(crate) fn first_key_display(&self, action: AppAction) -> Option<String> {
        self.bindings
            .get(&action)
            .and_then(|specs| specs.first())
            .map(|spec| spec.display_for(self.platform, true))
    }

    pub(crate) fn all_keys_text(&self, action: AppAction) -> Option<String> {
        let labels = self.deduped_labels(action, false);
        (!labels.is_empty()).then(|| labels.join("/"))
    }

    pub(crate) fn all_keys_display(&self, action: AppAction) -> Option<String> {
        let labels = self.deduped_labels(action, true);
        (!labels.is_empty()).then(|| labels.join("/"))
    }

    pub(crate) fn key_text(&self, action: AppAction) -> String {
        self.first_key_text(action)
            .unwrap_or_else(|| "unbound".to_string())
    }

    pub(crate) fn key_display(&self, action: AppAction) -> String {
        self.first_key_display(action).unwrap_or_default()
    }

    pub(crate) fn format_raw_key(&self, raw: &str) -> String {
        format_key_text(raw, self.platform, false)
    }

    /// Compact representation for paired up/down actions (e.g. `option+↑↓` on macOS, `alt+↑↓` on Linux/Windows).
    pub(crate) fn compact_up_down_hint(&self, up: AppAction, down: AppAction) -> Option<String> {
        let up_spec = self.bindings.get(&up).and_then(|specs| specs.first())?;
        let down_spec = self.bindings.get(&down).and_then(|specs| specs.first())?;
        if up_spec.code == KeyCode::Up
            && down_spec.code == KeyCode::Down
            && up_spec.modifiers == down_spec.modifiers
        {
            let prefix = up_spec.display_for(self.platform, false);
            if let Some(mods) = prefix.strip_suffix("+up") {
                return Some(format!("{mods}+↑↓"));
            }
            if prefix == "up" {
                return Some("↑↓".to_string());
            }
        }
        Some(format!(
            "{}/{}",
            up_spec.display_for(self.platform, false),
            down_spec.display_for(self.platform, false)
        ))
    }

    fn deduped_labels(&self, action: AppAction, capitalize: bool) -> Vec<String> {
        let mut labels = Vec::new();
        if let Some(specs) = self.bindings.get(&action) {
            for spec in specs {
                let d = spec.display_for(self.platform, capitalize);
                if !labels.contains(&d) {
                    labels.push(d);
                }
            }
        }
        labels
    }

    pub(crate) fn hotkey_rows(&self) -> Vec<(String, String)> {
        let mut rows = Vec::new();
        for &action in AppAction::HOTKEY_ACTIONS {
            let labels = self.deduped_labels(action, true);
            if labels.is_empty() {
                continue;
            }
            rows.push((labels.join(" / "), action.description().to_string()));
        }
        rows.push((
            "Ctrl+J / Shift+Enter".to_string(),
            "Insert newline".to_string(),
        ));
        rows.push((
            "PageUp / PageDown".to_string(),
            "Scroll transcript".to_string(),
        ));
        let copy_selection_keys = if self.platform.is_macos {
            "Cmd+C / Ctrl+Shift+C"
        } else {
            "Ctrl+Shift+C"
        };
        rows.push((
            copy_selection_keys.to_string(),
            "Copy screen selection".to_string(),
        ));
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_keybindings_match_legacy_pi_shortcuts() {
        let kb = KeybindingsManager::default();
        assert!(kb.matches(
            KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
            AppAction::ToolsExpand
        ));
        assert!(kb.matches(
            KeyEvent::new(KeyCode::Char('t'), KeyModifiers::CONTROL),
            AppAction::ThinkingToggle
        ));
        assert!(kb.matches(
            KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT),
            AppAction::ThinkingCycle
        ));
        assert!(kb.matches(
            KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL),
            AppAction::ModelCycleForward
        ));
        assert!(kb.matches(
            KeyEvent::new(
                KeyCode::Char('P'),
                KeyModifiers::CONTROL | KeyModifiers::SHIFT
            ),
            AppAction::ModelCycleBackward
        ));
        assert!(kb.matches(
            KeyEvent::new(KeyCode::Up, KeyModifiers::ALT),
            AppAction::Dequeue
        ));
        assert_eq!(kb.key_text(AppAction::ToolsExpand), "ctrl+o");
        if cfg!(target_os = "macos") {
            assert_eq!(kb.key_text(AppAction::Dequeue), "option+up");
            assert_eq!(kb.key_text(AppAction::FollowUp), "option+enter");
            assert_eq!(kb.key_text(AppAction::Interrupt), "escape");
            let rows = kb.hotkey_rows();
            assert!(
                rows.iter().any(|(keys, _)| keys == "Option+Up"),
                "expected Option+Up in macOS /hotkeys, got {rows:?}"
            );
            assert!(
                rows.iter().any(|(keys, _)| keys == "Option+Enter"),
                "expected Option+Enter in macOS /hotkeys, got {rows:?}"
            );
        }
    }

    #[test]
    fn keybindings_json_overrides_and_unbinds_actions() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("keybindings.json"),
            r#"{ "app.tools.expand": "ctrl+e", "app.suspend": [] }"#,
        )
        .unwrap();
        let kb = KeybindingsManager::load(Some(dir.path()));
        assert_eq!(kb.key_text(AppAction::ToolsExpand), "ctrl+e");
        assert!(kb.matches(
            KeyEvent::new(KeyCode::Char('e'), KeyModifiers::CONTROL),
            AppAction::ToolsExpand
        ));
        assert!(!kb.matches(
            KeyEvent::new(KeyCode::Char('z'), KeyModifiers::CONTROL),
            AppAction::Suspend
        ));
    }

    #[test]
    fn platform_matrix_covers_macos_linux_wsl_and_windows_defaults_and_formatting() {
        let macos = KeybindingsManager::for_platform(KeybindingPlatform {
            is_macos: true,
            is_windows: false,
            is_wsl: false,
        });
        assert_eq!(macos.key_text(AppAction::Dequeue), "option+up");
        assert_eq!(macos.key_display(AppAction::Dequeue), "Option+Up");
        assert_eq!(macos.key_text(AppAction::FollowUp), "option+enter");
        assert_eq!(macos.key_display(AppAction::FollowUp), "Option+Enter");
        assert_eq!(
            macos.compact_up_down_hint(AppAction::ModelsReorderUp, AppAction::ModelsReorderDown),
            Some("option+↑↓".to_string())
        );
        let mac_rows = macos.hotkey_rows();
        assert!(mac_rows.iter().any(|(k, _)| k == "Cmd+C / Ctrl+Shift+C"));
        assert!(mac_rows.iter().any(|(k, _)| k == "Shift+Ctrl+F"));

        let linux = KeybindingsManager::for_platform(KeybindingPlatform {
            is_macos: false,
            is_windows: false,
            is_wsl: false,
        });
        assert_eq!(linux.key_text(AppAction::Dequeue), "alt+up");
        assert_eq!(linux.key_display(AppAction::Dequeue), "Alt+Up");
        assert_eq!(linux.key_text(AppAction::FollowUp), "alt+enter");
        assert_eq!(
            linux.compact_up_down_hint(AppAction::ModelsReorderUp, AppAction::ModelsReorderDown),
            Some("alt+↑↓".to_string())
        );
        let linux_rows = linux.hotkey_rows();
        assert!(linux_rows.iter().any(|(k, _)| k == "Ctrl+Shift+C"));
        assert!(!linux_rows.iter().any(|(k, _)| k.contains("Cmd+C")));

        let wsl = KeybindingsManager::for_platform(KeybindingPlatform {
            is_macos: false,
            is_windows: false,
            is_wsl: true,
        });
        assert_eq!(wsl.key_text(AppAction::FollowUp), "ctrl+q");
        assert_eq!(wsl.key_display(AppAction::Dequeue), "Alt+Q");
        assert_eq!(wsl.key_text(AppAction::ModelCycleBackward), "alt+p");
        assert_eq!(
            wsl.all_keys_text(AppAction::PasteImage).as_deref(),
            Some("alt+v/ctrl+v")
        );
        assert_eq!(wsl.key_text(AppAction::AltScreenSearch), "ctrl+f");
        assert!(wsl.matches(
            KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL),
            AppAction::AltScreenSearch
        ));
        assert_eq!(
            wsl.first_key_text(AppAction::Suspend).as_deref(),
            Some("ctrl+z")
        );

        let windows = KeybindingsManager::for_platform(KeybindingPlatform {
            is_macos: false,
            is_windows: true,
            is_wsl: false,
        });
        assert_eq!(windows.key_text(AppAction::FollowUp), "ctrl+q");
        assert_eq!(windows.key_display(AppAction::Dequeue), "Alt+Q");
        assert_eq!(windows.key_text(AppAction::AltScreenSearch), "ctrl+f");
        assert_eq!(windows.first_key_text(AppAction::Suspend), None);
    }

    #[test]
    fn legacy_keybinding_aliases_load_when_canonical_key_is_absent() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("keybindings.json"),
            r#"{
                "dequeue": "ctrl+e",
                "followUp": "ctrl+y",
                "expandTools": "ctrl+u",
                "app.tools.expand": "ctrl+k"
            }"#,
        )
        .unwrap();
        let kb = KeybindingsManager::load_for_platform(
            Some(dir.path()),
            KeybindingPlatform {
                is_macos: true,
                is_windows: false,
                is_wsl: false,
            },
        );
        assert_eq!(kb.key_display(AppAction::Dequeue), "Ctrl+E");
        assert_eq!(kb.key_text(AppAction::FollowUp), "ctrl+y");
        // Canonical ID takes precedence over legacy alias.
        assert_eq!(kb.key_text(AppAction::ToolsExpand), "ctrl+k");
    }

    #[test]
    fn background_task_keybinding_defaults_customization_and_hotkeys() {
        for platform in [
            KeybindingPlatform {
                is_macos: true,
                is_windows: false,
                is_wsl: false,
            },
            KeybindingPlatform {
                is_macos: false,
                is_windows: false,
                is_wsl: false,
            },
            KeybindingPlatform {
                is_macos: false,
                is_windows: false,
                is_wsl: true,
            },
            KeybindingPlatform {
                is_macos: false,
                is_windows: true,
                is_wsl: false,
            },
        ] {
            let kb = KeybindingsManager::for_platform(platform);
            assert!(kb.matches(
                KeyEvent::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
                AppAction::BackgroundTask
            ));
            assert_eq!(kb.key_display(AppAction::BackgroundTask), "Ctrl+B");
            assert!(kb.hotkey_rows().iter().any(|(keys, desc)| {
                keys == "Ctrl+B" && desc == "Move running task to background"
            }));
        }

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("keybindings.json"),
            r#"{ "app.task.background": "ctrl+y" }"#,
        )
        .unwrap();
        let custom = KeybindingsManager::load(Some(dir.path()));
        assert!(custom.matches(
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::CONTROL),
            AppAction::BackgroundTask
        ));
        assert!(!custom.matches(
            KeyEvent::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
            AppAction::BackgroundTask
        ));
    }
}
