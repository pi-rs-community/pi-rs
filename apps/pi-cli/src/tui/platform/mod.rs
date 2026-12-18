//! Low-level terminal, raw input decoding, clipboard, keybinding, and system-theme platform layer.

pub(in crate::tui) mod clipboard;
pub(in crate::tui) mod input;
pub(in crate::tui) mod keybindings;
pub(in crate::tui) mod program_protocol;
pub(in crate::tui) mod system_theme;
pub(in crate::tui) mod terminal;
