//! Input handling, keybinding actions, mouse/selection interaction, and plugin overlay dispatch.

mod actions;
mod keys;
mod mouse;

pub(in crate::tui) use crate::tui::commands::router::{
    dispatch_picker_command, run_tui_command, submit_editor,
};
pub(in crate::tui) use actions::*;
pub(in crate::tui) use keys::*;
pub(in crate::tui) use mouse::*;
