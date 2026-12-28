//! Input handling, keybinding actions, mouse/selection interaction, and plugin overlay dispatch.

mod actions;
mod keys;
mod mouse;

pub use crate::commands::router::{dispatch_picker_command, run_tui_command, submit_editor};
pub use actions::*;
pub use keys::*;
pub use mouse::*;
