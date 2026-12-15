//! Pure Ratatui presentation, layout, diffing, theming, and modal widget rendering.

pub(in crate::tui) mod bottom_pane;
pub(in crate::tui) mod components;
pub(in crate::tui) mod diff;
pub(in crate::tui) mod footer;
pub(in crate::tui) mod layout_cache;
pub(in crate::tui) mod login_dialog;
pub(in crate::tui) mod pi_logo;
pub(crate) mod presentation;
pub(crate) mod settings_view;
pub(in crate::tui) mod text_selection;
pub(crate) mod theme;
pub(crate) mod tool_renderers;
pub(in crate::tui) mod view;
