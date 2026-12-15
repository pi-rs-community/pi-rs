//! Interactive bottom-pane modal views replacing the composer slot (`Model`, `Resume`, `Tree`,
//! `Fork`, `Settings`, `Theme`, `Thinking`, `Hotkeys`, `ScopedModels`, `Login`/`Logout`, `Trust`,
//! `LoginDialog`, and `PluginOverlay`).

mod filter;
mod input;
mod render;

pub(in crate::tui) use input::{
    activate_bottom_view_for_command, handle_bottom_pane_view_key, paste_into_bottom_pane_view,
};
pub(in crate::tui) use render::draw_bottom_pane_view;

use std::borrow::Cow;

use crate::tui::state::App;
use filter::{
    filtered_forks, filtered_hotkeys, filtered_login_providers, filtered_logout_providers,
    filtered_models, filtered_scoped_models, filtered_sessions, filtered_setting_rows,
    filtered_themes, flattened_tree_rows,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tui) enum BottomPaneView {
    Model,
    Thinking,
    Resume,
    Tree,
    Fork,
    Login,
    Logout,
    Settings,
    Theme,
    Hotkeys,
    ScopedModels,
    Trust,
    LoginDialog,
    PluginOverlay,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::tui) struct BottomPaneDescriptor {
    pub(in crate::tui) title: Cow<'static, str>,
    pub(in crate::tui) subtitle: &'static str,
    pub(in crate::tui) empty_message: &'static str,
    pub(in crate::tui) item_count: usize,
}

impl BottomPaneView {
    pub(in crate::tui) fn descriptor(self, app: &App) -> BottomPaneDescriptor {
        match self {
            Self::Model => BottomPaneDescriptor {
                title: Cow::Borrowed("Select Model"),
                subtitle: "Choose the model used for this session",
                empty_message: "  No matching models",
                item_count: filtered_models(app).len(),
            },
            Self::Thinking => BottomPaneDescriptor {
                title: Cow::Borrowed("Select Thinking Level"),
                subtitle: "Choose reasoning depth for this session",
                empty_message: "  No thinking levels available",
                item_count: app.thinking_choices().len(),
            },
            Self::Resume => BottomPaneDescriptor {
                title: Cow::Borrowed("Resume Session"),
                subtitle: "Choose a previous session to continue",
                empty_message: "  No matching sessions",
                item_count: filtered_sessions(app).len(),
            },
            Self::Tree => BottomPaneDescriptor {
                title: Cow::Borrowed("Session Tree"),
                subtitle: "Navigate branches, filter, fold, or label entries",
                empty_message: "  No matching entries",
                item_count: flattened_tree_rows(app).len(),
            },
            Self::Fork => BottomPaneDescriptor {
                title: Cow::Borrowed("Fork from Message"),
                subtitle: "Choose a user message to edit and continue from",
                empty_message: "  No user messages to fork from",
                item_count: filtered_forks(app).len(),
            },
            Self::Login => BottomPaneDescriptor {
                title: Cow::Borrowed("Select Provider to Login"),
                subtitle: "API keys and OAuth providers",
                empty_message: "  No login providers available",
                item_count: filtered_login_providers(app).len(),
            },
            Self::Logout => BottomPaneDescriptor {
                title: Cow::Borrowed("Select Provider to Logout"),
                subtitle: "Only credentials stored in auth.json are removed",
                empty_message: "  No stored credentials to remove",
                item_count: filtered_logout_providers(app).len(),
            },
            Self::Settings => BottomPaneDescriptor {
                title: Cow::Borrowed("Settings"),
                subtitle: "Saved to settings.json",
                empty_message: "  No matching settings",
                item_count: filtered_setting_rows(app).len(),
            },
            Self::Theme => BottomPaneDescriptor {
                title: Cow::Borrowed("Select Theme"),
                subtitle: "Preview color schemes live; Enter saves, Esc reverts",
                empty_message: "  No matching themes",
                item_count: filtered_themes(app).len(),
            },
            Self::Hotkeys => BottomPaneDescriptor {
                title: Cow::Borrowed("Keyboard Shortcuts"),
                subtitle: "Customize via ~/.pi/agent/keybindings.json",
                empty_message: "  No matching shortcuts",
                item_count: filtered_hotkeys(app).len(),
            },
            Self::ScopedModels => {
                let cycle_key = app
                    .host
                    .keybindings
                    .key_display(crate::tui::keybindings::AppAction::ModelCycleForward);
                let title = if cycle_key.is_empty() {
                    Cow::Borrowed("Scoped Models")
                } else {
                    Cow::Owned(format!("Scoped Models ({cycle_key} Cycling)"))
                };
                BottomPaneDescriptor {
                    title,
                    subtitle: "Enable, disable, or reorder models",
                    empty_message: "  No matching models",
                    item_count: filtered_scoped_models(app).len(),
                }
            }
            Self::Trust => BottomPaneDescriptor {
                title: Cow::Borrowed("Project trust"),
                subtitle: "Control project .pi settings, extensions, and skills",
                empty_message: "  No trust options",
                item_count: app
                    .modal
                    .trust_prompt
                    .as_ref()
                    .map_or(0, |prompt| prompt.options.len()),
            },
            Self::LoginDialog => BottomPaneDescriptor {
                title: Cow::Borrowed("Login"),
                subtitle: "Inline provider authentication",
                empty_message: "",
                item_count: 1,
            },
            Self::PluginOverlay => BottomPaneDescriptor {
                title: Cow::Borrowed("Plugin"),
                subtitle: "",
                empty_message: "",
                item_count: 1,
            },
        }
    }

    pub(in crate::tui) fn item_count(self, app: &App) -> usize {
        self.descriptor(app).item_count
    }

    pub(in crate::tui) fn desired_height(self, app: &App, root_height: u16) -> u16 {
        if self == Self::LoginDialog {
            return app
                .modal
                .login_dialog
                .as_ref()
                .map_or(8, |dialog| dialog.desired_height(root_height))
                .min(root_height);
        }
        if self == Self::PluginOverlay {
            let width = app.viewport.last_transcript_area.get().width.max(80);
            return app
                .host
                .plugin_overlay
                .as_ref()
                .map_or(0, |ov| ov.desired_height(width, root_height))
                .min(root_height);
        }
        let count = self.item_count(app);
        match self {
            Self::Tree => {
                let half = (root_height / 2).max(5);
                half.saturating_add(7).min(root_height)
            }
            Self::Resume => {
                let rows = u16::try_from(count.clamp(1, 10)).unwrap_or(10);
                rows.saturating_add(9).min(root_height)
            }
            Self::Trust => {
                let rows = u16::try_from(count.clamp(1, 6)).unwrap_or(4);
                rows.saturating_add(9).min(root_height)
            }
            Self::Settings => {
                let rows = u16::try_from(count.clamp(1, 10)).unwrap_or(10);
                rows.saturating_add(8).min(root_height)
            }
            Self::Model | Self::ScopedModels => {
                let rows = u16::try_from(count.clamp(1, 10)).unwrap_or(10);
                rows.saturating_add(8).min(root_height)
            }
            _ => {
                let rows = u16::try_from(count.clamp(1, 10)).unwrap_or(10);
                rows.saturating_add(6).min(root_height)
            }
        }
    }
}

pub(super) fn supports_search(view: BottomPaneView) -> bool {
    matches!(
        view,
        BottomPaneView::Model
            | BottomPaneView::Resume
            | BottomPaneView::Tree
            | BottomPaneView::Fork
            | BottomPaneView::Login
            | BottomPaneView::Logout
            | BottomPaneView::Settings
            | BottomPaneView::Theme
            | BottomPaneView::Hotkeys
            | BottomPaneView::ScopedModels
    )
}
