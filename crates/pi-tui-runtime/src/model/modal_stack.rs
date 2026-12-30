//! Stacked bottom-pane modal frames, selector filters, and auth/trust prompts.

use std::cell::RefCell;
use std::collections::HashSet;
use std::path::PathBuf;

use pi_core::ThinkingLevel;

use crate::bottom_pane::BottomPaneView;
use crate::components::SelectionList;
use crate::ports::{
    TrustOption as ProjectTrustOption, TrustPromptRequest as ProjectTrustPromptRequest,
};
use crate::settings_view;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthOperation {
    Login,
    Logout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthRequest {
    pub operation: AuthOperation,
    pub provider: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CtrlCAction {
    ClearComposer,
    Interrupt,
    Quit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThinkingChoice {
    pub level: ThinkingLevel,
    pub description: &'static str,
}

pub const THINKING_CHOICES: [ThinkingChoice; 7] = [
    ThinkingChoice {
        level: ThinkingLevel::Off,
        description: "No reasoning",
    },
    ThinkingChoice {
        level: ThinkingLevel::Minimal,
        description: "Very brief reasoning (~1k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::Low,
        description: "Light reasoning (~2k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::Medium,
        description: "Moderate reasoning (~8k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::High,
        description: "Deep reasoning (~16k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::XHigh,
        description: "Extra-high reasoning (~32k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::Max,
        description: "Maximum reasoning",
    },
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResumeSortMode {
    #[default]
    Threaded,
    Recent,
    Fuzzy,
}

impl ResumeSortMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Threaded => "Threaded",
            Self::Recent => "Recent",
            Self::Fuzzy => "Fuzzy",
        }
    }

    pub fn next(self) -> Self {
        match self {
            Self::Threaded => Self::Recent,
            Self::Recent => Self::Fuzzy,
            Self::Fuzzy => Self::Threaded,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct SelectorState {
    pub query: String,
    pub model_scope_all: bool,
    pub resume_all_folders: bool,
    pub resume_named_only: bool,
    pub resume_sort: ResumeSortMode,
    pub resume_show_path: bool,
    pub resume_confirm_delete: Option<PathBuf>,
    pub resume_renaming: Option<(PathBuf, String)>,
    pub tree_filter: pi_settings::TreeFilterModeSetting,
    pub tree_folded: HashSet<String>,
    pub tree_h_scroll: usize,
    pub tree_editing_label: Option<(String, String)>,
}

impl SelectorState {
    pub fn reset_transient(&mut self) {
        self.query.clear();
        self.resume_confirm_delete = None;
        self.resume_renaming = None;
        self.tree_editing_label = None;
        self.tree_h_scroll = 0;
    }

    fn copy_persistent_prefs_from(&mut self, other: &Self) {
        self.model_scope_all = other.model_scope_all;
        self.resume_all_folders = other.resume_all_folders;
        self.resume_named_only = other.resume_named_only;
        self.resume_sort = other.resume_sort;
        self.resume_show_path = other.resume_show_path;
        self.tree_filter = other.tree_filter;
        self.tree_folded = other.tree_folded.clone();
    }
}

/// One pushed modal frame on [`ModalStack`], preserving its own selection/scroll and filter query
/// independently when nested modals (for example `Settings -> Theme`) are pushed and popped.
pub struct ModalFrame {
    pub view: BottomPaneView,
    pub selection: RefCell<SelectionList>,
    pub selector: SelectorState,
}

/// Stacked bottom-pane modal state plus trust/auth dialogs.
#[derive(Default)]
pub struct ModalStack {
    frames: Vec<ModalFrame>,
    default_selector: SelectorState,
    fallback_selection: RefCell<SelectionList>,
    pub scoped_models_picker: settings_view::ScopedModelsPicker,
    pub trust_prompt: Option<TrustPromptState>,
    pub pending_auth: Option<AuthRequest>,
    pub login_dialog: Option<crate::login_dialog::LoginDialogState>,
    pub theme_preview_backup: Option<String>,
}

impl ModalStack {
    pub fn active_view(&self) -> Option<BottomPaneView> {
        self.frames.last().map(|frame| frame.view)
    }

    pub fn push(&mut self, view: BottomPaneView) {
        let mut selector = self.default_selector.clone();
        selector.reset_transient();
        self.frames.push(ModalFrame {
            view,
            selection: RefCell::new(SelectionList::default()),
            selector,
        });
    }

    pub fn pop(&mut self) -> Option<BottomPaneView> {
        let frame = self.frames.pop()?;
        self.default_selector
            .copy_persistent_prefs_from(&frame.selector);
        Some(frame.view)
    }

    pub fn selection(&self) -> &RefCell<SelectionList> {
        self.frames
            .last()
            .map_or(&self.fallback_selection, |frame| &frame.selection)
    }

    pub fn selection_mut(&mut self) -> &mut SelectionList {
        self.frames.last_mut().map_or_else(
            || self.fallback_selection.get_mut(),
            |frame| frame.selection.get_mut(),
        )
    }

    pub fn selector(&self) -> &SelectorState {
        self.frames
            .last()
            .map_or(&self.default_selector, |frame| &frame.selector)
    }

    pub fn selector_mut(&mut self) -> &mut SelectorState {
        self.frames
            .last_mut()
            .map_or(&mut self.default_selector, |frame| &mut frame.selector)
    }
}

pub struct TrustPromptState {
    pub cwd: PathBuf,
    pub options: Vec<ProjectTrustOption>,
    pub selected: usize,
    pub response: Option<tokio::sync::oneshot::Sender<Option<usize>>>,
}

impl From<ProjectTrustPromptRequest> for TrustPromptState {
    fn from(request: ProjectTrustPromptRequest) -> Self {
        Self {
            cwd: request.cwd,
            options: request.options,
            selected: 0,
            response: Some(request.response),
        }
    }
}

impl super::state::App {
    pub fn active_bottom_view(&self) -> Option<BottomPaneView> {
        self.modal.active_view()
    }

    pub fn thinking_choices(&self) -> Vec<ThinkingChoice> {
        let Some(model) = self.session.model_specs.iter().find(|model| {
            model.provider.as_str() == self.session.provider
                && model.id.as_str() == self.session.model
        }) else {
            return THINKING_CHOICES.to_vec();
        };
        if !model.reasoning {
            return vec![THINKING_CHOICES[0]];
        }
        THINKING_CHOICES
            .iter()
            .copied()
            .filter(|choice| model.supports_thinking_level(choice.level))
            .collect()
    }

    pub fn push_bottom_view(&mut self, view: BottomPaneView) {
        self.modal.push(view);
    }

    pub fn pop_bottom_view(&mut self) {
        self.modal.pop();
    }
}
