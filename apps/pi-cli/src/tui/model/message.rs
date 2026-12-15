//! Semantic application messages reduced into `App` state by the TUI model.

use pi_coding::ProjectTrustPromptRequest;
use pi_session::{AgentSessionEvent, AgentSessionSnapshot};

use crate::tui::slash_commands::EffectDone;
use crate::tui::transcript::EditPreviewDone;

/// Messages reduced into application state by the TUI model.
///
/// The event loop translates transport-specific notifications into this enum;
/// rendering modules only observe the resulting `App` state.
pub(in crate::tui) enum AppMessage {
    SessionEvent {
        event: Box<AgentSessionEvent>,
        snapshot: Box<AgentSessionSnapshot>,
    },
    EffectCompleted(EffectDone),
    EditPreviewCompleted(EditPreviewDone),
    TrustRequested(ProjectTrustPromptRequest),
    AnimationTick,
    Quit,
}
