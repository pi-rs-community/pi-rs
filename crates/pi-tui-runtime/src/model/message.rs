//! Semantic application messages reduced into `App` state by the TUI model.

use crate::clipboard::ClipboardCopyCompleted;
use crate::ports::TrustPromptRequest;

use crate::slash_commands::EffectDone;
use crate::transcript::EditPreviewDone;

/// Messages reduced into application state by the TUI model.
///
/// The event loop translates transport-specific notifications into this enum;
/// rendering modules only observe the resulting `App` state.
pub enum AppMessage {
    EffectCompleted(EffectDone),
    EditPreviewCompleted(EditPreviewDone),
    ClipboardCopyCompleted(ClipboardCopyCompleted),
    TrustRequested(TrustPromptRequest),
    AnimationTick,
    Quit,
}
