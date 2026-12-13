//! Domain-neutral zero-shell Dreaming sandboxes, three-phase Map-Reduce orchestrator, and
//! file-backed Three-Gate scheduler.

pub mod orchestrator;
pub mod sandbox;
pub mod scheduler;

pub use orchestrator::{DreamSessionHost, run_wiki_dream};
pub use sandbox::{
    ANALYZER_ALLOWED_TOOLS, build_analyzer_overlay, build_organizer_overlay,
    organizer_allowed_tools,
};
pub use scheduler::{
    LocalAutoDreamLease, LocalDreamState, evaluate_local_auto_dream_readiness,
    load_local_dream_state, record_local_dream_outcome, run_leased_local_auto_dream,
};
