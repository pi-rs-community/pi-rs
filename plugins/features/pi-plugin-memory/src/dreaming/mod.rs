//! Domain-neutral zero-shell Dreaming sandboxes, three-phase Map-Reduce orchestrator, and
//! unified [`DreamService`] + Three-Gate scheduler.

pub mod orchestrator;
pub mod sandbox;
pub mod service;

pub use orchestrator::{DreamSessionHost, run_wiki_dream};
pub use sandbox::{
    ANALYZER_ALLOWED_TOOLS, build_analyzer_overlay, build_organizer_overlay,
    organizer_allowed_tools,
};
pub use service::{
    ActiveSessionsProvider, AutoDreamGate, DREAM_SCAN_THROTTLE_MS, DreamExecutionHint,
    DreamHostFactory, DreamOutcomeEvent, DreamOutcomeObserver, DreamRunOutcome, DreamService,
    DreamState, DreamStatusSnapshot, DreamingConfigProvider, StaticDreamHostFactory,
    WikiStoreProvider, load_dream_state, save_dream_state,
};
