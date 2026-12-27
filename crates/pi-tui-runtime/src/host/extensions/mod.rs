//! Interactive plugin presentation as one deep module.
//!
//! `bridge` admits generation-scoped documents, `surface` owns semantic state and rendering,
//! `host` executes physical effects, and `startup` keeps the same frontend alive before a session
//! has finished activating. Callers should use this facade instead of depending on those pieces.

mod bridge;
mod graphics;
pub mod host;
mod startup;
mod surface;
mod transcript;

pub use bridge::{PluginUiService, SurfaceReceiver};
pub use startup::during_startup;
pub use surface::{Effect, ExtensionSurface};
pub use transcript::snapshot as transcript_snapshot;
