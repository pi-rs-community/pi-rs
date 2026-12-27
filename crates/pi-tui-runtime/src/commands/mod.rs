//! Unified slash-command registry, completion engine, command router, and async session effects.

pub mod effects;
pub mod registry;
pub mod router;

pub use effects::*;
pub use registry::*;
pub use router::*;
