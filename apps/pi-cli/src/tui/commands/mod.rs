//! Unified slash-command registry, completion engine, command router, and async session effects.

pub(in crate::tui) mod effects;
pub(in crate::tui) mod registry;
pub(in crate::tui) mod router;

pub(in crate::tui) use effects::*;
pub(in crate::tui) use registry::*;
pub(in crate::tui) use router::*;
