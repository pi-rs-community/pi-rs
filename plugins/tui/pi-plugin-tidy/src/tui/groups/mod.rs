//! Tool & thinking group collection, summaries, alignment, and 3-level Ratatui rendering.

mod collect;
mod render;

pub(crate) use collect::*;
pub(crate) use render::*;

pub(crate) const RUNNING_ROW_DELAY_MS: u64 = 1_000;
/// How long a thinking run counts as live after its latest token growth.
pub(crate) const THOUGHT_LIVE_MS: u64 = 1_500;
/// Minimum interval between sliding-tail preview updates while thinking streams.
pub(crate) const THOUGHT_TICK_MS: u64 = 300;

pub(super) const NAME_COLUMN_MIN: usize = 6;
pub(super) const NAME_COLUMN_MAX: usize = 14;
pub(super) const MIN_ARG_CELLS: usize = 12;
pub(super) const THOUGHT_PREVIEW_CELLS: usize = 56;
pub(super) const GUTTER_CELLS: usize = 2;
pub(super) const SPINNER_FRAMES: [&str; 4] = ["◐", "◓", "◑", "◒"];
pub(super) const ASCII_SPINNER_FRAMES: [&str; 4] = ["|", "/", "-", "\\"];
