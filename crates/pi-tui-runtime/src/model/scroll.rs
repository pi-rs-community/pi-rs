//! Transcript scroll anchor state machine and viewport clamping.

const CLICK_EXPAND_MIN_REVEAL_ROWS: usize = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClickExpandAnchor {
    old_scroll: usize,
    clicked_line: usize,
    viewport_height: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TranscriptScrollAnchor {
    /// Pinned to the bottom of the transcript (`scroll_top == max_scroll`).
    FollowingEnd,
    /// Pinned to a specific top row offset (`0..=max_scroll`).
    Top {
        row: usize,
        /// Keep `FollowingEnd` disabled even when `row == max_scroll`
        /// (matches legacy `ScrollView.followSuppressedAtEnd`).
        suppress_follow_at_end: bool,
    },
    /// Scroll-up offset applied before the first layout measurement; resolved into
    /// `Top` as soon as `max_scroll` is known.
    PendingFromBottom(usize),
}

/// Fullscreen transcript scroll state matching Pi's `ScrollView` (`scrollTop` + `followingEnd`).
///
/// Once scrolled away from the bottom, the viewport stays anchored to its top row (`scroll_top`)
/// so streaming appends or expanding/collapsing content below never shift earlier history into
/// view. When `following_end` is true, layout growth tracks the new bottom automatically unless a
/// click-triggered expansion would push the clicked row off the top of the viewport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TranscriptScroll {
    anchor: TranscriptScrollAnchor,
    last_max_scroll: Option<usize>,
    click_expand_anchor: Option<ClickExpandAnchor>,
}

impl Default for TranscriptScroll {
    fn default() -> Self {
        Self::new()
    }
}

impl TranscriptScroll {
    pub const fn new() -> Self {
        Self {
            anchor: TranscriptScrollAnchor::FollowingEnd,
            last_max_scroll: None,
            click_expand_anchor: None,
        }
    }

    pub const fn last_max_scroll(self) -> Option<usize> {
        self.last_max_scroll
    }

    pub const fn is_following_end(self) -> bool {
        matches!(self.anchor, TranscriptScrollAnchor::FollowingEnd)
    }

    pub fn clear_layout_bounds(&mut self) {
        self.last_max_scroll = None;
    }

    pub fn resolve_scroll_top(self, max_scroll: usize) -> usize {
        match self.anchor {
            TranscriptScrollAnchor::FollowingEnd => max_scroll,
            TranscriptScrollAnchor::Top { row, .. } => row.min(max_scroll),
            TranscriptScrollAnchor::PendingFromBottom(from_bottom) => {
                max_scroll.saturating_sub(from_bottom.min(max_scroll))
            }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn offset_from_bottom(self) -> usize {
        match (self.anchor, self.last_max_scroll) {
            (TranscriptScrollAnchor::FollowingEnd, _) => 0,
            (TranscriptScrollAnchor::PendingFromBottom(off), None) => off,
            (TranscriptScrollAnchor::PendingFromBottom(off), Some(max)) => off.min(max),
            (TranscriptScrollAnchor::Top { row, .. }, Some(max)) => {
                max.saturating_sub(row.min(max))
            }
            (TranscriptScrollAnchor::Top { .. }, None) => 0,
        }
    }

    pub fn sync_layout(&mut self, max_scroll: usize) -> usize {
        self.last_max_scroll = Some(max_scroll);
        let click_anchor = self.click_expand_anchor.take();
        match self.anchor {
            TranscriptScrollAnchor::FollowingEnd => {
                if let Some(anchor) = click_anchor
                    && max_scroll > anchor.clicked_line
                {
                    let min_top_for_reveal = anchor
                        .clicked_line
                        .saturating_add(CLICK_EXPAND_MIN_REVEAL_ROWS)
                        .saturating_sub(anchor.viewport_height.saturating_sub(1));
                    let row = anchor
                        .old_scroll
                        .max(min_top_for_reveal)
                        .min(anchor.clicked_line)
                        .min(max_scroll);
                    self.anchor = if row >= max_scroll {
                        TranscriptScrollAnchor::FollowingEnd
                    } else {
                        TranscriptScrollAnchor::Top {
                            row,
                            suppress_follow_at_end: false,
                        }
                    };
                    return row;
                }
                max_scroll
            }
            TranscriptScrollAnchor::PendingFromBottom(from_bottom) => {
                let row = max_scroll.saturating_sub(from_bottom.min(max_scroll));
                if row >= max_scroll {
                    self.anchor = TranscriptScrollAnchor::FollowingEnd;
                } else {
                    self.anchor = TranscriptScrollAnchor::Top {
                        row,
                        suppress_follow_at_end: false,
                    };
                }
                row
            }
            TranscriptScrollAnchor::Top {
                row,
                mut suppress_follow_at_end,
            } => {
                let clamped = row.min(max_scroll);
                if clamped < max_scroll {
                    suppress_follow_at_end = false;
                }
                if clamped >= max_scroll && !suppress_follow_at_end {
                    self.anchor = TranscriptScrollAnchor::FollowingEnd;
                } else {
                    self.anchor = TranscriptScrollAnchor::Top {
                        row: clamped,
                        suppress_follow_at_end,
                    };
                }
                clamped
            }
        }
    }

    pub fn scroll_up(&mut self, lines: usize) -> bool {
        self.click_expand_anchor = None;
        if lines == 0 {
            return false;
        }
        if let Some(max_scroll) = self.last_max_scroll {
            let start = self.resolve_scroll_top(max_scroll);
            let next = start.saturating_sub(lines);
            let was_following = self.is_following_end();
            let next_following = next >= max_scroll;
            self.anchor = if next_following {
                TranscriptScrollAnchor::FollowingEnd
            } else {
                TranscriptScrollAnchor::Top {
                    row: next,
                    suppress_follow_at_end: false,
                }
            };
            next != start || next_following != was_following
        } else {
            let before = self.anchor;
            self.anchor = match self.anchor {
                TranscriptScrollAnchor::FollowingEnd => {
                    TranscriptScrollAnchor::PendingFromBottom(lines)
                }
                TranscriptScrollAnchor::PendingFromBottom(off) => {
                    TranscriptScrollAnchor::PendingFromBottom(off.saturating_add(lines))
                }
                TranscriptScrollAnchor::Top { row, .. } => TranscriptScrollAnchor::Top {
                    row: row.saturating_sub(lines),
                    suppress_follow_at_end: false,
                },
            };
            self.anchor != before
        }
    }

    pub fn scroll_down(&mut self, lines: usize) -> bool {
        self.click_expand_anchor = None;
        if lines == 0 {
            return false;
        }
        if let Some(max_scroll) = self.last_max_scroll {
            let start = self.resolve_scroll_top(max_scroll);
            let next = start.saturating_add(lines).min(max_scroll);
            let was_following = self.is_following_end();
            let next_following = next >= max_scroll;
            self.anchor = if next_following {
                TranscriptScrollAnchor::FollowingEnd
            } else {
                TranscriptScrollAnchor::Top {
                    row: next,
                    suppress_follow_at_end: false,
                }
            };
            next != start || next_following != was_following
        } else {
            let before = self.anchor;
            self.anchor = match self.anchor {
                TranscriptScrollAnchor::FollowingEnd => TranscriptScrollAnchor::FollowingEnd,
                TranscriptScrollAnchor::PendingFromBottom(off) => {
                    let next = off.saturating_sub(lines);
                    if next == 0 {
                        TranscriptScrollAnchor::FollowingEnd
                    } else {
                        TranscriptScrollAnchor::PendingFromBottom(next)
                    }
                }
                TranscriptScrollAnchor::Top { row, .. } => TranscriptScrollAnchor::Top {
                    row: row.saturating_add(lines),
                    suppress_follow_at_end: false,
                },
            };
            self.anchor != before
        }
    }

    pub fn scroll_to(
        &mut self,
        target_top: usize,
        max_scroll: usize,
        disable_follow: bool,
    ) -> bool {
        self.click_expand_anchor = None;
        self.last_max_scroll = Some(max_scroll);
        let before = self.anchor;
        let clamped = target_top.min(max_scroll);
        let suppress = disable_follow && clamped >= max_scroll;
        self.anchor = if !suppress && clamped >= max_scroll {
            TranscriptScrollAnchor::FollowingEnd
        } else {
            TranscriptScrollAnchor::Top {
                row: clamped,
                suppress_follow_at_end: suppress,
            }
        };
        self.anchor != before
    }

    pub fn scroll_to_end(&mut self) {
        self.click_expand_anchor = None;
        self.anchor = TranscriptScrollAnchor::FollowingEnd;
    }

    pub fn note_click_expand_anchor(
        &mut self,
        old_scroll: usize,
        clicked_line: usize,
        viewport_height: usize,
    ) {
        if self.is_following_end() {
            self.click_expand_anchor = Some(ClickExpandAnchor {
                old_scroll,
                clicked_line,
                viewport_height,
            });
        }
    }
}

impl super::state::App {
    pub fn transcript_scroll_max(&self) -> Option<usize> {
        self.viewport.transcript_scroll.get().last_max_scroll()
    }

    pub fn transcript_scroll_top(&self, max_scroll: usize) -> usize {
        self.viewport
            .transcript_scroll
            .get()
            .resolve_scroll_top(max_scroll)
    }

    pub fn sync_transcript_scroll(&self, max_scroll: usize) -> usize {
        let mut scroll = self.viewport.transcript_scroll.get();
        let top = scroll.sync_layout(max_scroll);
        self.viewport.transcript_scroll.set(scroll);
        top
    }

    pub fn clear_transcript_scroll_bounds(&self) {
        let mut scroll = self.viewport.transcript_scroll.get();
        scroll.clear_layout_bounds();
        self.viewport.transcript_scroll.set(scroll);
    }

    pub fn scroll_transcript_up(&mut self, lines: usize) -> bool {
        let mut scroll = self.viewport.transcript_scroll.get();
        let changed = scroll.scroll_up(lines);
        self.viewport.transcript_scroll.set(scroll);
        changed
    }

    pub fn scroll_transcript_down(&mut self, lines: usize) -> bool {
        let mut scroll = self.viewport.transcript_scroll.get();
        let changed = scroll.scroll_down(lines);
        self.viewport.transcript_scroll.set(scroll);
        changed
    }

    pub fn scroll_transcript_to(
        &mut self,
        target_top: usize,
        max_scroll: usize,
        disable_follow: bool,
    ) -> bool {
        let mut scroll = self.viewport.transcript_scroll.get();
        let changed = scroll.scroll_to(target_top, max_scroll, disable_follow);
        self.viewport.transcript_scroll.set(scroll);
        changed
    }

    pub fn scroll_transcript_to_end(&mut self) {
        let mut scroll = self.viewport.transcript_scroll.get();
        scroll.scroll_to_end();
        self.viewport.transcript_scroll.set(scroll);
    }

    pub fn note_transcript_click_anchor(
        &mut self,
        old_scroll: usize,
        clicked_line: usize,
        viewport_height: usize,
    ) {
        let mut scroll = self.viewport.transcript_scroll.get();
        scroll.note_click_expand_anchor(old_scroll, clicked_line, viewport_height);
        self.viewport.transcript_scroll.set(scroll);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn is_transcript_following_end(&self) -> bool {
        self.viewport.transcript_scroll.get().is_following_end()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn transcript_scroll_from_bottom(&self) -> usize {
        self.viewport.transcript_scroll.get().offset_from_bottom()
    }
}
