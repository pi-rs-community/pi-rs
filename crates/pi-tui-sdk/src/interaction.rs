//! Terminal-agnostic interaction, hit-testing, copy filter, region widget, and overlay contracts.
//!
//! Never depends on `crossterm` or any OS terminal backend; `apps/pi-cli` translates raw
//! terminal events into these types.

use std::panic::{AssertUnwindSafe, catch_unwind};

use ratatui_core::buffer::Buffer;
use ratatui_core::layout::Rect;
use ratatui_core::style::Modifier;
use tokio::sync::oneshot;

use crate::{NoticeLevel, PluginId};

use super::ThemeToken;

pub use crate::{
    UiMouseButton as TuiMouseButton, UiMouseEvent as TuiMouseEvent,
    UiMouseEventKind as TuiMouseEventKind,
};

/// Terminal-agnostic modifier flags for [`TuiKeyEvent`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct TuiKeyModifiers {
    pub shift: bool,
    pub ctrl: bool,
    pub alt: bool,
}

impl TuiKeyModifiers {
    pub const NONE: Self = Self {
        shift: false,
        ctrl: false,
        alt: false,
    };
    pub const SHIFT: Self = Self {
        shift: true,
        ctrl: false,
        alt: false,
    };
    pub const CTRL: Self = Self {
        shift: false,
        ctrl: true,
        alt: false,
    };
    pub const ALT: Self = Self {
        shift: false,
        ctrl: false,
        alt: true,
    };

    pub const fn is_empty(self) -> bool {
        !self.shift && !self.ctrl && !self.alt
    }
}

/// Terminal-agnostic key codes delivered to [`TuiOverlay::handle_key`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TuiKeyCode {
    Char(char),
    Enter,
    Esc,
    Backspace,
    Delete,
    Tab,
    BackTab,
    Up,
    Down,
    Left,
    Right,
    Home,
    End,
    PageUp,
    PageDown,
    F(u8),
}

/// Terminal-agnostic keyboard input event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TuiKeyEvent {
    pub code: TuiKeyCode,
    pub modifiers: TuiKeyModifiers,
}

impl TuiKeyEvent {
    pub const fn new(code: TuiKeyCode, modifiers: TuiKeyModifiers) -> Self {
        Self { code, modifiers }
    }

    pub const fn plain(code: TuiKeyCode) -> Self {
        Self::new(code, TuiKeyModifiers::NONE)
    }

    pub const fn ctrl(c: char) -> Self {
        Self::new(TuiKeyCode::Char(c), TuiKeyModifiers::CTRL)
    }
}

/// Cursor shape requested when hovering a [`TuiSpot`] (maps to OSC 22 in supporting terminals).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum TuiCursor {
    #[default]
    Default,
    Pointer,
}

/// Hover background highlight mode when hovering a [`TuiSpot`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum TuiHoverBand {
    #[default]
    None,
    /// Highlight only `col_start..col_end` on the hovered line.
    SpanRange,
    /// Highlight the full viewport width on the hovered line with `SelectedBg`.
    FullLine,
}

/// Stable identity of a [`TuiSpot`] for hover comparison across renders.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TuiSpotKey {
    pub owner: PluginId,
    pub action_id: String,
    pub payload: String,
}

/// Declarative hover visual transform applied at draw time by the host TUI without invalidating
/// the transcript layout cache.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TuiSpotHover {
    pub band: TuiHoverBand,
    /// Optional foreground theme token applied across the hovered spot range.
    pub fg: Option<ThemeToken>,
    /// Skip applying `fg` / `add_modifiers` to cells whose current foreground already matches this
    /// token (for example keeping a transient `Success` confirmation tint intact).
    pub skip_fg_if: Option<ThemeToken>,
    /// Additional modifiers (e.g. `Modifier::BOLD`) applied across the hovered spot range.
    pub add_modifiers: Modifier,
    /// Optional first-match glyph substitutions on the hovered line (e.g. `("▸", "▶")`).
    pub glyph_swaps: Vec<(String, String)>,
}

impl TuiSpotHover {
    pub const fn band(band: TuiHoverBand) -> Self {
        Self {
            band,
            fg: None,
            skip_fg_if: None,
            add_modifiers: Modifier::empty(),
            glyph_swaps: Vec::new(),
        }
    }

    pub const fn with_fg(mut self, fg: ThemeToken) -> Self {
        self.fg = Some(fg);
        self
    }

    pub const fn skip_fg_if(mut self, token: ThemeToken) -> Self {
        self.skip_fg_if = Some(token);
        self
    }

    pub const fn with_modifiers(mut self, modifiers: Modifier) -> Self {
        self.add_modifiers = modifiers;
        self
    }

    pub fn with_glyph_swap(mut self, from: impl Into<String>, to: impl Into<String>) -> Self {
        self.glyph_swaps.push((from.into(), to.into()));
        self
    }
}

/// Clickable / hoverable region recorded on a [`super::RenderedView`] or [`super::RenderedBlock`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TuiSpot {
    /// Block-local 0-based line index.
    pub line: usize,
    /// Inclusive display column (0-based from left of transcript viewport).
    pub col_start: usize,
    /// Exclusive display column.
    pub col_end: usize,
    /// Owning plugin identity used to route click events.
    pub owner: PluginId,
    /// Plugin-defined action identifier (e.g. `"copy_chip"`, `"turn_header"`).
    pub action_id: String,
    /// Opaque plugin-defined payload (e.g. turn key, group key, text to copy).
    pub payload: String,
    /// Pointer cursor shape on hover.
    pub cursor: TuiCursor,
    /// Declarative draw-time hover highlight & glyph transform.
    pub hover: TuiSpotHover,
}

impl TuiSpot {
    pub fn key(&self) -> TuiSpotKey {
        TuiSpotKey {
            owner: self.owner.clone(),
            action_id: self.action_id.clone(),
            payload: self.payload.clone(),
        }
    }
}

/// Interactive mouse-wheel scrollable viewport region recorded on a [`super::RenderedView`] or
/// [`super::RenderedBlock`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TuiScrollRegion {
    /// Stable host-scroll-state key (e.g. transcript entry index).
    pub key: u64,
    /// Block-local 0-based inclusive start row of the scrollable viewport.
    pub line_start: usize,
    /// Block-local 0-based exclusive end row of the scrollable viewport.
    pub line_end: usize,
    /// Inclusive display column covered by the scrollable viewport.
    pub col_start: usize,
    /// Exclusive display column covered by the scrollable viewport.
    pub col_end: usize,
    /// Total unclamped body lines before slicing.
    pub total_lines: usize,
    /// Current clamped top line offset within `0..=total_lines.saturating_sub(visible)`.
    pub offset: usize,
}

impl TuiScrollRegion {
    /// Shifts this region's row and column bounds by `(row_offset, col_offset)`.
    pub fn shifted(&self, row_offset: usize, col_offset: usize) -> Self {
        Self {
            key: self.key,
            line_start: self.line_start.saturating_add(row_offset),
            line_end: self.line_end.saturating_add(row_offset),
            col_start: self.col_start.saturating_add(col_offset),
            col_end: self.col_end.saturating_add(col_offset),
            total_lines: self.total_lines,
            offset: self.offset,
        }
    }
}

/// Metadata returned when a [`super::RenderedView`] exceeded its maximum visible height and was
/// sliced into a scrollable viewport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrollClipMeta {
    pub total_lines: usize,
    pub visible_lines: usize,
    pub offset: usize,
}

impl ScrollClipMeta {
    /// Compact 1-based inclusive range label (e.g. `"12–35 / 180 ↕"` or ASCII `"12-35 / 180 ^v"`).
    pub fn range_label(&self, ascii: bool) -> String {
        let start = self.offset.saturating_add(1).min(self.total_lines);
        let end = self
            .offset
            .saturating_add(self.visible_lines)
            .min(self.total_lines);
        if ascii {
            format!("{start}-{end} / {} ^v", self.total_lines)
        } else {
            format!("{start}–{end} / {} ↕", self.total_lines)
        }
    }
}

/// Output of [`super::TuiHost::clip_scrollable_view`] or
/// [`super::chrome::clip_scrollable_view_with_offset`].
#[derive(Debug, Clone)]
pub struct ScrollClippedView {
    pub view: super::RenderedView,
    pub meta: Option<ScrollClipMeta>,
}

/// Pointer interaction delivered to [`super::TranscriptMiddleware::on_spot_event`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TuiSpotEvent {
    Click,
}

/// Host side effects returned by [`super::TranscriptMiddleware`], [`TuiRegionWidget`],
/// [`TuiOverlay`], or drained after [`super::TuiLifecycleEvent`] handling.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum TuiEffect {
    #[default]
    None,
    /// Event was handled (redraw if middleware revision advanced).
    Handled,
    /// Copy text to the OS/OSC 52 clipboard and optionally display a transient notice.
    CopyToClipboard {
        text: String,
        notice: Option<String>,
    },
    /// Toggle expansion state of a single transcript item by index.
    ToggleItem { transcript_index: usize },
    /// Reset a scrollable viewport's stored offset back to `0`.
    ResetScroll { key: u64 },
    /// Append a Pi v4 custom session entry (`custom_type`, JSON `data`).
    PersistCustomEntry {
        custom_type: String,
        data: serde_json::Value,
    },
    /// Trigger an in-place runtime generation reload (`/reload`).
    RequestReload,
    /// Show a transient status notice in the host UI.
    Notify { message: String, level: NoticeLevel },
    /// Open an `http://` or `https://` URL in the user's browser.
    OpenUrl(String),
    /// Submit a slash command (for example `"/starline settings"`) through the active session loop.
    RunCommand(String),
    /// Schedule a lightweight follow-up repaint after `delay_ms` milliseconds.
    RequestRepaintAfterMs(u64),
    /// Execute a sequence of effects in order.
    Batch(Vec<TuiEffect>),
}

impl TuiEffect {
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    pub fn batch(effects: Vec<Self>) -> Self {
        let mut flat = Vec::new();
        for effect in effects {
            match effect {
                Self::None => {}
                Self::Batch(inner) => flat.extend(inner),
                other => flat.push(other),
            }
        }
        match flat.len() {
            0 => Self::None,
            1 => flat.pop().unwrap_or(Self::None),
            _ => Self::Batch(flat),
        }
    }
}

/// Screen-space selection range passed to [`TuiCopyFilter::filter_copy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TuiCopyRange {
    pub start_row: usize,
    pub start_col: usize,
    pub end_row: usize,
    pub end_col: usize,
}

/// Post-processes copied terminal selection text (e.g. stripping box borders/rails).
pub trait TuiCopyFilter: Send + Sync {
    fn filter_copy(&self, text: &str, screen_rows: &[&str], range: TuiCopyRange) -> Option<String>;
}

/// Host layout region where a [`TuiRegionWidget`] renders directly into Ratatui's [`Buffer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TuiRegionPlacement {
    Header,
    AboveEditor,
    BelowEditor,
    Footer,
}

/// Persistent widget mounted into a host layout region and rendered directly into `&mut Buffer`.
pub trait TuiRegionWidget: Send + Sync {
    fn id(&self) -> &str;
    fn placement(&self) -> TuiRegionPlacement;
    /// Higher priority regions appear closer to the transcript/editor boundary.
    fn priority(&self) -> i32 {
        0
    }
    fn desired_height(
        &self,
        width: u16,
        env: &super::TuiLayoutEnv<'_>,
        host: &dyn super::TuiHost,
    ) -> u16;
    fn render(
        &self,
        area: Rect,
        buf: &mut Buffer,
        env: &super::TuiLayoutEnv<'_>,
        host: &dyn super::TuiHost,
    );
    /// Pointer cursor shape when hovering `(col, row)` inside `area` (screen coordinates).
    fn hover_cursor(
        &self,
        _col: u16,
        _row: u16,
        _area: Rect,
        _env: &super::TuiLayoutEnv<'_>,
        _host: &dyn super::TuiHost,
    ) -> TuiCursor {
        TuiCursor::Default
    }
    /// Handles a mouse event targeting this region's painted `area`.
    fn handle_mouse(
        &self,
        _mouse: TuiMouseEvent,
        _area: Rect,
        _env: &super::TuiLayoutEnv<'_>,
        _host: &dyn super::TuiHost,
    ) -> TuiEffect {
        TuiEffect::None
    }
    /// Monotonic revision bumped whenever region state changes (independent of transcript cache).
    fn revision(&self) -> u64 {
        0
    }
    /// Observes session/agent lifecycle events without registering a [`super::TranscriptMiddleware`].
    fn on_tui_event(&self, _event: super::TuiLifecycleEvent<'_>, _now_ms: i64) {}
    /// Drains any queued host effects produced during [`Self::on_tui_event`].
    fn drain_effects(&self) -> Vec<TuiEffect> {
        Vec::new()
    }
}

/// Contributes an optional short right-aligned hint to the native composer's top border.
pub trait TuiEditorHint: Send + Sync {
    fn id(&self) -> &str;
    fn hint(&self, env: &super::TuiLayoutEnv<'_>, host: &dyn super::TuiHost) -> Option<String>;
}

/// Outside-click dismissal policy for [`TuiOverlayPlacement::Popover`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PopoverOutsideClick {
    /// Dismiss the popover and consume the triggering click without forwarding it.
    #[default]
    DismissAndConsume,
    /// Dismiss the popover and forward the click to underlying regions ONLY when it lands
    /// outside `anchor_rect` (prevents toggling the same trigger back open on dismiss).
    DismissAndPassthroughExcept(Rect),
    /// Leave the popover open on outside clicks.
    Ignore,
}

/// Host placement strategy for a [`TuiOverlay`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TuiOverlayPlacement {
    /// Replaces the composer area in the bottom pane (default).
    #[default]
    BottomPane,
    /// Floating popover anchored above `(anchor_x, anchor_y)` in screen coordinates.
    Popover {
        anchor_x: u16,
        anchor_y: u16,
        max_width: u16,
        max_height: u16,
        outside_click: PopoverOutsideClick,
    },
}

/// Outcome of handling one key, paste, or mouse event inside a [`TuiOverlay`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TuiOverlayUpdate<O> {
    Ignored,
    Handled,
    Complete(O),
    CompleteWithEffect(O, TuiEffect),
    Cancel,
    CancelWithEffect(TuiEffect),
    Effect(TuiEffect),
}

/// Interactive bottom-pane / modal Ratatui overlay launched asynchronously via [`super::TuiOverlayLauncher`].
pub trait TuiOverlay: Send + 'static {
    type Output: Send + 'static;

    fn title(&self) -> &str;
    fn placement(&self) -> TuiOverlayPlacement {
        TuiOverlayPlacement::BottomPane
    }
    fn desired_height(&self, width: u16, max_height: u16) -> u16;
    fn render(&self, area: Rect, buf: &mut Buffer, host: &dyn super::TuiHost);
    fn handle_key(&mut self, key: TuiKeyEvent, area: Rect) -> TuiOverlayUpdate<Self::Output>;
    fn handle_paste(&mut self, _text: &str) -> TuiOverlayUpdate<Self::Output> {
        TuiOverlayUpdate::Ignored
    }
    fn handle_mouse(
        &mut self,
        _mouse: TuiMouseEvent,
        _area: Rect,
    ) -> TuiOverlayUpdate<Self::Output> {
        TuiOverlayUpdate::Ignored
    }
    /// Pointer cursor shape when hovering inside `area`.
    fn hover_cursor(&self, _mouse: TuiMouseEvent, _area: Rect) -> TuiCursor {
        TuiCursor::Default
    }
    /// Invoked if the host cancels or drops the overlay before `Complete`.
    fn on_cancel(&mut self) {}
}

/// Object-safe update outcome for [`ErasedTuiOverlay`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErasedOverlayUpdate {
    Ignored,
    Handled,
    Closed { effect: TuiEffect },
    Effect(TuiEffect),
}

/// Type-erased [`TuiOverlay`] held by the host's generic overlay slot.
pub trait ErasedTuiOverlay: Send {
    fn title(&self) -> &str;
    fn placement(&self) -> TuiOverlayPlacement;
    fn desired_height(&self, width: u16, max_height: u16) -> u16;
    fn render(&self, area: Rect, buf: &mut Buffer, host: &dyn super::TuiHost);
    fn handle_key(&mut self, key: TuiKeyEvent, area: Rect) -> ErasedOverlayUpdate;
    fn handle_paste(&mut self, text: &str) -> ErasedOverlayUpdate;
    fn handle_mouse(&mut self, mouse: TuiMouseEvent, area: Rect) -> ErasedOverlayUpdate;
    fn hover_cursor(&self, mouse: TuiMouseEvent, area: Rect) -> TuiCursor;
    fn cancel(&mut self);
}

struct TypedOverlayAdapter<O: TuiOverlay> {
    overlay: O,
    tx: Option<oneshot::Sender<Option<O::Output>>>,
    settled: bool,
}

impl<O: TuiOverlay> TypedOverlayAdapter<O> {
    fn map_update(&mut self, update: TuiOverlayUpdate<O::Output>) -> ErasedOverlayUpdate {
        match update {
            TuiOverlayUpdate::Ignored => ErasedOverlayUpdate::Ignored,
            TuiOverlayUpdate::Handled => ErasedOverlayUpdate::Handled,
            TuiOverlayUpdate::Effect(effect) => ErasedOverlayUpdate::Effect(effect),
            TuiOverlayUpdate::Complete(output) => {
                self.settled = true;
                if let Some(tx) = self.tx.take() {
                    let _ = tx.send(Some(output));
                }
                ErasedOverlayUpdate::Closed {
                    effect: TuiEffect::None,
                }
            }
            TuiOverlayUpdate::CompleteWithEffect(output, effect) => {
                self.settled = true;
                if let Some(tx) = self.tx.take() {
                    let _ = tx.send(Some(output));
                }
                ErasedOverlayUpdate::Closed { effect }
            }
            TuiOverlayUpdate::Cancel => {
                self.cancel();
                ErasedOverlayUpdate::Closed {
                    effect: TuiEffect::None,
                }
            }
            TuiOverlayUpdate::CancelWithEffect(effect) => {
                self.cancel();
                ErasedOverlayUpdate::Closed { effect }
            }
        }
    }
}

impl<O: TuiOverlay> ErasedTuiOverlay for TypedOverlayAdapter<O> {
    fn title(&self) -> &str {
        self.overlay.title()
    }

    fn placement(&self) -> TuiOverlayPlacement {
        catch_unwind(AssertUnwindSafe(|| self.overlay.placement())).unwrap_or_default()
    }

    fn desired_height(&self, width: u16, max_height: u16) -> u16 {
        catch_unwind(AssertUnwindSafe(|| {
            self.overlay.desired_height(width, max_height)
        }))
        .unwrap_or(0)
    }

    fn render(&self, area: Rect, buf: &mut Buffer, host: &dyn super::TuiHost) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.overlay.render(area, buf, host)));
    }

    fn handle_key(&mut self, key: TuiKeyEvent, area: Rect) -> ErasedOverlayUpdate {
        match catch_unwind(AssertUnwindSafe(|| self.overlay.handle_key(key, area))) {
            Ok(update) => self.map_update(update),
            Err(_) => {
                self.cancel();
                ErasedOverlayUpdate::Closed {
                    effect: TuiEffect::None,
                }
            }
        }
    }

    fn handle_paste(&mut self, text: &str) -> ErasedOverlayUpdate {
        match catch_unwind(AssertUnwindSafe(|| self.overlay.handle_paste(text))) {
            Ok(update) => self.map_update(update),
            Err(_) => {
                self.cancel();
                ErasedOverlayUpdate::Closed {
                    effect: TuiEffect::None,
                }
            }
        }
    }

    fn handle_mouse(&mut self, mouse: TuiMouseEvent, area: Rect) -> ErasedOverlayUpdate {
        match catch_unwind(AssertUnwindSafe(|| self.overlay.handle_mouse(mouse, area))) {
            Ok(update) => self.map_update(update),
            Err(_) => {
                self.cancel();
                ErasedOverlayUpdate::Closed {
                    effect: TuiEffect::None,
                }
            }
        }
    }

    fn hover_cursor(&self, mouse: TuiMouseEvent, area: Rect) -> TuiCursor {
        catch_unwind(AssertUnwindSafe(|| self.overlay.hover_cursor(mouse, area)))
            .unwrap_or(TuiCursor::Default)
    }

    fn cancel(&mut self) {
        if !self.settled {
            self.settled = true;
            let _ = catch_unwind(AssertUnwindSafe(|| self.overlay.on_cancel()));
            if let Some(tx) = self.tx.take() {
                let _ = tx.send(None);
            }
        }
    }
}

impl<O: TuiOverlay> Drop for TypedOverlayAdapter<O> {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Wraps a typed [`TuiOverlay`] into an object-safe [`ErasedTuiOverlay`] and its result receiver.
pub fn erase_tui_overlay<O: TuiOverlay>(
    overlay: O,
) -> (
    Box<dyn ErasedTuiOverlay>,
    oneshot::Receiver<Option<O::Output>>,
) {
    let (tx, rx) = oneshot::channel();
    (
        Box::new(TypedOverlayAdapter {
            overlay,
            tx: Some(tx),
            settled: false,
        }),
        rx,
    )
}
