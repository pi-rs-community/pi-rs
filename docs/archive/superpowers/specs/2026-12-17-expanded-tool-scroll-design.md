# Scrollable Max-Height Expanded Tool Viewports

**Date:** 2026-12-17  
**Status:** Approved  
**Size:** Medium change

## Intent & Why

Expanding a tool call (`read`, `bash`, `edit`, `write`, MCP, etc.) via click or `Ctrl+O` currently renders every output line directly into the outer transcript. Large tool outputs (hundreds or thousands of lines) flood the screen and push surrounding conversation turns far out of view.

We want every expanded tool block across the TUI—both stock Pi cards and Ratatui plugin cards (`pi-plugin-tidy` standalone/pinned cards and Level-3 expanded tools inside open tool groups)—to cap its visible body height and allow smooth mouse-wheel scrolling inside the tool block, while seamlessly chaining back to outer transcript scrolling at the top/bottom boundaries.

## Goals, Non-goals, and Anti-goals

### Goals
- Add a configurable `expandedToolMaxLines` setting in `pi-settings` (`settings.json` + `/settings` UI): default `24` body lines, `0` disables clamping (full expansion).
- Clamp effective visible body height to `min(expandedToolMaxLines, max(6, transcript_viewport_height / 2))` when `expandedToolMaxLines > 0` so small terminals are never dominated by a single expanded tool.
- Expose a host-owned scrollable viewport contract on `pi-plugin::ratatui` (`RATATUI_PLUGIN_ABI_VERSION` bumped `3 -> 4`) so stock Pi, `pi-plugin-tidy` (both standalone cards and Level-3 expanded tools inside open tool groups), and future native TUI plugins share one consistent implementation.
- Keep tool headers and outer frame borders sticky while only scrolling the body viewport; display a slim right-edge scrollbar (`┃`/`│`) and a compact line-range indicator (`12–35 / 180 ↕`) **only** when content exceeds the visible height.
- Route mouse wheel events (`ScrollUp` / `ScrollDown`) to the hovered `TuiScrollRegion` first, and automatically fall through to outer transcript scrolling when the inner viewport is already at its top or bottom boundary (scroll chaining).
- Keep OSC 8 hyperlinks, inline images, and inner `TuiSpot`s (e.g., nested `script` / `output` fold toggles) accurately shifted and clipped to the visible window.
- Reset a tool's scroll offset back to `0` when it collapses, when `Ctrl+O` toggles global expansion, or on session reset/clear/resume.
- Preserve O(1) transcript layout caching: scrolling inside one tool invalidates only that tool block (or its owning tool group), not the full transcript.

### Non-goals
- No keyboard focus mode / arrow-key capture inside tool blocks (composer continues to own arrow keys and `PgUp`/`PgDn`; mouse wheel is the primary interaction).
- No clamping on collapsed tool previews (existing per-tool collapsed preview budgets such as `bashResultLines`, `writeLines`, `diffLines` stay unchanged).
- No clamping on non-tool entries (assistant replies, user messages, thinking blocks, summaries).
- No mouse-drag scrollbar thumb inside individual tool cards in this iteration (wheel scroll only; the slim rail is a visual position indicator).

### Anti-goals
- No nested scroll trapping: scrolling past the top or bottom edge of a tool viewport must never block outer transcript scrolling.
- No visual noise on short tools: expanded tools whose body fits within the max height must render identically to today (no scrollbar, no range footer, no `TuiScrollRegion`).
- No duplicated scroll state or wheel-chaining logic across `apps/pi-cli` and `pi-plugin-tidy`.

## Constraints

- `crates/pi/tests/dependency_graph.rs` keeps `crates/` independent of `plugins/`.
- `pi-plugin` Ratatui contracts use `ratatui-core` types only (zero `crossterm` or terminal I/O).
- Bumping `RATATUI_PLUGIN_ABI_VERSION` (`3 -> 4`) is isolated from `NATIVE_PLUGIN_ABI_VERSION` (`48`) and `CHANNEL_PLUGIN_ABI_VERSION` (`5`), so non-TUI native and channel plugins are unaffected.
- `pi-plugin-tidy`'s `cleanCopy` selection filter must continue stripping borders cleanly (and avoid copying the thin right-edge scrollbar glyph).

## Approaches Considered

1. **Approach A: Host-owned scrollable viewport primitive on `TuiHost` + declarative `TuiScrollRegion` (Selected)**
   - `apps/pi-cli` owns `tool_scroll_offsets: HashMap<u64, usize>` and exposes `TuiHost::scroll_viewport(...)` + `TuiScrollRegion` on `RenderedView` / `RenderedBlock`.
   - Stock Pi (`rich_items.rs`), `pi-plugin-tidy` (`cards.rs` and `groups/render.rs`), and third-party native TUI plugins all slice bodies through one helper, keeping headers/borders sticky, attachments aligned, and scroll chaining centralized in `apps/pi-cli/src/tui/controller/mouse.rs`.
   - *Trade-off:* bumps `RATATUI_PLUGIN_ABI_VERSION` from `3` to `4` (all in-workspace callers updated in the same change).
2. **Approach B: Post-hoc `CachedTranscriptBlock` clipping in `apps/pi-cli` without ABI changes (Rejected)**
   - Cannot handle Level-3 expanded tools embedded inside a tidy tool group (the entire group is a single `CachedTranscriptBlock` with `transcript_index: None`), and relies on fragile heuristics to avoid clipping plugin borders or footer indicators.
3. **Approach C: `TuiSpotEvent::Wheel(delta)` with plugin-owned scroll state (Rejected)**
   - Forces `apps/pi-cli` and `pi-plugin-tidy` (plus any future TUI plugin) to duplicate scroll offset storage, clamping, scrollbar rendering, coordinate shifting, and boundary scroll-chaining logic.

## Decided Design

### 1. Settings (`domains/coding/settings` & `apps/pi-cli`)
- Add `expanded_tool_max_lines: u16` (`expandedToolMaxLines` in JSON, `0..=500`, default `24`) to `SettingsValues` and schema, plus `/settings` cycling presets (`off (0)`, `12`, `24`, `40`, `60`, plus preserving any custom configured value).
- Effective limit per frame:
  - `0` -> `None` (unlimited).
  - `n > 0` -> `Some(usize::from(n).min((transcript_area_height / 2).max(6)))` when viewport height is known (`> 0`), or `Some(usize::from(n))` in headless/unmeasured tests.

### 2. Ratatui Plugin Contract (`crates/pi-plugin`, `RATATUI_PLUGIN_ABI_VERSION = 4`)
- Add `TuiScrollKey` (`pub struct TuiScrollKey(pub u64)` or `ToolBody(usize)` keyed by transcript index, opaque to host scroll map) and `TuiScrollRegion`:
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct TuiScrollRegion {
      pub key: u64,
      /// Block-local 0-based inclusive start and exclusive end rows of the scrollable viewport.
      pub line_start: usize,
      pub line_end: usize,
      /// Display column range [col_start, col_end) covered by the scrollable viewport.
      pub col_start: usize,
      pub col_end: usize,
      /// Total unclamped body lines and current top offset (for boundary scroll chaining).
      pub total_lines: usize,
      pub offset: usize,
  }
  ```
- Add `scroll_regions: Vec<TuiScrollRegion>` to `RenderedView` and `scroll_regions: Arc<Vec<TuiScrollRegion>>` to `RenderedBlock` (default empty).
- Add `TuiLayoutEnv::expanded_tool_max_lines: Option<usize>` (computed effective cap).
- Add two small methods on `TuiHost` (with default no-op implementations for mock hosts):
  - `fn scroll_offset(&self, key: u64) -> usize` (lets middleware include the offset in its block cache key).
  - `fn clip_scrollable_view(&self, key: u64, view: RenderedView, width: usize, max_lines: usize) -> ScrollClippedView` — slices `view.lines`, shifts/clips `view.spots` and `view.host_attachments` via `AttachmentTransform`, appends a 1-cell slim right-edge scrollbar (`┃` thumb / `│` track, ASCII `#`/`|`) on each visible row, and returns `{ view, clipped: Option<ScrollClipMeta { total_lines, visible_lines, offset, region }> }`.
- Add `TuiEffect::ResetScroll { key: u64 }` so plugins (e.g. tidy Level-3 tool collapse) can reset a tool's scroll offset when closing it.

### 3. Stock Pi Rendering (`apps/pi-cli/src/tui/ui/view/rich_items.rs`)
- In `render_stock_tool_item` (only when `expanded && !unframed` and effective `expanded_tool_max_lines` is `Some(max_rows)`):
  - Keep the leading header row(s) sticky (line 0 for plain/tool cards, plus top border/padding if framed).
  - If remaining body lines exceed `max_rows`, clip the body using the shared viewport slicer (`key = index as u64`), render the slim right-edge scrollbar on body rows, append a compact footer row (`↕ {start}–{end} / {total}` in muted style), and attach the shifted `TuiScrollRegion` covering the body rows.

### 4. Tidy Rendering (`plugins/tui/pi-plugin-tidy`)
- **Standalone / pinned tool cards (`src/tui/tools/cards.rs`)**:
  - When `expanded && !unframed`, if `env.expanded_tool_max_lines` is `Some(max_rows)` and `body_view.lines.len() > max_rows`, call `host.clip_scrollable_view(entry.index as u64, body_view, content_w, max_rows)`.
  - Pass the optional `{start}–{end} / {total} ↕` label to `TidyFrameOptions::bottom_label` (`src/tui/chrome.rs`) so the bottom rule renders `────────── 12–35 / 180 ↕ ──` (in `rail`) or `╰──────── 12–35 / 180 ↕ ──╯` (in `frame`), keeping both top and bottom chrome sticky.
  - Shift the returned `TuiScrollRegion` by `row + 1` and `col + pad + 2` onto the framed `RenderedView`.
- **Level-3 expanded tools inside open tool groups (`src/tui/groups/render.rs`)**:
  - After `host.render_tool_body(*index, body_width, true, true)`, if `env.expanded_tool_max_lines` is `Some(max_rows)` and `rendered.lines.len() > max_rows`, call `host.clip_scrollable_view(*index as u64, rendered, body_width, max_rows)`, append a compact muted footer row (`↕ {start}–{end} / {total}`), and shift `scroll_regions` by `body_base_line` and `col_shift`.
  - When `ACTION_GROUP_TOOL_ROW` collapses a tool, return `TuiEffect::ResetScroll { key: *index as u64 }`.
  - Include `host.scroll_offset(idx)` in `render_tool_group_cached`'s cache key so scrolling one expanded tool updates only that group.
- **Clean copy (`src/clean_copy.rs`)**:
  - Strip bottom-rule scroll indicators (`12–35 / 180 ↕`) as pure bottom-edge chrome and strip trailing viewport scrollbar glyphs (`┃`/`│`) on body rows when present.

### 5. Mouse Wheel Routing & State (`apps/pi-cli`)
- Store `tool_scroll_offsets: HashMap<u64, usize>` on `TranscriptState` (cleared on session clear/new/resume and global `Ctrl+O` toggle; individual key removed on `toggle_item_expansion` collapse and `TuiEffect::ResetScroll`).
- Include `tool_scroll_offsets.get(&(index as u64))` in `item_dynamic_stamp` so scrolling one standalone tool invalidates only that item's cached render.
- In `apps/pi-cli/src/tui/controller/mouse.rs` (`MouseEventKind::ScrollUp` / `ScrollDown`):
  1. Keep existing `dispatch_tui_region_mouse` check first (popovers take priority).
  2. Hit-test `CachedTranscriptLayout` at `(mouse.column, mouse.row)` against `block.scroll_regions` (expanding visual wrapped rows cleanly).
  3. If a `TuiScrollRegion` is hit:
     - Compute `max_offset = region.total_lines.saturating_sub(region.line_end - region.line_start)`.
     - Apply `lines = app.viewport.scroll_input.lines(dir)` to `region.offset`, clamped to `0..=max_offset`.
     - If `next_offset != region.offset`: write `tool_scroll_offsets.insert(region.key, next_offset)`, bump `transcript_ui_revision`, mark dirty, and **return without scrolling the outer transcript**.
     - If `next_offset == region.offset` (already at top or bottom boundary): **fall through** to normal outer transcript scrolling (scroll chaining).

## Left to the Builder / Implementation Plan

- Exact line-clipping helper for lines whose display width already reaches `width` before placing the 1-cell scrollbar column (ensure truncation/padding keeps 1 logical line = 1 visual row inside scrolled viewports).
- Exact cache-key hashing in `layout_cache.rs` for `expanded_tool_max_lines` and effective viewport height so resizing the terminal updates clamped tool heights cleanly without thrashing cache on unrelated redraws.
- Comprehensive unit and integration tests across `pi-settings`, `pi-plugin`, `pi-plugin-tidy`, and `apps/pi-cli` (stock + tidy standalone + tidy Level-3 group, wheel scroll + boundary chaining, attachment/spot shifting, collapse reset, `expandedToolMaxLines = 0` opt-out, and `cleanCopy`).
