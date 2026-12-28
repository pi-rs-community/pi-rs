# Scrollable Max-Height Expanded Tool Viewports Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Cap expanded tool body height globally across stock Pi and Ratatui plugins (`pi-plugin-tidy` standalone cards and Level-3 grouped tools) and allow mouse-wheel scrolling inside overflowing tool blocks with automatic scroll chaining to the outer transcript.

**Architecture:** `pi-settings` adds `expandedToolMaxLines` (default `24`, `0` = unlimited). `pi-plugin::ratatui` (`RATATUI_PLUGIN_ABI_VERSION` bumped `3 -> 4`) adds declarative `TuiScrollRegion`, `ScrollClipMeta`, `ScrollClippedView`, `TuiEffect::ResetScroll`, `TuiLayoutEnv::expanded_tool_max_lines`, and `TuiHost::{scroll_offset, clip_scrollable_view}` backed by one shared slicing/scrollbar helper in `pi_plugin::ratatui::chrome`. `apps/pi-cli` owns `tool_scroll_offsets: HashMap<u64, usize>`, routes `ScrollUp`/`ScrollDown` to hovered `TuiScrollRegion`s with top/bottom boundary fallthrough, renders stock expanded tool viewports, and isolates cache invalidation per tool; `pi-plugin-tidy` wires the same host primitive into standalone/pinned cards (embedding the line-range indicator in the bottom border), Level-3 grouped tools, open-turn rail coordinate shifting, and `cleanCopy`.

**Tech Stack:** Rust (`ratatui-core`, `unicode-width`, `serde_json`, `pi-settings`, `pi-plugin`, `pi-plugin-tidy`, `pi-cli`).

**Spec:** [2026-12-17-expanded-tool-scroll-design.md](../specs/2026-12-17-expanded-tool-scroll-design.md)

## Global Constraints

- `crates/pi/tests/dependency_graph.rs` forbids `crates/` packages from depending on `plugins/`.
- `pi-plugin` Ratatui contracts use `ratatui-core` types only (no `crossterm` or terminal I/O).
- Bump `RATATUI_PLUGIN_ABI_VERSION` from `3` to `4`; keep `NATIVE_PLUGIN_ABI_VERSION` (`48`) and `CHANNEL_PLUGIN_ABI_VERSION` (`5`) unchanged.
- Expanded tools whose body fits within the effective limit render byte-identically to today (no scrollbar, no indicator, no `TuiScrollRegion`).
- Strictly run affected-crate verification (`cargo test -p ...`, `cargo clippy -p ...`, `cargo fmt --all -- --check`, `git diff --check`); do not run `--workspace` unless explicitly requested.

## Review Focus

1. **Stale scroll offset after content shrinks or window widens:** If a tool's total lines shrink (or `expandedToolMaxLines` increases) while scrolled down, `clip_scrollable_view` must clamp `offset` to `total_lines.saturating_sub(max_lines)` instead of panicking or rendering an empty window; and when the clamped body fits entirely (`total_lines <= max_lines`), return unclipped with no scrollbar or scroll region. *(Pinned in Task 2 test.)*
2. **Wide / CJK / ANSI-styled lines colliding with the 1-cell scrollbar column:** Lines whose display width equals `width` must clip cleanly to `width - 2` (1 cell gap + 1 cell scrollbar) without splitting multi-cell CJK glyphs or wrapping onto a second visual row. *(Pinned in Task 2 test.)*
3. **Scroll region hit-testing under wrapped lines and open-turn rails:** When a `CachedTranscriptBlock` has preceding wrapped lines (`wrapped_row_starts`) or is shifted right by an open-turn rail (`apply_open_turn_rail`), `TuiScrollRegion` line and column bounds must map to exact visual screen coordinates so mouse wheel hits the intended tool viewport. *(Pinned in Tasks 3 & 4 tests.)*
4. **Scrolling at top/bottom boundaries never traps outer transcript scroll:** `ScrollUp` at `offset == 0` and `ScrollDown` at `offset == max_offset` must fall through to `app.scroll_transcript_up` / `app.scroll_transcript_down` on the same event. *(Pinned in Task 3 & Task 5 tests.)*
5. **`cleanCopy` strips tidy bottom-rule scroll indicators and trailing scrollbar cells:** Drag-selecting across a scrolled tidy tool card (`rail` or `frame`) must strip `─── 12–35 / 180 ↕ ──` / `╰─── 12–35 / 180 ↕ ──╯` as pure chrome and omit the trailing `┃`/`│` scrollbar column from copied body text without corrupting ordinary pipes inside code/tables. *(Pinned in Task 4 test.)*

---

### Task 1: Add `expandedToolMaxLines` to `pi-settings` and `/settings` UI

**Files:**
- Modify: `domains/coding/settings/src/model.rs` (`SettingsValues`, `Default`, `UiSettingUpdate`)
- Modify: `domains/coding/settings/src/document.rs` (`parse_settings_document`)
- Modify: `domains/coding/settings/src/schema.rs` (`settings_json_schema`)
- Modify: `domains/coding/settings/src/manager.rs` (`apply_ui_setting_update`, merge/override)
- Modify: `apps/pi-cli/src/tui/ui/settings_view.rs` (`SettingRowKind`, `UiSettingsState`)
- Test: `domains/coding/settings/tests/settings_manager.rs` (or unit tests in `domains/coding/settings/src/`)

**Interfaces:**
- Produces:
  - `pi_settings::SettingsValues::expanded_tool_max_lines: u16` (default `24`, valid `0..=500`, JSON key `"expandedToolMaxLines"`)
  - `pi_settings::UiSettingUpdate::ExpandedToolMaxLines(u16)`
  - `apps/pi-cli` `UiSettingsState::expanded_tool_max_lines: u16`
  - `apps/pi-cli` `UiSettingsState::effective_expanded_tool_max_lines(&self, viewport_height: u16) -> Option<usize>`

- [ ] **Step 1: Write failing `pi-settings` test**
  Add a test verifying:
  - `SettingsValues::default().expanded_tool_max_lines == 24`
  - `"expandedToolMaxLines": 0` disables clamping (`0`), `"expandedToolMaxLines": 40` parses as `40`, values `> 500` emit a diagnostic and fall back to default `24`
  - `UiSettingUpdate::ExpandedToolMaxLines(40)` persists `"expandedToolMaxLines": 40` and survives reload.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test -p pi-settings expanded_tool_max_lines`
  Expected: FAIL (field/variant not yet defined).

- [ ] **Step 3: Implement `expanded_tool_max_lines` in `domains/coding/settings` and `apps/pi-cli/src/tui/ui/settings_view.rs`**
  - Add `pub expanded_tool_max_lines: u16` (default `24`) to `SettingsValues`, `"expandedToolMaxLines"` (`0..=500`, default `24`) to `schema.rs`, `document.rs` parsing, and `UiSettingUpdate::ExpandedToolMaxLines(u16)` to `model.rs` and `manager.rs`.
  - Wire `SettingRowKind::ExpandedToolMaxLines` in `settings_view.rs` cycling presets `[0, 12, 24, 40, 60]` (formatted `"off"` for `0`, `"{n} lines"` otherwise).
  - Add `effective_expanded_tool_max_lines(&self, viewport_height: u16) -> Option<usize>`: returns `None` when `0`; when `viewport_height > 0`, returns `Some(usize::from(n).min((usize::from(viewport_height) / 2).max(6)))`; when `viewport_height == 0`, returns `Some(usize::from(n))`.

- [ ] **Step 4: Run tests to verify they pass**
  Run: `cargo test -p pi-settings && cargo clippy -p pi-settings --all-targets -- -D warnings`
  Expected: PASS with 0 warnings.

---

### Task 2: Extend `pi-plugin::ratatui` ABI (`RATATUI_PLUGIN_ABI_VERSION` 3 → 4) with Scrollable Viewport Primitive

**Files:**
- Modify: `crates/pi-plugin/src/native.rs` (`RATATUI_PLUGIN_ABI_VERSION = 4` + doc comment)
- Modify: `crates/pi-plugin/src/ratatui/interaction.rs` (`TuiScrollRegion`, `ScrollClipMeta`, `ScrollClippedView`, `TuiEffect::ResetScroll { key: u64 }`)
- Modify: `crates/pi-plugin/src/ratatui/chrome.rs` (pure helper `clip_scrollable_view_with_offset`)
- Modify: `crates/pi-plugin/src/ratatui/transcript.rs` (`RenderedView::scroll_regions`, `RenderedBlock::scroll_regions`, `TuiLayoutEnv::expanded_tool_max_lines`, `TuiHost::{scroll_offset, clip_scrollable_view}`)
- Modify: `crates/pi-plugin/src/ratatui/mod.rs` (re-export `TuiScrollRegion`, `ScrollClipMeta`, `ScrollClippedView`)
- Modify struct literal callers across workspace:
  - `crates/pi-plugin-manager/tests/native_ratatui_loading.rs`
  - `plugins/tui/pi-plugin-starline/src/tui/tests.rs`
  - `plugins/tui/pi-plugin-tidy/src/tui/{tools/cards,tools/message,groups/render,turns/render,turns/middleware,markdown,tests}.rs`
  - `apps/pi-cli/src/tui/{host/ratatui_host,ui/layout_cache,tests/presenters,tests/transcript_and_layout}.rs`

**Interfaces:**
- Produces:
  - `pub struct TuiScrollRegion { pub key: u64, pub line_start: usize, pub line_end: usize, pub col_start: usize, pub col_end: usize, pub total_lines: usize, pub offset: usize }`
  - `impl TuiScrollRegion { pub fn shifted(&self, row_offset: usize, col_offset: usize) -> Self }`
  - `pub struct ScrollClipMeta { pub total_lines: usize, pub visible_lines: usize, pub offset: usize }`
  - `impl ScrollClipMeta { pub fn range_label(&self, ascii: bool) -> String }` (formats `"{start}–{end} / {total} ↕"` or ASCII `"{start}-{end} / {total} ^v"`, 1-based inclusive)
  - `pub struct ScrollClippedView { pub view: RenderedView, pub meta: Option<ScrollClipMeta> }`
  - `TuiEffect::ResetScroll { key: u64 }`
  - `TuiLayoutEnv::expanded_tool_max_lines: Option<usize>`
  - `TuiHost::scroll_offset(&self, key: u64) -> usize` (default `0`)
  - `TuiHost::clip_scrollable_view(&self, key: u64, view: RenderedView, width: usize, max_lines: usize) -> ScrollClippedView` (default impl delegates to `chrome::clip_scrollable_view_with_offset` using `self.scroll_offset(key)`, `self.theme()`, and `self.transform_attachments`)

- [ ] **Step 1: Write failing unit tests in `crates/pi-plugin/src/ratatui/chrome.rs`**
  Test `clip_scrollable_view_with_offset`:
  1. Pass-through when `lines.len() <= max_lines` or `max_lines == 0` (`meta.is_none()`, `scroll_regions.is_empty()`, lines unchanged).
  2. Overflow slicing at `offset = 0`, mid-offset, and stale `offset > max_offset` (clamps safely to `total - max_lines`), verifying exact visible slice, `TuiScrollRegion` bounds, and 1-cell scrollbar (`┃` thumb / `│` track; ASCII `#` / `|`).
  3. Wide / CJK lines reaching `width` clip cleanly to `width - 2` before appending `" "` + scrollbar glyph so total display width never exceeds `width`.
  4. `TuiSpot`s inside `[offset, offset + max_lines)` shift by `-offset` and clip `col_end` to `width - 2`; spots outside the window are dropped.
  5. `ScrollClipMeta::range_label(false)` formats `"12–35 / 180 ↕"` and ASCII formats `"12-35 / 180 ^v"`.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test -p pi-plugin --features ratatui clip_scrollable`
  Expected: FAIL (types/function not yet defined).

- [ ] **Step 3: Implement ABI 4 types, `clip_scrollable_view_with_offset`, `TuiHost` default methods, and update workspace callers**
  - Implement types and helper in `crates/pi-plugin`; bump `RATATUI_PLUGIN_ABI_VERSION` to `4` with updated doc comment.
  - Propagate `scroll_regions` in `RenderedBlock::from_view` and update all workspace struct literals cleanly.
  - Note: scrollbar styling uses `ThemeToken::Muted` for thumb (`┃`) and `ThemeToken::BorderMuted` for track (`│`); thumb size is `((visible * visible) / total).clamp(1, visible)` positioned proportionally across `0..=visible - thumb_size`.

- [ ] **Step 4: Run tests to verify they pass**
  Run: `cargo test -p pi-plugin --features ratatui && cargo check -p pi-plugin-manager --tests && cargo check -p pi-plugin-starline --features ratatui --tests && cargo check -p pi-plugin-tidy --features ratatui --tests`
  Expected: PASS with 0 errors.

---

### Task 3: Wire Host Scroll State, Stock Pi Viewport, Caching, and Mouse Wheel Routing in `apps/pi-cli`

**Files:**
- Modify: `apps/pi-cli/src/tui/model/state.rs` (`TranscriptState::tool_scroll_offsets: HashMap<u64, usize>`, scroll helper methods, reset on collapse / `Ctrl+O` / clear / new / resume)
- Modify: `apps/pi-cli/src/tui/controller/actions.rs` (clear `tool_scroll_offsets` on transcript clear)
- Modify: `apps/pi-cli/src/tui/host/ratatui_host.rs` (`build_layout_env` populates `expanded_tool_max_lines`, `CliTuiHost::scroll_offset`, `apply_sync_tui_effect` handles `TuiEffect::ResetScroll`, `rendered_view_to_transcript_item` preserves `scroll_regions`)
- Modify: `apps/pi-cli/src/tui/ui/view/rich_items.rs` (`RenderedTranscriptItem::scroll_regions`, stock expanded tool body viewport clipping + `↕ start–end / total` footer in `render_stock_tool_item`)
- Modify: `apps/pi-cli/src/tui/ui/layout_cache.rs` (`CachedTranscriptBlock::scroll_regions`, `hash_display_settings` includes `expanded_tool_max_lines` + effective cap, `item_dynamic_stamp` hashes `tool_scroll_offsets.get(&(index as u64))`, `cached_to_rendered_block` & `rendered_block_to_cached` propagate `scroll_regions`)
- Modify: `apps/pi-cli/src/tui/controller/mouse.rs` (`dispatch_transcript_scroll_region` before outer transcript scroll on `ScrollUp`/`ScrollDown`, with top/bottom scroll chaining and `wrapped_row_starts` visual-line mapping)
- Test: `apps/pi-cli/src/tui/tests/transcript_and_layout.rs`

**Interfaces:**
- Consumes: Task 1 (`UiSettingsState::effective_expanded_tool_max_lines`), Task 2 (`TuiScrollRegion`, `TuiHost::clip_scrollable_view`, `TuiEffect::ResetScroll`).
- Produces:
  - `App::tool_scroll_offset(&self, key: u64) -> usize`
  - `App::scroll_tool_region(&mut self, region: &TuiScrollRegion, delta_lines: isize) -> bool` (returns `true` if offset changed, `false` at boundary for scroll chaining)
  - `App::reset_tool_scroll(&mut self, key: u64)`

- [ ] **Step 1: Write failing tests in `apps/pi-cli/src/tui/tests/transcript_and_layout.rs`**
  Add tests covering:
  1. Stock expanded `read`/`bash` tool with 80 output lines clamps to `expanded_tool_max_lines` (default 24, or `max(6, area.height / 2)` on a short 20-row terminal -> 10), keeps header sticky on row 0, renders scrollbar + `↕ 1–... / ...` footer, and records 1 `TuiScrollRegion`; a short 5-line tool has no scrollbar/footer/region; `expanded_tool_max_lines = 0` renders all 80 lines unclipped.
  2. Mouse `ScrollDown` over the tool's `TuiScrollRegion` advances `tool_scroll_offsets` without changing outer `transcript_scroll`; scrolling past the bottom boundary (`offset == max_offset`) chains through to `scroll_transcript_down`; scrolling past top boundary (`offset == 0`) chains through to `scroll_transcript_up`.
  3. Collapsing the tool (`toggle_item_expansion`), toggling `Ctrl+O`, or receiving `TuiEffect::ResetScroll` clears its scroll offset back to `0`.
  4. Hit-testing a `TuiScrollRegion` inside a block whose preceding lines wrap (`wrapped_row_starts.is_some()`) resolves the exact visual row range.

- [ ] **Step 2: Run test to verify it fails**
  Run: `cargo test -p pi-cli expanded_tool_scroll`
  Expected: FAIL.

- [ ] **Step 3: Implement host scroll state, stock viewport slicing, layout caching, and wheel routing**
  - In `render_stock_tool_item`: when `expanded && !unframed`, resolve `max_rows = app.host.ui_settings.effective_expanded_tool_max_lines(app.viewport.last_transcript_area.get().height)`. Split sticky header (`1` line for plain/card, or keep top border + header if boxed) from body lines; if body exceeds `max_rows`, clip via `pi_plugin::ratatui::chrome::clip_scrollable_view_with_offset`, shift `links`/`images`/`tui_spots`, append muted footer `↕ {range_label}` (matching card padding), and shift `scroll_regions` by `header_rows`.
  - In `mouse.rs`: on `ScrollUp` / `ScrollDown`, after `dispatch_tui_region_mouse`, resolve `(target_line, target_col)` in `cached_transcript_layout`, find `block` and matching `TuiScrollRegion` (mapping logical `line_start..line_end` through `block.wrapped_row_starts` when present), and call `app.scroll_tool_region(region, delta)`. If `true`, bump `transcript_ui_revision` and return `(None, true)`; if `false`, fall through to outer transcript scroll.

- [ ] **Step 4: Run tests to verify they pass**
  Run: `cargo test -p pi-cli expanded_tool_scroll && cargo test -p pi-cli --lib tui::tests::transcript_and_layout`
  Expected: PASS.

---

### Task 4: Wire Scrollable Viewports into `pi-plugin-tidy` (Cards, Level-3 Groups, Open-Turn Rails, and `cleanCopy`)

**Files:**
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/chrome.rs` (`TidyFrameOptions::bottom_label: Option<Vec<Span<'static>>>`, render right-aligned label in bottom rail/frame border)
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/tools/cards.rs` (clip expanded standalone/pinned tool body via `host.clip_scrollable_view`, set `opts.bottom_label`, shift `scroll_regions` by `(1, pad + 2)`)
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/groups/render.rs` (clip Level-3 expanded tool body via `host.clip_scrollable_view`, append muted `↕ {range}` footer, shift `scroll_regions` by `(body_base_line, col_shift)`)
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/turns/render.rs` (`apply_open_turn_rail` shifts `block.scroll_regions` right by `1` cell so open-turn rails keep scroll hit-testing aligned)
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/turns/middleware.rs` (include `host.scroll_offset(idx)` in `item_cache_key` / `render_tool_group_cached`, emit `TuiEffect::ResetScroll { key }` when `ACTION_GROUP_TOOL_ROW` collapses a Level-3 tool)
- Modify: `plugins/tui/pi-plugin-tidy/src/clean_copy.rs` (recognize labeled bottom scroll border `─── 12–35 / 180 ↕ ──` / `╰─── 12–35 / 180 ↕ ──╯` as frame/rail close chrome and strip trailing scrollbar column `┃`/`│` on body rows of scrolled boxes)
- Test: `plugins/tui/pi-plugin-tidy/src/tui/tests.rs`, `plugins/tui/pi-plugin-tidy/src/clean_copy.rs`

**Interfaces:**
- Consumes: Task 2 (`TuiHost::{scroll_offset, clip_scrollable_view}`, `TuiLayoutEnv::expanded_tool_max_lines`, `TuiScrollRegion`, `TuiEffect::ResetScroll`).
- Produces: Tidy standalone, pinned, open-turn-railed, and Level-3 grouped expanded tools with sticky headers/borders, bottom scroll indicator, shifted `TuiScrollRegion`s, and clean clipboard copying.

- [ ] **Step 1: Write failing tests in `plugins/tui/pi-plugin-tidy/src/tui/tests.rs` and `src/clean_copy.rs`**
  Add tests covering:
  1. Tidy standalone expanded tool (`rail` and `frame`) with 60 lines and `expanded_tool_max_lines: Some(12)` renders sticky top title, 12 body rows with scrollbar, bottom border containing `1–12 / 60 ↕`, and `TuiScrollRegion` at `(1..13, pad+2..pad+2+content_w)`; advancing mock `scroll_offset` to `10` shifts visible lines to `11–22 / 60 ↕` and keeps nested `▸ script`/`▸ output` spots aligned.
  2. Tidy Level-3 expanded tool inside an open tool group clips to `expanded_tool_max_lines`, renders `↕ 1–12 / 60` footer, shifts `TuiScrollRegion` into group coordinates, updates on `scroll_offset` change (cache invalidation), and returns `TuiEffect::ResetScroll { key }` on collapse click.
  3. Open-turn rail (`apply_open_turn_rail`) shifts `scroll_regions` right by 1 column.
  4. `clean_copy::clean_selected_rows` strips scrolled bottom borders (`─── 1–12 / 60 ↕ ──` and `╰─── 1–12 / 60 ↕ ──╯`) and strips trailing `┃`/`│` scrollbar glyphs from copied tool output while leaving ordinary `│` tables untouched.

- [ ] **Step 2: Run tests to verify they fail**
  Run: `cargo test -p pi-plugin-tidy --features ratatui scroll`
  Expected: FAIL.

- [ ] **Step 3: Implement tidy viewport integration, open-turn rail shift, cache key, and `cleanCopy` support**
  - Update `MockHost` in `plugins/tui/pi-plugin-tidy/src/tui/tests.rs` to hold a `HashMap<u64, usize>` for `scroll_offset` and `expanded_tool_max_lines`.
  - Wire `cards.rs`, `groups/render.rs`, `chrome.rs`, `turns/render.rs`, `turns/middleware.rs`, and `clean_copy.rs`.

- [ ] **Step 4: Run tests to verify they pass**
  Run: `cargo test -p pi-plugin-tidy && cargo test -p pi-plugin-tidy --features ratatui && cargo clippy -p pi-plugin-tidy --all-targets --features ratatui -- -D warnings && cargo check -p pi-plugin-tidy --features native --example tidy-cdylib`
  Expected: PASS with 0 warnings.

---

### Task 5: End-to-End TUI Integration Tests (Tidy + Stock) & Architecture Docs

**Files:**
- Modify: `apps/pi-cli/src/tui/tests/presenters.rs` (end-to-end mouse wheel inside expanded tidy standalone tool + Level-3 grouped tool, boundary scroll chaining, collapse reset)
- Modify: `docs/architecture.md` (document `RATATUI_PLUGIN_ABI_VERSION` 4 scrollable tool viewports and `expandedToolMaxLines`)

**Interfaces:**
- Verifies end-to-end composition of Tasks 1–4 inside `apps/pi-cli` with real `TidyPlugin` registered.

- [ ] **Step 1: Write end-to-end integration test in `apps/pi-cli/src/tui/tests/presenters.rs`**
  Register `TidyPlugin` (enabled) on an `App`, render a long expanded standalone tool and a long Level-3 grouped tool:
  - Send `MouseEventKind::ScrollDown` over the tool viewport -> verify viewport advances (`1–...` -> `4–...`) while outer `transcript_scroll` stays unchanged.
  - Scroll to bottom boundary and send one more `ScrollDown` -> verify outer `transcript_scroll` advances (scroll chaining).
  - Click the group tool row to collapse -> verify `TuiEffect::ResetScroll` clears offset back to `0` on re-expand.

- [ ] **Step 2: Update `docs/architecture.md`**
  Document `expandedToolMaxLines`, `RATATUI_PLUGIN_ABI_VERSION = 4` (`TuiScrollRegion`, `TuiHost::{scroll_offset, clip_scrollable_view}`, `TuiEffect::ResetScroll`), and boundary scroll chaining.

- [ ] **Step 3: Run targeted verification suite across all touched crates**
  Run:
  ```bash
  cargo test -p pi-settings
  cargo test -p pi-plugin --features ratatui
  cargo test -p pi-plugin-tidy
  cargo test -p pi-plugin-tidy --features ratatui
  cargo check -p pi-plugin-tidy --features native --example tidy-cdylib
  cargo test -p pi-cli --lib tui::tests::transcript_and_layout
  cargo test -p pi-cli --lib tui::tests::presenters
  cargo clippy -p pi-settings -p pi-plugin -p pi-plugin-tidy -p pi-cli --all-targets -- -D warnings
  cargo fmt --all -- --check
  git diff --check
  ```
  Expected: All PASS with 0 errors and 0 warnings.
