# Tidy Notice Cards Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Render multi-line non-error `TranscriptEntryKind::Notice` entries (such as `/session`, `/help`, and multi-line `PluginNotice` messages) as compact `tidy` cards with automatic title extraction and a copy chip, while keeping single-line non-error notices unframed and preserving error notice deduplication.

**Architecture:** All changes live inside `plugins/tui/pi-plugin-tidy`. Add `MESSAGE_ICON_INFO`, a pure title/body splitter, and two render helpers (`render_tidy_notice_card`, `render_tidy_notice_inline`) alongside the existing card helpers in `tools/message.rs`. Wire non-error `Notice` entries into `TidyTranscriptMiddleware::render_tidy_item` (guarded by `cfg.frame_messages && width >= 6`) and `item_cache_key` (both `item_version != 0` and unversioned arms), leaving `dedupe_errors` ahead of it.

**Tech Stack:** Rust 1.100.1, `ratatui-core`, `pi-plugin` (`ratatui` feature), `pi-plugin-tidy`, `unicode-width`.

**Spec:** [2026-12-19-tidy-notice-card-design.md](../specs/2026-12-19-tidy-notice-card-design.md)

## Global Constraints

- Changes stay strictly inside `plugins/tui/pi-plugin-tidy`; do not touch `crates/pi-plugin`, `NATIVE_PLUGIN_ABI_VERSION`, or `apps/pi-cli`.
- Do not add a new `tidy.*` settings key; reuse existing `tidy.frameMessages`, `tidy.style`, and `tidy.icons`.
- Do not add collapsible folding or regex-based `Key: Value` column alignment.
- Single-line non-error notices (`Cache warmed`, `Cache miss`, one-line `PluginNotice`) must remain unframed.
- Error `Notice` entries (`meta.is_error`, `"Error:"`, `"Retry failed after "`) must continue hitting `dedupe_errors` + `render_tidy_error_card` (`error` / `error ×N`).
- Verification is strictly crate-scoped (`cargo test -p pi-plugin-tidy --features ratatui`, `cargo clippy -p pi-plugin-tidy --features ratatui --all-targets -- -D warnings`, `cargo fmt --all -- --check`, `git diff --check`); do not run full-workspace checks on intermediate work.
- Leave the pre-existing uncommitted modification to `Cargo.lock` untouched.

## Review Focus

1. Empty or whitespace-only `Notice` text (`""`, `"   \n  "`): must fall back to `host.render_entry_default(index, width)` without rendering an empty box (pinned in Task 2 test `notice_edge_cases_whitespace_narrow_and_frame_messages_off_fall_back`).
2. Multi-line notice whose first paragraph before `\n\n` exceeds 40 chars (e.g. a 60-char sentence): must fall back to title `"info"` and keep the entire trimmed text in the body (pinned in Task 1 test `split_notice_title_and_body_handles_blank_lines_crlf_and_long_head`).
3. Multi-line notice with leading/trailing blank lines or CRLF (`"\r\n\r\nSession Info\r\n\r\nID: 1\r\n\r\n"`): trim and normalize `\r\n` -> `\n` before splitting so title is `"Session Info"` and body is `"ID: 1"` without blank outer rows (pinned in Task 1 test `split_notice_title_and_body_handles_blank_lines_crlf_and_long_head`).
4. ASCII icon set (`PresentationIconSet::Ascii` or `theme.ascii_only()`) and narrow width (`width < 6`): ASCII omits `MESSAGE_ICON_INFO` and uses ASCII copy chip `"copy"` / ASCII borders; `width < 6` falls back cleanly without panicking (pinned in Task 2 tests `multiline_notice_card_uses_ascii_chrome_without_nerd_font_icons` and `notice_edge_cases_whitespace_narrow_and_frame_messages_off_fall_back`).
5. Copy-chip click invalidation on a cached versioned `Notice` (`item_version != 0`): clicking the copy chip updates `copied_chip_id` in `compute_cache_epoch` so the card re-renders with `COPIED_CHIP` (pinned in Task 2 test `versioned_notice_card_copy_chip_click_refreshes_cache_to_copied_glyph`).

## File Structure

- Modify: `plugins/tui/pi-plugin-tidy/src/icons.rs` — add `MESSAGE_ICON_INFO` (`"\u{f05a}"`) and `MessageIconKind::Info`.
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/tools/message.rs` — add `split_notice_title_and_body`, `render_tidy_notice_card`, and `render_tidy_notice_inline` (with unit tests for the pure splitter).
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/tools/mod.rs` — re-export `render_tidy_notice_card` and `render_tidy_notice_inline`.
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/turns/middleware.rs` — import the new renderers, dispatch non-error `TranscriptEntryKind::Notice` in `render_tidy_item`, and add `Notice` to both arms of `item_cache_key`.
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/tests.rs` — add focused integration tests for `rail`/`frame` notice cards, copy chip spot & click invalidation, fallback `"info"` title, single-line unframed notice, ASCII mode, `frame_messages: false` / narrow / whitespace fallbacks, and error dedupe regression after a folded process turn.

---

### Task 1: Info icon, notice title splitter, and notice card/inline renderers

**Files:**
- Modify: `plugins/tui/pi-plugin-tidy/src/icons.rs:25-51`
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/tools/message.rs`
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/tools/mod.rs:7-10`

**Interfaces:**
- Consumes: `TidyConfig`, `TidyUiState`, `TidyFrameOptions`, `render_tidy_frame_lines`, `tidy_frame_chrome_width`, `tidy_inner_pad_x`, `trim_blank_line_edges_with_offset`, `wrap_plain_lines`, `chip_labels` (existing in `plugins/tui/pi-plugin-tidy/src/`).
- Produces:
  - `crate::icons::MESSAGE_ICON_INFO: &str = "\u{f05a}"`
  - `crate::icons::MessageIconKind::Info` (returning `MESSAGE_ICON_INFO` from `message_icon`)
  - `pub(crate) fn split_notice_title_and_body(raw: &str) -> (String, String)` (normalizes CRLF and trims once inside the helper)
  - `pub(crate) fn render_tidy_notice_card(ui_state: &TidyUiState, cfg: &TidyConfig, index: usize, text: &str, width: usize, env: &TuiLayoutEnv<'_>, host: &dyn TuiHost) -> RenderedView`
  - `pub(crate) fn render_tidy_notice_inline(cfg: &TidyConfig, text: &str, width: usize, env: &TuiLayoutEnv<'_>, host: &dyn TuiHost) -> RenderedView`

- [ ] **Step 1: Write the failing unit test for `split_notice_title_and_body` in `plugins/tui/pi-plugin-tidy/src/tui/tools/message.rs`**

Add a `#[cfg(test)] mod tests` at the bottom of `plugins/tui/pi-plugin-tidy/src/tui/tools/message.rs`:

```rust
#[cfg(test)]
mod tests {
    use super::split_notice_title_and_body;

    #[test]
    fn split_notice_title_and_body_handles_blank_lines_crlf_and_long_head() {
        assert_eq!(
            split_notice_title_and_body("\r\n\r\nSession Info\r\n\r\nID: 1\r\n\r\n"),
            ("Session Info".to_string(), "ID: 1".to_string())
        );
        assert_eq!(
            split_notice_title_and_body("line one\nline two\n\nline three"),
            ("info".to_string(), "line one\nline two\n\nline three".to_string())
        );
        let long_head = "A".repeat(41);
        let long_input = format!("{long_head}\n\nbody text");
        assert_eq!(
            split_notice_title_and_body(&long_input),
            ("info".to_string(), long_input)
        );
        assert_eq!(
            split_notice_title_and_body("line one\nline two"),
            ("info".to_string(), "line one\nline two".to_string())
        );
    }
}
```

- [ ] **Step 2: Run the new unit test to verify it fails**

Run: `cargo test -p pi-plugin-tidy --features ratatui split_notice_title_and_body_handles_blank_lines_crlf_and_long_head`
Expected: FAIL with `unresolved import super::split_notice_title_and_body`.

- [ ] **Step 3: Implement `MESSAGE_ICON_INFO`, `MessageIconKind::Info`, `split_notice_title_and_body`, `render_tidy_notice_card`, `render_tidy_notice_inline`, and re-export**

1. In `plugins/tui/pi-plugin-tidy/src/icons.rs`:
   - Add `pub const MESSAGE_ICON_INFO: &str = "\u{f05a}"; // fa-info-circle`.
   - Add `Info` variant to `MessageIconKind` and map `MessageIconKind::Info => MESSAGE_ICON_INFO` in `message_icon`.
2. In `plugins/tui/pi-plugin-tidy/src/tui/tools/message.rs`:
   - `pub(crate) fn split_notice_title_and_body(raw: &str) -> (String, String)`:
     Normalize `\r\n` to `\n` and strip remaining `\r`, then trim leading/trailing whitespace. If `normalized.split_once("\n\n")` gives `(head, rest)` where `!head.is_empty() && !head.contains('\n') && head.chars().count() <= 40 && !rest.trim().is_empty()`, return `(head.to_string(), rest.trim().to_string())`; otherwise return `("info".to_string(), normalized)`.
   - `pub(crate) fn render_tidy_notice_card(ui_state: &TidyUiState, cfg: &TidyConfig, index: usize, text: &str, width: usize, env: &TuiLayoutEnv<'_>, host: &dyn TuiHost) -> RenderedView`:
     Follow `render_tidy_summary_card` (`message.rs:622-727`):
     - `theme = host.theme()`, `pad = 0`, `inner_pad_x = tidy_inner_pad_x(env)`, `ascii = env.icon_set == PresentationIconSet::Ascii || theme.ascii_only()`, `icons = cfg.icons && !ascii`, `available = width.max(6)`, `inner_w = available.saturating_sub(tidy_frame_chrome_width(inner_pad_x)).max(1)`.
     - `border_style = theme.fg(ThemeToken::Muted)`.
     - Split via `split_notice_title_and_body(text)` and normalize full copy payload via `text.replace("\r\n", "\n").replace('\r', "").trim().to_string()`.
     - Build `title_spans`: optional `format!("{} ", message_icon(MessageIconKind::Info))` when `icons`, plus `title`, both styled with `border_style`.
     - Render `body` via `host.render_markdown(&body, MarkdownOpts { width: Some(inner_w), padding_x: 0, padding_y: 0, code_block_indent: env.code_block_indent, default_style: Some(theme.fg(ThemeToken::CustomMessageText)), hyperlinks: env.hyperlinks, streaming: false, allow_mermaid: false, show_images: false, chip_prefix: None, run_middleware: false })`, then `trim_blank_line_edges_with_offset(md.lines)` (push `Line::default()` if empty).
     - Build `TidyFrameOptions::new(cfg.style, available, pad, border_style)` with `inner_pad_x`, `title_spans`, `copy_chip = Some((format!("notice:{index}"), copy_payload))`, `icons`, `ascii`, and `chip_copied = ui_state.active_copied_chip(Instant::now()).is_some_and(|(id, _)| id == chip_id)`.
     - Render via `render_tidy_frame_lines` and transform `md.host_attachments` with `opts.attachment_transform(leading_blank, Some(kept_md_rows))`.
   - `pub(crate) fn render_tidy_notice_inline(cfg: &TidyConfig, text: &str, width: usize, env: &TuiLayoutEnv<'_>, host: &dyn TuiHost) -> RenderedView`:
     Normalize `\r\n` to `\n`, trim, compute `ascii` and `icons`, prefix `"{} {trimmed}"` with `message_icon(MessageIconKind::Info)` when `icons`, wrap with `wrap_plain_lines(&display, theme.fg(ThemeToken::Dim), width.max(1))`, return `RenderedView` with empty `spots`, `scroll_regions`, `background_spans`, and `host_attachments: None`.
3. In `plugins/tui/pi-plugin-tidy/src/tui/tools/mod.rs`:
   - Re-export `render_tidy_notice_card` and `render_tidy_notice_inline` from `message`.

- [ ] **Step 4: Run the unit test to verify it passes**

Run: `cargo test -p pi-plugin-tidy --features ratatui split_notice_title_and_body_handles_blank_lines_crlf_and_long_head`
Expected: PASS (`1 passed; 0 failed`).

---

### Task 2: Wire `TidyTranscriptMiddleware` dispatch, caching, and integration tests

**Files:**
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/turns/middleware.rs:38-41,176-192,299-315,949-967`
- Modify: `plugins/tui/pi-plugin-tidy/src/tui/tests.rs`

**Interfaces:**
- Consumes: `render_tidy_notice_card`, `render_tidy_notice_inline` from `super::super::tools` (Task 1); `ACTION_COPY_CHIP` and `COPIED_CHIP` / `COPY_CHIP` (existing).
- Produces: complete `TranscriptEntryKind::Notice` rendering and caching in `TidyTranscriptMiddleware`.

- [ ] **Step 1: Write the failing integration tests in `plugins/tui/pi-plugin-tidy/src/tui/tests.rs`**

Add these focused tests right after `notice_remains_visible_after_folded_and_unfolded_process_turn`:

1. `multiline_notice_renders_as_card_with_title_and_copy_chip_in_rail_and_frame`:
   - Loop over `[TidyStyle::Rail, TidyStyle::Frame]` with `Notice("Session Info\n\nFile: a.jsonl\nID: session-1")`.
   - Assert top border spans `host.width`, starts with `"──"` (Rail) or `"╭─"` (Frame), contains `MESSAGE_ICON_INFO` and `"Session Info"`, and has bottom rule (`"──"` / `"╰─"`).
    - Assert body rows contain `"File: a.jsonl"` and `"ID: session-1"`, and there is exactly 1 `ACTION_COPY_CHIP` spot on row 0 whose column range lands on `COPY_CHIP` and whose `decode_copy_chip_payload(&spot.payload)` text equals the trimmed full notice text.
2. `multiline_notice_without_blank_line_header_falls_back_to_info_title`:
   - `Notice("Line 1\nLine 2")` with `TidyStyle::Frame`.
   - Assert top border contains `"info"` and body contains both `"Line 1"` and `"Line 2"`.
3. `single_line_notice_stays_unframed_with_and_without_icons`:
   - `Notice("Cache warmed: $0.002")` with `icons: true` and `icons: false`.
   - Assert rendered block has no `"──"`, `"╭─"`, `"╰─"`, or `"│"` chrome; contains `MESSAGE_ICON_INFO` when `icons: true` and does not contain it when `icons: false`.
4. `multiline_notice_card_uses_ascii_chrome_without_nerd_font_icons`:
   - Set `host.icon_set = PresentationIconSet::Ascii` with `Notice("Session Info\n\nID: session-1")` and `TidyStyle::Frame`.
   - Assert output does not contain `MESSAGE_ICON_INFO` or `COPY_CHIP`, contains `"Session Info"`, `"copy"`, and uses ASCII border glyphs.
5. `notice_edge_cases_whitespace_narrow_and_frame_messages_off_fall_back`:
   - Case A: `Notice("   \n  ")` falls back to `render_entry_default` (no frame chrome).
   - Case B: `Notice("Session Info\n\nID: 1")` with `host.width = 5` falls back without panicking and without frame chrome.
   - Case C: `Notice("Session Info\n\nID: 1")` with `frame_messages: false` falls back to `render_entry_default` (no `"──"` / `"╭─"` / `COPY_CHIP`).
6. `versioned_notice_card_copy_chip_click_refreshes_cache_to_copied_glyph`:
   - `Notice("Session Info\n\nID: session-1")` with `item_version: 1`.
   - Run layout, find the `ACTION_COPY_CHIP` spot on row 0, assert it shows `COPY_CHIP`.
   - Dispatch `TuiSpotEvent::Click` on that spot, re-run layout, assert row 0 at the spot now shows `COPIED_CHIP`.
7. `error_notices_still_dedupe_after_folded_process_turn`:
   - Completed process turn (User -> Assistant(tool call) -> Tool -> Assistant("Done.")) followed by two identical `Notice("Error: 429 rate limited")` with `is_error: true`.
   - With `collapse_turns: TidyCollapseTurns::AfterRun`, assert output contains `"▸ took"`, `"Done."`, `"error ×2"`, and does NOT contain `MESSAGE_ICON_INFO`.

- [ ] **Step 2: Run the new integration tests to verify they fail**

Run: `cargo test -p pi-plugin-tidy --features ratatui notice`
Expected: new tests FAIL because `TranscriptEntryKind::Notice` still falls through to `host.render_entry_default`.

- [ ] **Step 3: Wire `Notice` into `TidyTranscriptMiddleware` in `plugins/tui/pi-plugin-tidy/src/tui/turns/middleware.rs`**

1. Import `render_tidy_notice_card` and `render_tidy_notice_inline` from `super::super::tools`.
2. In `item_cache_key`:
   - Add `TranscriptEntryKind::Notice { .. }` to the `item_version != 0` allowed match list (hash a distinct tag, e.g. `7u8`, plus `entry.item_version` / `entry.meta_version` which are already hashed right above).
   - Add a fallback arm for unversioned `TranscriptEntryKind::Notice { text }` hashing `7u8` and `text`.
3. In `render_tidy_item`:
   - Match `TranscriptEntryKind::Notice { text } if cfg.frame_messages && width >= 6`:
     - Normalize/trim `let normalized = text.replace("\r\n", "\n").replace('\r', ""); let trimmed = normalized.trim();`
     - If `trimmed.is_empty()`, return `host.render_entry_default(index, width)`.
     - If `trimmed.contains('\n')`, return `Some(RenderedBlock::from_view(Some(index), render_tidy_notice_card(&self.ui_state, cfg, index, text, width, env, host)))`.
     - Otherwise return `Some(RenderedBlock::from_view(Some(index), render_tidy_notice_inline(cfg, text, width, env, host)))`.
   - Note: `dedupe_errors` at `middleware.rs:1477` remains untouched and runs before `render_tidy_item_cached`.

- [ ] **Step 4: Run crate tests, Clippy, format, and whitespace checks**

Run:
- `cargo test -p pi-plugin-tidy --features ratatui`
  Expected: all tests PASS (previous 67 + 8 new = 75 passed, 0 failed).
- `cargo clippy -p pi-plugin-tidy --features ratatui --all-targets -- -D warnings`
  Expected: exit 0 with no warnings.
- `cargo fmt --all -- --check && git diff --check`
  Expected: exit 0 with no output.

---

## Self-Review Check

- **Spec coverage:** Multi-line card (`render_tidy_notice_card`), title extraction (`split_notice_title_and_body`), `MESSAGE_ICON_INFO` (`icons.rs`), `ThemeToken::Muted`, `render_markdown` body, `copy_chip`, single-line unframed row (`render_tidy_notice_inline`), error dedupe preservation (`dedupe_errors`), `frame_messages` / `width < 6` / empty fallbacks, and `item_cache_key` versioned + unversioned arms are all mapped to Tasks 1 and 2.
- **Step clarity:** Every signature, file path, test name, and verification command is explicit; Task 2 consumes the exact function names produced by Task 1.
- **Type consistency:** `split_notice_title_and_body(raw: &str) -> (String, String)`, `render_tidy_notice_card(ui_state, cfg, index, text, width, env, host) -> RenderedView`, `render_tidy_notice_inline(cfg, text, width, env, host) -> RenderedView`.
- **Review Focus:** All 5 edge cases are pinned to concrete test names in Tasks 1 and 2.
- **Commit policy:** Commits are intentionally omitted from the task checklists until the user requests committing (leaving existing dirty `Cargo.lock` untouched).
