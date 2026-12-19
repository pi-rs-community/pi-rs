# Tidy Notice Cards Design

**Date:** 2026-12-19
**Status:** Draft — awaiting approval
**Size:** Small change (`plugins/tui/pi-plugin-tidy` only)

## Intent & Why

After fixing `derive_turns` so `TranscriptEntryKind::Notice` is no longer swallowed by folded turns, `/session`, `/help`, and multi-line `PluginNotice` entries appear in `tidy`, but they still fall through to `host.render_entry_default` as dim plain text (`apps/pi-cli/src/tui/ui/view/rich_items.rs:138-159`). Every other surface in `tidy` (user, assistant, tool, shell, compaction, branch, custom message, error) uses consistent `rail` / `frame` chrome via `render_tidy_frame_lines`.

Wrapping multi-line informational notices in a compact tidy card makes `/session` and `/help` visually consistent and easy to copy, while keeping frequent single-line notices (such as `Cache warmed` / `Cache miss`) unframed avoids cluttering the transcript.

## Goals, Non-Goals & Anti-Goals

- **Goals**
  - Render multi-line non-error `Notice` entries as tidy cards using `TidyFrameOptions` / `render_tidy_frame_lines`, honoring `tidy.style` (`rail` / `frame`), `tidy.icons`, `tidy.frameMessages`, `inner_pad_x`, ASCII fallback, and a clickable copy chip.
  - Extract a single-line header automatically when the notice uses the existing `"Title\n\nBody"` shape (e.g. `"Session Info\n\n..."`, `"Commands\n\n..."`); otherwise fall back to `"info"`.
  - Keep single-line non-error `Notice` entries lightweight (unframed dim row, with an optional info glyph when icons are enabled).
  - Preserve existing error `Notice` handling (`dedupe_errors` + `render_tidy_error_card` with `error` / `error ×N`).
  - Include `TranscriptEntryKind::Notice` in `TidyTranscriptMiddleware::item_cache_key`.
- **Non-Goals**
  - No changes to `crates/pi-plugin`, `NATIVE_PLUGIN_ABI_VERSION`, or `apps/pi-cli`.
  - No new `tidy.*` settings key (reuse `frameMessages`, `style`, and `icons`).
  - No collapsible folding or regex-based `Key: Value` column alignment in this change.
- **Anti-Goals**
  - Do not box single-line cache telemetry notices (`Cache warmed`, `Cache miss`).
  - Do not regress error deduplication (`error ×N`), `clean_copy` border stripping, or post-turn notice visibility outside open-turn rails.

## Constraints

- Changes stay inside `plugins/tui/pi-plugin-tidy`.
- `apps/pi-cli/src/markdown/parser.rs:548-551` emits `\n` for both `SoftBreak` and `HardBreak`, so `host.render_markdown` preserves `/session`'s line-by-line layout while styling `/help`'s bullet list and inline code spans.
- `apps/pi-cli/src/tui/model/state.rs:2546-2556` only maps `NoticeLevel::Error` to `meta.is_error`, so `Info` and `Warning` plugin notices are indistinguishable inside `pi-plugin-tidy` under this approach.

## Approaches

- **Approach A (chosen): Tiered rendering purely inside `pi-plugin-tidy`.** Multi-line non-error notices become cards, single-line non-error notices stay unframed rows, and error notices keep `error ×N`. Zero ABI or `apps/pi-cli` churn; trades off `Warning` vs `Info` color distinction and relies on the `"Title\n\nBody"` convention.
- **Approach B (not chosen): Add `notice_level` / `notice_title` metadata to `pi-plugin` and `apps/pi-cli`.** Enables distinct warning styling and explicit titles across frontends, but requires a public contract change and `NATIVE_PLUGIN_ABI_VERSION` bump. Deferred until warning/info separation is actually needed.
- **Approach C (dropped): Box every `Notice`, including single-line cache notices.** Rejected because frequent 1-line notices would fill the transcript with borders.

## Design (Approach A)

1. **Dispatch & guardrails** (`plugins/tui/pi-plugin-tidy/src/tui/turns/middleware.rs`):
   - `dedupe_errors` stays ahead of `render_tidy_item_cached`, so error notices continue flowing into `render_tidy_error_card`.
   - For non-error `TranscriptEntryKind::Notice { text }` when `cfg.frame_messages && width >= 6`:
     - Empty/whitespace-only text falls back to `host.render_entry_default(index, width)`.
     - Multi-line text (`trimmed.contains('\n')`) renders via `render_tidy_notice_card`.
     - Single-line text renders via `render_tidy_notice_inline`.
   - When `!cfg.frame_messages || width < 6`, fall back to `host.render_entry_default(index, width)` (matching `Shell`, `CompactionSummary`, and `BranchSummary`).
2. **Title extraction**:
   - Trim leading/trailing whitespace of `text`.
   - If `trimmed.split_once("\n\n")` yields `(head, rest)` where `!head.is_empty() && !head.contains('\n') && head.chars().count() <= 40 && !rest.trim().is_empty()`, use `head` as the title and `rest.trim()` as the body.
   - Otherwise use `"info"` as the title and `trimmed` as the body.
3. **Multi-line card (`render_tidy_notice_card`)** (`plugins/tui/pi-plugin-tidy/src/tui/tools/message.rs`):
   - Add `MESSAGE_ICON_INFO = "\u{f05a}"` (`fa-info-circle`) and `MessageIconKind::Info` in `plugins/tui/pi-plugin-tidy/src/icons.rs`.
   - Use `ThemeToken::Muted` for border, icon, and title (`my call`: calmer than `accent`/`warning`, readable across themes).
   - Render body via `host.render_markdown` (`width: Some(inner_w)`, `padding_x: 0`, `padding_y: 0`, `default_style: Some(theme.fg(ThemeToken::CustomMessageText))`, `hyperlinks: env.hyperlinks`, `streaming: false`, `allow_mermaid: false`, `show_images: false`, `chip_prefix: None`, `run_middleware: false`) (`my call`: matches `render_tidy_summary_card`, keeps `/session` lines intact and styles `/help` markdown).
   - Attach `copy_chip = Some((format!("notice:{index}"), trimmed.to_string()))` (`my call`: enables click-copy of the full original notice text using existing `ACTION_COPY_CHIP`).
   - Pass `opts` through `render_tidy_frame_lines` and transform `host_attachments` just like `render_tidy_summary_card`.
4. **Single-line row (`render_tidy_notice_inline`)**:
   - Unframed row wrapped to `width` with `ThemeToken::Dim` (matching stock `rich_items.rs:148`).
   - Prefix with `"{MESSAGE_ICON_INFO} "` when `cfg.icons && !ascii` (`my call`: subtle visual tie to info cards without border noise).
5. **Caching**:
   - Add `TranscriptEntryKind::Notice { .. }` to `item_cache_key` in `middleware.rs`: include in the O(1) `item_version != 0` arm and add a content-hashing fallback arm for unversioned test entries. `copied_chip_id` is already part of `compute_cache_epoch`.

## Left to the Builder

- Exact helper factoring and doc comments inside `plugins/tui/pi-plugin-tidy/src/tui/tools/message.rs`.
- Targeted unit tests in `plugins/tui/pi-plugin-tidy/src/tui/tests.rs` covering:
  - `"Session Info\n\n..."` card in both `rail` and `frame` styles with title extraction and copy-chip spot position.
  - Multi-line notice without a blank-line title falling back to `"info"`.
  - Single-line notice staying unframed with icons on and off.
  - `frame_messages: false` falling back to `render_entry_default`.
  - Existing error `Notice` dedupe (`error ×2`) and `notice_remains_visible_after_folded_and_unfolded_process_turn` remaining green.
