# TUI & Frontend Presentation Architecture

## Crate Responsibilities

| Crate | Purpose |
| --- | --- |
| `crates/pi-tui-sdk` | Plugin-facing Ratatui UI contracts (`TuiPlugin`, `TuiRegistry`, `TuiOverlayLauncher`, `TuiSurfaceFrame`) depending only on `ratatui-core` + `ratatui-widgets` (zero `crossterm` or terminal I/O) |
| `crates/pi-tui-kit` | Reusable theme engine, `RgbColor`, `TerminalAppearance`, diff rendering, scrollbar primitives, and screen-space text selection |
| `crates/pi-markdown` | Standalone incremental Markdown parser/mender (`mend`), syntax highlighter, inline/display LaTeX renderer, Mermaid ASCII diagram renderer, and `StreamingMarkdownCache` |
| `crates/pi-tui-runtime` | Generic Ratatui TUI engine over `SessionPort` (`LocalSessionPort` / `RpcClientSessionPort`), raw VT input decoder (`InputStream` + `termina`), transcript layout cache, composer, selectors, and approval modals |
| `plugins/tui/pi-plugin-tidy` & `pi-plugin-starline` | Built-in first-party Ratatui TUI chrome/layout plugins registered automatically into `TuiRegistry` |
| `apps/pi-cli` | Thin CLI entrypoint parsing flags, enforcing the zero-Node native fast path, and mounting `pi-tui-runtime` |

## Rendering & Input Invariants

1. **Frontend-Agnostic `Presentation` IR:** Tool plugins register `ToolPresenter` implementations
   producing semantic `Presentation` trees (`FrameStyle`, `StatusIcon`, `ViewLine`, `ViewBlock`).
   `pi-coding::builtin_tool_presenters()` exposes the exact same presenters (`read`, `write`,
   `edit`, `hashline_edit`, `bash`, `powershell`, `grep`, `find`, `ls`, `codemode`, `schedule`,
   `memory`, `session_search`, `skills_list`, `skill_view`, `skill_manage`, `tool_search`) for live
   TUI, remote `pi attach`, history viewers, and benchmarks.
2. **Incremental Markdown & Layout Caching:** `StreamingMarkdownCache` caches settled Markdown
   blocks and re-parses only the volatile streaming tail. Chrome/popover ticks increment
   `chrome_ui_revision` without invalidating transcript layout caches.
3. **Single-Owner VT Input Decoding:** `crates/pi-tui-runtime/src/platform/input.rs` decodes raw
   terminal bytes once via `termina::Parser` plus `modifyOtherKeys` / legacy `Shift+Enter` fallbacks,
   preserving raw bytes for JS extension UI components while preventing escape-sequence splits.
4. **2D PTY Verification:** `conformance/legacy-pi-core/drivers/pty_driver.py` drives the real `pi`
   binary inside a Unix PTY backed by mandatory `pyte` 2D VT screen emulation, replying to DSR
   (`\x1b[6n`), DA1 (`\x1b[c`), and OSC 10/11 color queries.
