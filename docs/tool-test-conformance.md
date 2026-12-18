# Built-in tool test conformance

The behavior oracle is the local `legacy/pi` checkout, not a historical test
count. Each built-in tool crate owns its executable Rust regressions, and shared
declaration/replay contracts live in
[`domains/coding/tests/builtin_tool_contracts.rs`](../domains/coding/tests/builtin_tool_contracts.rs).

## Scope

Built-in tool coverage spans read streaming, path resolution, truncation,
edit/diff, file mutation ordering, search operations, shell/PowerShell,
strict-declaration contracts, and tool-result images. Agent orchestration,
provider adapters, and TUI rendering retain their independently owned suites.
The CLI image-caller cases live in CLI input tests, and shared image processing
suites live in `pi-media`.

The scope distinguishes `diff.test.ts` (interactive ANSI diff rendering) and
`edit-tool-no-full-redraw.test.ts` (TUI redraw) from `edit-diff-window.test.ts`
(the tool's returned diff). Clipboard adapters, terminal-width/rendering suites,
queued-input/request-image policy, dynamic tool selection, and deferred tool
search are separate frontend/session contracts. `tools-manager.test.ts` tests
installing external rg/fd release binaries; Rust's native grep/find engines do
not run that installer. These exclusions do not exempt the corresponding tool
outputs, cancellation, or environment-independence behavior.

## Test seams

- Tool arguments and behavior: `Tool::prepare_arguments`, `validate_arguments`,
  `execute`, and returned content/structured output/error information.
- Filesystem effects: isolated temporary directories, exact bytes after edits,
  symlink/hardlink behavior, and shared edit/write mutation ordering.
- Shell behavior: real subprocesses and the existing shell execution seam,
  cancellation, exit/stream settlement, retained output, and Unicode boundaries.
- Resource bounds: streaming and bounded-diff regressions must detect buffering
  the entire large input; a truncated response alone is not sufficient evidence.
- Product handoff: registered model policy, result-hook ordering, persisted tool
  results, and the subsequent deterministic provider request where needed.

Use the TypeScript source and assertions to establish expected behavior. Do not
regenerate expectations from Rust's current output, weaken assertions to make a
port green, or call a similarly named test proof of equivalent coverage.

## Checking

Normal Cargo tests need neither Node nor a legacy checkout:

```sh
cargo test -p pi-coding --test builtin_tool_contracts
```

The workspace test suite runs the owning crate tests; the `tool-platforms` CI
job additionally runs tool/support/media packages on macOS and Windows.
Windows-only regressions are not considered exercised by a successful Unix run.

## Representation and platform boundaries

Rust has typed executable tools rather than JavaScript function-object wrappers.
JS callback identity and optional `operations` object shapes therefore do not
have literal Rust equivalents; their observable effects should be tested at the
existing Rust seam instead. Where only the absent adapter API is tested, the
inventory must name that fact explicitly. Rust strings cannot hold isolated
UTF-16 surrogate halves; valid Unicode output/truncation remains applicable.

One mixed `tools.test.ts` case checks both a text-only model's image result and
collapsed/expanded `ToolExecutionComponent` warnings. Its mapping covers the
retained image, clean model-facing text, and warning metadata. The terminal
render assertions are explicitly outside this tool-level inventory, not claimed
as completed TUI parity.

Heap limits expressed through Node's V8 flags cannot be copied as Rust flags.
The equivalent regression must constrain or account for the Rust operation's
working memory while still testing the same large-input behavior. Two public-tool
child-process regressions enforce live Rust-allocation budgets above their
initialized-runtime baseline: reading a 200 MiB sparse single-line file under
32 MiB, and editing a 20,000,011-byte LF/ASCII file under 96 MiB. The edit case
checks the exact total length, middle replacement, and both 100,000-line filler
halves. These are not RSS/V8 measurements or a guarantee for every large Unicode
or CRLF edit. The edit red/green comparison already had windowed diffing: it
demonstrates the additional ownership/allocation fixes, not an isolated comparison
of full-file and windowed diff algorithms.

Different image encoders need not produce identical PNG/JPEG bytes: image dimensions,
format, policy, notes, omission/preservation, and content ordering are the
observable contracts.

The Rust-only opt-in `hashline-edit` tool has additional regressions, including
stale-tag rejection. Those tests complement this inventory; they do not count as
coverage for a missing legacy case.
