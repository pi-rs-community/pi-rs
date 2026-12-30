# pi-rs agent guide

## Mission

Build `pi-rs` into a production-quality Rust implementation of the current Pi coding-agent
product. Match observable Pi behavior where it is intentional, while keeping the Rust design
plugin-first, generation-based, and strongly typed. The target is a usable CLI/TUI product, not
only a library port.

Treat `legacy/pi` as the local behavior oracle. User-visible behavior, the Pi v4 session wire format,
hook contracts, commands, session rules, and resource precedence follow its current TypeScript
source by default. Verify that source before claiming Pi compatibility; do not implement from
memory or from an older Pi shape. Record any deliberate divergence in
[`docs/architecture/README.md`](docs/architecture/README.md) and [`docs/adr/`](docs/adr/0001-pi-rs-2.0-platform-architecture.md).

## Breaking changes

`pi-rs` is an exploratory project. Breaking changes are allowed and preferred over carrying
accidental complexity:

- Rust public APIs, crate boundaries, module layout, type names, the native plugin ABI, and
  `pi-rs`-internal formats may change freely when the result is simpler or better owned.
- Update every in-workspace caller, test, and doc in the same change. Do not add deprecation
  shims, compatibility aliases, legacy re-exports, or dual code paths for old shapes.
- Bump version constants (for example `NATIVE_PLUGIN_ABI_VERSION`) when a contract changes, but do
  not preserve the previous contract.
- Pi conformance (see [Mission](#mission)) is a product goal, not a compatibility constraint.

## Context pointers

- **Architecture changes (Spec/ADR-first):** read
  [`docs/architecture/README.md`](docs/architecture/README.md) (and the relevant topic guide under
  `docs/architecture/` plus [`docs/adr/`](docs/adr/0001-pi-rs-2.0-platform-architecture.md)) before
  changing cross-crate boundaries, plugin lifecycles, runtime generations, prompt assembly, event
  ordering, model selection, or session persistence.
- **CLI/TUI changes:** read [`apps/pi-cli/README.md`](apps/pi-cli/README.md) and
  [`docs/architecture/tui.md`](docs/architecture/tui.md) before changing terminal modes, input
  behavior, commands, transcript rendering, scrolling, selection, or status presentation.
- **Native plugins (Stable C-ABI v1):** read
  [`crates/pi-plugin-manager/docs/native.md`](crates/pi-plugin-manager/docs/native.md) and
  [`docs/architecture/plugins.md`](docs/architecture/plugins.md) before changing `pi-plugin-abi`,
  export macros, descriptors, manifests, compatibility checks, discovery, or library lifetime.
- **Archived 1.x snapshots:** historical plans and status snapshots live under `docs/archive/`.
  Derive current status from code, ADRs, and tests rather than historical milestone notes.

## Architectural invariants

### Boundaries

- Dependencies point inward. `pi-core` owns foundational values; `pi-plugin` owns executable
  contracts (`Plugin`, `Tool`, `Command`, `Presentation` IR, `FrozenRegistries`), not product policy,
  filesystem discovery, vendor routing, session storage, or terminal setup/event-loop ownership.
- Terminal setup, alternate-screen control, raw input decoding, clipboard/OSC emission, and the
  Ratatui draw loop stay in `crates/pi-tui-runtime` + `apps/pi-cli`, a thin, plugin-agnostic terminal
  shell. First-party (`pi-plugin-tidy`, `pi-plugin-starline`) and external native TUI plugins
  implement `pi_tui_sdk::TuiPlugin` (`ratatui-core` + `ratatui-widgets`, no `crossterm` or terminal
  I/O).
- Put policy in the module that owns the concept. Keep app wiring thin; avoid command-name,
  provider-name, tool-name, or skill-name switches in generic runtimes.

### Plugins and reload

- Use one `pi_plugin::Plugin` instance for Agent/tool/command and Session lifecycle callbacks.
  Keep provider/catalog plugins (`pi_provider_core::ProviderPlugin`) independent.
- Registration happens while building a generation. Registries are immutable after publication,
  duplicate identities fail construction, and hooks run in registration order.
- Every product plugin must be reloadable through a factory-backed next generation. Prepare and
  validate the complete generation before swapping it; a failed reload keeps the previous
  generation intact. Never mutate live registries in place.
- External binary dynamic libraries export Stable C-ABI v1 (`pi_plugin_vtable_v1` via
  `crates/pi-plugin-abi` + `#[pi::native_plugin]`) and load through `CAbiPluginAdapter` with
  content-hashed staging and `catch_unwind` isolation.
- Provider plugins own provider implementations, routing overlays, and their model catalog entries.
  Keep the frozen `ModelRuntime` as the generation-local query surface (and cached across subagent
  generations via `WorkspaceGenerationCache`).
- `SkillsPlugin` (`pi-plugin-skills`) owns skill roots, 4 KiB frontmatter discovery, lazy body
  loading, collisions, `skills_list`/`skill_view`/`skill_manage` tools, and `/skill:<name>` commands.
  Generic resources and prompt assembly remain skill-agnostic.

### Domain composition

- `crates/pi` (with `crates/pi-macros`) owns the single-crate, domain-neutral programmable SDK
  (`Client`, `Catalog`, `Agent`, `AgentHarness`, `#[pi::tool]`), free of Project or Workspace APIs.
  `domains/coding` owns Coding defaults, local disk discovery, and Coding-specific plugins under
  `domains/coding/plugins/` (including `pi-plugin-workspace` for Projects/worktrees and local
  filesystem/shell tools); apps enter through `pi-coding`.
- Keep generic runtime/session Modules independent of Coding discovery and defaults. Inject
  prompt, shell and compaction strategies through their existing Interfaces.
- Cross-domain providers and generic orchestration features remain independently reusable under `plugins/`.

### Models and prompts

- `models.json` owns registered model/provider catalog and request routing. Keep credentials and
  environment expansion request-time only.
- Initial model priority is explicit request, restorable session model, catalog default, then
  runtime fallback. Keep this policy in `SessionOptions` / `InitialModelRequest`, outside the
  catalog loader.
- Generation-time prompt changes flow through plugin hooks. Prompt contributions are run-local and
  must not mutate the reusable base prompt.

### Sessions

- `<agent_dir>/sessions.db` (`pi-session-store` `sqlite` WAL mode with writer leases and lazy one-time legacy `.jsonl` auto-import) is the primary local session repository, while preserving the Pi v4 JSONL schema, shared mutation sequence, tree/lane semantics, import/export fidelity, and provider projection rules. Unknown agent-message wire extensions must survive replay.
- A new `Session` exists in memory immediately, and its journal materializes on the first
  user or assistant message (`message_end`). Quit-before-prompt and shell-only use leave no resume
  entry. Reloading an unsaved session reuses its in-memory `SessionStore`; an unsaved session cannot be forked.
- Persist every assistant tool call with its matching tool result before the next provider request.
  Recovery and context projection must never emit a dangling tool call.
- Session plugins receive lifecycle events; executable plugin code and resources are rebuilt, not
  deserialized from session data.

### Product UI

- Drive every frontend mode from the same `Session` / `SessionManager` runtime and semantic product-event stream.
  Provider errors, tool failures, queues, reloads, and resumed history must remain visible without
  writing application output outside the TUI renderer.
- Fullscreen alternate-screen mode is the default. Preserve main-screen opt-out, Unicode/IME input,
  copy selection, transcript scrolling, registered `/model`, `/resume`, and `/skill:` selectors,
  and shell shorthand.
- Keep user, assistant, tool, error, and working entries semantically distinct while using shared
  spacing and alignment rules. Prefer tests of layout relationships over terminal-specific pixel
  assumptions.

## Open boundaries

- Project native plugins use the existing project trust service before loading; future project
  settings and packages must consume that same decision. Match Pi by leaving
  `AGENTS.md`/`CLAUDE.md` context discovery independent of trust; trust gates project `.pi`
  resources and project skills, not tool execution.
- Filesystem tools follow Pi path semantics: resolve relative paths from cwd, expand `~`, and allow
  absolute or parent-relative paths outside cwd. Operating-system permissions are the boundary;
  do not introduce a `readable_roots` sandbox as part of project trust.
- The reducer reconstructs interrupted session state, but full operation replay/recovery execution
  orchestration is still separate from the live runtime.
- Native plugin release manifests and install intents support optional pinned SHA-256 and Ed25519
  signature verification over HTTPS-enforced redirects, while a hosted remote registry and automatic
  update/rollback remain out of scope.

## Change workflow (Spec & ADR-first)

1. For architectural or cross-crate changes, write or update a focused spec or ADR under
   `docs/adr/` and check the owning guide under `docs/architecture/` before touching code. Locate
   the owning Rust module and (for Pi parity) the matching `legacy/pi` source, stating whether the
   change is conformance or a deliberate divergence.
2. Write or identify a focused failing regression test (TDD RED) at the owning seam. For
   cross-layer behavior, add the smallest integration test that proves the handoff between layers.
3. Implement in the deepest owning module, then adapt outward (see
   [Breaking changes](#breaking-changes)). Preserve unrelated work in the worktree.
4. Update the owning guide under `docs/architecture/` (and add an ADR under `docs/adr/` for major
   trade-offs) when an architectural invariant, lifecycle, persistence rule, or Pi divergence
   changes, then run `python3 scripts/check-doc-links.py`.
5. Validate proportionally, starting at the owning seam and expanding only when the change invalidates
   broader evidence:

   - **Iteration:** run the smallest regression that exercises the edited interface, plus a targeted
     `cargo check -p <package>` when compilation coverage is useful. Keep this loop fast.
   - **Default completion (and feature/intermediate commits):** run affected-package tests (for
     example `cargo test -p pi-cli` for CLI/product-TUI unit suites, `cargo test -p pi-tui-runtime`
     for pure TUI runtime unit suites, and `cargo test -p pi-cli-integration-tests` for cross-binary
     launcher/daemon/mux integration suites) and targeted Clippy for changed Rust packages, then
     `cargo fmt --all -- --check` and `git diff --check`. If `packages/pi` changed, run its typecheck
     and relevant Node tests. Add native-bridge or PTY checks only when the Node/NAPI or terminal UI
     seam changed.
   - **Documentation only:** use `git diff --check` plus relevant link/path or generated-doc checks. Rust
     tests are not required unless the documentation change accompanies executable behavior.
   - **Main branch / PR / merge / broad impact:** before a requested commit/push/merge directly on
     `main`, before a PR/release, when the user requests full tests, or after changing
     foundational/public contracts, session wire or persistence, generation lifecycle, native
     ABI/loading, workspace dependency/features, or another seam with broad transitive impact
     (excluding documentation-only changes), run `cargo test --workspace` (prefer `--no-fail-fast`
     when triaging failures so all failing targets surface in one pass), targeted Clippy on changed
     packages, `cargo fmt --all -- --check`, and `git diff --check`. Also expand to full when
     focused evidence suggests spillover. Run full workspace Clippy
     (`cargo clippy --workspace --all-targets -- -D warnings`) before a release or when explicitly
     requested; otherwise CI remains the authoritative full-workspace Clippy gate.

   A successful check remains valid across follow-up turns while its code inputs, configuration, and
   toolchain are unchanged. Rerun only checks invalidated by later edits; do not mechanically repeat a
   green full-workspace run for an unrelated follow-up. Report which tier ran and any broader gates not
   run. CI remains the authoritative full-workspace gate.

   The full release / CI gates are:

   ```text
   cargo fmt --all -- --check
   cargo test --workspace
   cargo clippy --workspace --all-targets -- -D warnings
   git diff --check
   ```

For real-provider checks, keep credentials out of source, logs, fixtures, and distribution
artifacts. Deterministic scripted-provider tests remain the default validation path.

<!-- gitnexus:start -->
# GitNexus — Code Intelligence

This project is indexed by GitNexus as **pi-rs** (27449 symbols, 81537 relationships, 634 execution flows).

> Index stale? Run `node .gitnexus/run.cjs analyze --index-only` from the project root — it auto-selects an available runner. No `.gitnexus/run.cjs` yet? Bootstrap with `npx`, `bunx`, or `pnpm dlx` — e.g. `bunx gitnexus@latest analyze` (npm 11 npx crash; #1939).

## Always Do

- **MUST run impact before editing.** Use `impact({target: "symbolName", direction: "upstream"})` or `node .gitnexus/run.cjs impact "symbolName" --direction upstream --repo .`; report callers, processes, and risk. Never substitute grep for graph analysis.
- **MUST analyze graph changes before committing.** Use `detect_changes({scope: "all"})` (MCP) or `node .gitnexus/run.cjs detect-changes --scope all --repo .` (CLI fallback). `partial: true` or `truncated: true` is not a clean check — a zero means unseen, not unaffected; re-run it. For regression review: `detect_changes({scope: "compare", base_ref: "main"})` or `node .gitnexus/run.cjs detect-changes --scope compare --base-ref "main" --repo .`.
- MUST warn on HIGH/CRITICAL `risk` pre-edit; never use `riskSharedAxes` to waive a HIGH/CRITICAL `risk` warning. Compare File/symbol: MCP File omits axes; Graph-RAG expands File.
- **MUST treat `risk: UNKNOWN` as unresolved, not as low.** An empty caller set is not evidence the symbol is unused — it can also mean the callers are not resolvable by the index (plain-object property access, dynamic dispatch, cross-language calls). `impact` pairs `UNKNOWN` with a `riskNote` saying so. Confirm with a text search before treating the symbol as safe to change or delete; do not proceed on the strength of a zero.
- **MUST use `query({search_query: "concept"})` for concepts/flows, `context({name: "symbolName"})` for a named symbol, or `impact` for blast radius, on read-only callers, dependencies, imports, or execution flow.** Graph first; text search only for empty/`UNKNOWN`/literals.
- For security review, `explain({target: "fileOrSymbol"})` lists taint findings (source→sink flows; needs `analyze --pdg`).

## Never Do

- NEVER edit a function, class, or method before MCP/CLI impact analysis.
- NEVER ignore HIGH or CRITICAL risk warnings from impact analysis, and never read `UNKNOWN` as an all-clear — it means the walk could not answer, which is the one verdict that requires confirming by other means.
- NEVER rename symbols with find-and-replace — use `rename` which understands the call graph.
- NEVER commit before MCP/CLI graph change analysis.

## Resources

| Resource | Use for |
| --- | --- |
| `gitnexus://repo/pi-rs/context` | Codebase overview, check index freshness |
| `gitnexus://repo/pi-rs/clusters` | All functional areas |
| `gitnexus://repo/pi-rs/processes` | All execution flows |
| `gitnexus://repo/pi-rs/process/{name}` | Step-by-step execution trace |

## CLI

| Task | Read this skill file |
| --- | --- |
| Understand architecture / "How does X work?" | `.claude/skills/gitnexus-exploring/SKILL.md` |
| Blast radius / "What breaks if I change X?" | `.claude/skills/gitnexus-impact-analysis/SKILL.md` |
| Trace bugs / "Why is X failing?" | `.claude/skills/gitnexus-debugging/SKILL.md` |
| Rename / extract / split / refactor | `.claude/skills/gitnexus-refactoring/SKILL.md` |
| Tools, resources, schema reference | `.claude/skills/gitnexus-guide/SKILL.md` |
| Index, status, clean, wiki CLI commands | `.claude/skills/gitnexus-cli/SKILL.md` |

<!-- gitnexus:end -->
