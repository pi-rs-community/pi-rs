# Tech-Debt Tranche 3: Option B Dependency/Time/Lock Migration, Test Relocation & Doc Hygiene Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Execute Option B dependency modernization (`fs2` → Rust 1.101 `std::fs::File::lock`; `chrono` + `chrono-tz` + `croner` + `time` → `jiff` 0.2 + owned 5-field POSIX cron + `pi_core::time`; normalized workspace manifests; full `cargo-deny` enforcement; slimmed `packages/pi` Zod checks) (`F027`, `OQ7`), relocate CLI and TUI unit tests back to `apps/pi-cli` and `crates/pi-tui-runtime` while removing timing flakes (`F028`), reconcile all 2.0 documentation (`F029`, `OQ2`), and remove leftover 1.x artifacts (`F030`).

**Architecture:** Introduce a small `pi_core::fs_lock` wrapper around standard-library `File::{lock, lock_shared, try_lock, unlock}` to eliminate `fs2`; adopt `jiff = "0.2"` across all calendar/timezone crates plus a self-contained 5-field POSIX cron engine in `pi-plugin-schedule`; normalize every workspace `Cargo.toml` and complete `deny.toml` (`advisories`, `bans`, `licenses`, `sources`); partition `tests/cli-integration` along the inward dependency boundary (`crates/pi-tui-runtime/tests` vs `apps/pi-cli/tests` vs cross-binary `tests/cli-integration`); and refresh docs and dead fields in place.

**Tech Stack:** Rust 2024 (`1.101` std `File::lock`), `jiff` 0.2, `proptest`, `cargo-deny`, TypeScript (`packages/pi`).

**Spec:** `docs/superpowers/specs/2026-12-30-tech-debt-zero-overhaul-design.md`

## Global Constraints

- Execute in an isolated git worktree (`superpowers:using-git-worktrees`) branched after Tranche 2.
- Run GitNexus `impact` before modifying cross-module symbols and `detect-changes --scope all --repo .` before every commit.
- Run **only** affected-crate targeted checks per task (`cargo test -p <crate>`, `cargo clippy -p <crate> --all-targets -- -D warnings`, `cargo fmt --all -- --check`, `git diff --check`). Task 6 (documentation-only) runs zero Rust compile/test commands (`python3 scripts/check-doc-links.py` + `git diff --check` only). Never run `vue-tsc` or routine `--workspace` suites (`RULE[user_global]`).
- `cargo test -p pi --test integration dependency_graph` MUST pass after Task 4 (`crates/pi-tui-runtime` must have zero `domains/*` or `plugins/*` dev-dependencies).
- Confirm `.npmrc` points to `https://registry.npmjs.org/` if `packages/pi/package-lock.json` is updated (`RULE[user_global]`).

## Review Focus

- **Non-blocking `File::try_lock` contention error mapping across Unix and Windows:** Replacing `fs2::FileExt::try_lock_exclusive` with `std::fs::File::try_lock` returns `Result<(), std::fs::TryLockError>` (`TryLockError::WouldBlock` vs `TryLockError::Error(io::Error)`), not `io::Result<()>`; every lock site must classify `WouldBlock` identically to the prior contention path. Pinned in Task 1.
- **POSIX cron `dom` + `dow` OR-rule, month-end (`Feb 29`), and DST spring-forward (`02:30` skipped hour) / fall-back (`01:30` repeated hour) in `jiff`:** When neither field 3 (`dom`) nor field 5 (`dow`) is `*`, POSIX cron matches if *either* matches; when one is `*`, both must match; and advancing across DST gaps must select the valid next wall-clock occurrence in the configured IANA timezone without infinite loops. Pinned in Task 2.
- **Budget window monthly/weekly rollover across DST boundaries in `pi-plugin-budget` and quiet-hours crossing midnight in `pi-daemon-store`:** `jiff::Zoned` calendar arithmetic (`Span::new().months(1)` / `.days(7)`) must match all existing Shanghai and New York timezone boundary fixtures. Pinned in Task 2.
- **Accidental `domains/coding` or `plugins/tui/*` import inside `crates/pi-tui-runtime/tests/`:** Must be caught immediately by `cargo test -p pi --test integration dependency_graph`. Pinned in Task 4.
- **SQLite covering-index regression after removing the `< 2ms` wall-clock assertion in `sqlite_repo.rs`:** `EXPLAIN QUERY PLAN` must deterministically assert `USING COVERING INDEX idx_sessions_top_updated` with zero timing sensitivity. Pinned in Task 4.

---

## File Structure

- `crates/pi-core/src/{fs_lock.rs,lib.rs}` and all 10 `fs2`-consuming crates (`crates/pi-mcp`, `domains/daemon`, `domains/daemon/store`, `domains/daemon/plugins/features/pi-plugin-schedule`, `domains/coding`, `domains/coding/settings`, `domains/coding/workspace`, `plugins/providers/pi-wire-openai`, `plugins/features/pi-plugin-memory`, `plugins/features/pi-plugin-mcp`) — Std `File::lock` migration (`F027`).
- `Cargo.toml`, `crates/pi-tui-runtime`, `domains/daemon`, `domains/daemon/store`, `domains/daemon/plugins/features/pi-plugin-schedule`, `plugins/tui/pi-plugin-tidy`, `plugins/features/{pi-plugin-memory,pi-plugin-session-search,pi-plugin-budget,pi-plugin-mcp}`, `crates/pi-mcp` — `chrono` + `chrono-tz` + `croner` + `time` → `jiff` 0.2 + `pi_core::time` + 5-field POSIX cron (`F027`).
- Workspace `Cargo.toml` + all member `Cargo.toml` files, `deny.toml`, `.github/workflows/ci.yml`, `packages/pi/{package.json,package-lock.json,src/protocol/presentation.ts,src/protocol/ui-frame.ts}`, `crates/pi-provider/`, `crates/pi-macros/src/plugin_macros.rs`, `domains/daemon/src/runtime/mod.rs`, `crates/pi-tui-runtime/src/commands/registry.rs` — Manifest normalization, full `cargo-deny` policy, slimmed `packages/pi` Zod checks (`OQ7`), and dead-artifact cleanup (`F027`, `F030`).
- `crates/pi-tui-runtime/{Cargo.toml,tests/**}`, `apps/pi-cli/{Cargo.toml,src/lib.rs,tests/cli_unit/**,tests/tui/**}`, `tests/cli-integration/{Cargo.toml,tests/**}`, `crates/pi-session-store/tests/sqlite_repo.rs`, `bindings/pi-napi/src/lib.rs` — Option B unit-test relocation, feature-gated `test_support`, covering-index query-plan assertion, and NAPI unit tests (`F028`).
- `README.md`, `README.zh-CN.md`, `AGENTS.md`, `CLAUDE.md`, `apps/pi-cli/README.md`, `packages/pi/README.md`, `domains/daemon/README.md`, `docs/architecture/{README,daemon-rpc,plugins,tui}.md`, `docs/rpc-conformance.md`, `crates/pi/README.md`, `crates/pi-session-core/src/lib.rs`, `crates/pi-plugin-manager/docs/native.md` — 2.0 documentation alignment (`F029`, `OQ2`).

---

### Task 1: Replace Unmaintained `fs2` Across All 10 Workspace Crates with Rust 1.101 `std::fs::File::lock` (`F027`)

**Files:**
- Create: `crates/pi-core/src/fs_lock.rs`
- Modify: `crates/pi-core/src/lib.rs`
- Modify: `Cargo.toml` & `Cargo.toml` + lock modules in `crates/pi-mcp`, `domains/daemon`, `domains/daemon/store`, `domains/daemon/plugins/features/pi-plugin-schedule`, `domains/coding`, `domains/coding/settings`, `domains/coding/workspace`, `plugins/providers/pi-wire-openai`, `plugins/features/pi-plugin-memory`, `plugins/features/pi-plugin-mcp`

**Interfaces:**
- Produces:
  - `pi_core::fs_lock` helpers wrapping `File::lock()`, `File::lock_shared()`, `File::try_lock() -> Result<bool, io::Error>` (`Ok(false)` on `TryLockError::WouldBlock`), and `File::unlock()`, with zero `fs2` entries remaining in `Cargo.lock`.

- [ ] **Step 1: Write failing cross-handle exclusive/shared lock contention unit tests in `crates/pi-core/src/fs_lock.rs`**

Open two independent `std::fs::File` descriptors to the same temp lockfile; assert handle A `try_lock_exclusive() == Ok(true)`, handle B `try_lock_exclusive() == Ok(false)`, and after `unlock(&a)` (or drop), handle B `try_lock_exclusive() == Ok(true)`.

- [ ] **Step 2: Run `pi-core` test to verify failure**

Run: `cargo test -p pi-core fs_lock`
Expected: FAIL (`fs_lock` module missing).

- [ ] **Step 3: Implement `pi_core::fs_lock` and replace every `fs2::FileExt` import and `fs2 = "0.4.3"` manifest dependency across all 10 crates**

Add `{ name = "fs2", reason = "Unmaintained; use std::fs::File::lock via pi_core::fs_lock" }` to `[bans].deny` in `deny.toml`.

- [ ] **Step 4: Run targeted tests, `cargo deny check bans`, and Clippy**

Run: `cargo deny check bans && cargo test -p pi-core -p pi-mcp -p pi-settings -p pi-workspace -p pi-wire-openai -p pi-plugin-memory -p pi-plugin-mcp -p pi-plugin-schedule -p pi-daemon-store -p pi-coding -p pi-daemon --lib && cargo clippy -p pi-core -p pi-mcp -p pi-settings -p pi-workspace -p pi-wire-openai -p pi-plugin-memory -p pi-plugin-mcp -p pi-plugin-schedule -p pi-daemon-store --all-targets -- -D warnings`
Expected: PASS (`! cargo tree | grep -w fs2`).

- [ ] **Step 5: Commit**

```bash
git add deny.toml Cargo.lock crates/pi-core crates/pi-mcp domains/coding domains/daemon plugins
git commit -m "refactor(deps): replace unmaintained fs2 with std::fs::File locks across all workspace crates"
```

---

### Task 2: Migrate Workspace `chrono`, `chrono-tz`, `croner` & `time` Usages to `jiff` 0.2 + 5-Field POSIX Cron (`F027`)

**Files:**
- Modify: `Cargo.toml` (add `jiff = { version = "0.2", features = ["serde"] }` to `[workspace.dependencies]`)
- Modify: `crates/pi-tui-runtime` (`Cargo.toml` + 6 source files replacing `chrono::Utc::now().timestamp_millis()` with `pi_core::time::unix_timestamp_ms()`)
- Modify: `domains/daemon/plugins/features/pi-plugin-schedule/{Cargo.toml,src/schedule.rs}` (replace `chrono`, `chrono-tz`, `croner` with `jiff` + owned 5-field POSIX cron parser/matcher)
- Modify: `plugins/features/pi-plugin-budget/{Cargo.toml,src/clock.rs,src/command.rs,src/window.rs,src/service.rs,src/plugin.rs}`
- Modify: `domains/daemon/store/{Cargo.toml,src/outbox/quiet_hours.rs,src/outbox/tests.rs,src/memory/reported.rs,src/signals/state.rs,src/signals/router.rs,src/signals/tests.rs,src/storage/log_writer.rs}`
- Modify: `domains/daemon/{Cargo.toml,src/cli_host/daemon.rs,src/cli_host/ops.rs}`
- Modify: `plugins/tui/pi-plugin-tidy/{Cargo.toml,src/colors.rs}`
- Modify: `plugins/features/pi-plugin-memory/{Cargo.toml,src/cursors.rs,src/command.rs,src/transcripts.rs,src/inbox_notes.rs,src/hermes/core_memory/entries.rs,src/hermes/core_memory/approval.rs,src/hermes/review/transport.rs}`
- Modify: `plugins/features/pi-plugin-session-search/{Cargo.toml,src/index.rs,src/tool.rs}`
- Modify: `crates/pi-mcp/Cargo.toml` & `plugins/features/pi-plugin-mcp/Cargo.toml` (+ date call sites migrated from `time` to `jiff`)

**Interfaces:**
- Produces:
  - Zero direct `chrono`, `chrono-tz`, `croner`, or `time` dependencies in any workspace `Cargo.toml`.
  - Owned 5-field POSIX cron evaluator in `domains/daemon/plugins/features/pi-plugin-schedule/src/schedule.rs` supporting `*`, `*/step`, `a-b`, `a-b/step`, comma lists, case-insensitive 3-letter month/weekday names (`JAN`–`DEC`, `SUN`–`SAT`), `7` as Sunday, POSIX `dom`/`dow` OR-vs-AND semantics, and DST-safe forward search up to 8 years in `jiff::tz::TimeZone`.

- [ ] **Step 1: Write comprehensive cron & timezone unit + `proptest` suites in `pi-plugin-schedule`, `pi-plugin-budget`, and `pi-daemon-store`**

Pin:
1. `0 9 * * *` in `Asia/Shanghai`, DST spring-forward `30 2 * * *` in `America/New_York` on `2026-03-08`, DST fall-back `30 1 * * *` on `2026-11-01`, leap-day `0 0 29 2 *`, and POSIX `0 0 13 * 5` (13th OR Friday).
2. Existing Shanghai / New York budget windows and daemon quiet-hours boundary tests rewritten against `jiff`.

- [ ] **Step 2: Run targeted schedule/budget/daemon-store tests to verify compile/test baseline during migration**

Run: `cargo test -p pi-plugin-schedule -p pi-plugin-budget -p pi-daemon-store`
Expected: FAIL until `jiff` and 5-field cron implementation are complete.

- [ ] **Step 3: Implement `jiff` migration across all 9 crates and remove `chrono`, `chrono-tz`, `croner`, and `time` from workspace manifests**

Ban `chrono-tz` and `croner` in `deny.toml` (`[bans].deny`) so they cannot re-enter the dependency graph.

- [ ] **Step 4: Run targeted tests across all migrated crates and verify `cargo tree` cleanliness**

Run: `cargo test -p pi-tui-runtime -p pi-plugin-schedule -p pi-plugin-budget -p pi-daemon-store -p pi-daemon -p pi-plugin-tidy -p pi-plugin-memory -p pi-plugin-session-search -p pi-mcp -p pi-plugin-mcp && (! cargo tree | grep -E "chrono-tz|croner") && cargo clippy -p pi-tui-runtime -p pi-plugin-schedule -p pi-plugin-budget -p pi-daemon-store -p pi-daemon -p pi-plugin-tidy -p pi-plugin-memory -p pi-plugin-session-search -p pi-mcp -p pi-plugin-mcp --all-targets -- -D warnings`
Expected: PASS (`chrono-tz` and `croner` completely absent from `Cargo.lock`; zero workspace crates directly depend on `chrono`).

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock deny.toml crates/pi-tui-runtime crates/pi-mcp domains/daemon plugins
git commit -m "refactor(time): migrate workspace off chrono, chrono-tz, croner, and time onto jiff and POSIX 5-field cron"
```

---

### Task 3: Normalize All Workspace `Cargo.toml` Manifests, Complete `deny.toml` Policy, Slim `packages/pi` Zod Checks & Clean Dead Artifacts (`F027`, `F030`, `OQ7`)

**Files:**
- Modify: `Cargo.toml`, `deny.toml`, `.github/workflows/ci.yml:97-99`
- Modify: All 23 member `Cargo.toml` files currently hardcoding `version = "0.1.0"` or inline duplicate semver strings (`tempfile`, `globset`, `sha2`, `regex`, `base64`, `unicode-width`, `axum`, `async-stream`, `rand`, `unicode-normalization`, `pulldown-cmark`, `ignore`)
- Modify: `domains/coding/settings/Cargo.toml` & `plugins/features/pi-plugin-skills/Cargo.toml` (remove `tempfile` from normal `[dependencies]` if unused in non-test code, or hoist `tempfile.workspace = true`)
- Modify: `packages/pi/{package.json,package-lock.json,src/protocol/presentation.ts,src/protocol/ui-frame.ts}` (`OQ7`)
- Delete: `crates/pi-provider/` (orphan empty directory)
- Modify: `crates/pi-macros/src/plugin_macros.rs:9,178`, `domains/daemon/src/runtime/mod.rs:319-331`, `crates/pi-tui-runtime/src/commands/registry.rs:106`, `crates/pi-agent/src/agent.rs:5,9`, `crates/pi-session/src/management/replacement.rs:120-121`

**Interfaces:**
- Produces:
  - `cargo deny --locked check advisories bans licenses sources` exiting `0` with zero warnings/errors.
  - Every workspace member `Cargo.toml` inheriting `version.workspace = true` and workspace-shared `[workspace.dependencies]`.
  - `packages/pi/src/protocol/{presentation,ui-frame}.ts` using lightweight structural guards + generated types instead of 450+ LOC of redundant Rust-frame Zod schemas (dropping `"zod"` from `packages/pi/package.json` if zero runtime callers remain).

- [ ] **Step 1: Run `cargo deny check advisories bans licenses sources` to capture remaining errors/warnings**

Run: `cargo deny check advisories bans licenses sources`
Expected: FAIL (`licenses` unconfigured, `djs` git source unallowed, `walkdir` unnecessary skip, transitive `oauth2` → `chrono` unmaintained advisory).

- [ ] **Step 2: Normalize manifests, configure full `deny.toml` + `ci.yml`, slim `packages/pi` Zod schemas, and remove dead 1.x artifacts**

1. Add `[advisories]` (ignoring `chrono` advisory strictly documented as transitive via `oauth2 v5.0` until upstream upgrade), `[licenses]` (explicit SPDX allowlist covering permissive workspace deps: `MIT`, `Apache-2.0`, `Apache-2.0 WITH LLVM-exception`, `BSD-2-Clause`, `BSD-3-Clause`, `ISC`, `Unicode-3.0`, `Unicode-DFS-2016`, `0BSD`, `Unlicense`, `Zlib`, `CC0-1.0`, `MPL-2.0`), and `[sources]` (`unknown-registry = "deny"`, `unknown-git = "deny"`, `allow-git = ["https://github.com/earendil-works/djs"]`) in `deny.toml`; remove stale `walkdir` skip; update `.github/workflows/ci.yml:98` to `cargo deny --locked check advisories bans licenses sources`.
2. Normalize all member `Cargo.toml` files to `version.workspace = true` and `.workspace = true` dependencies.
3. Replace redundant Rust-frame Zod re-validation in `packages/pi/src/protocol/{presentation,ui-frame}.ts` (`OQ7`), confirming `.npmrc` points to `https://registry.npmjs.org/` if `package-lock.json` changes.
4. Remove `crates/pi-provider/`, `ExportArgs::ratatui`, dead `DaemonRuntimeConfig` fields (`session_pool`, `js_host`, `mcp_oauth_host`), add `|max` to `/thinking` at `registry.rs:106`, and replace mixed `std::sync::Mutex` with `parking_lot::Mutex` in `pi-agent/src/agent.rs` and `pi-session/src/management/replacement.rs`.

- [ ] **Step 3: Verify `cargo deny`, Node host checks, and targeted crate checks**

Run: `cargo deny --locked check advisories bans licenses sources && npm --prefix packages/pi run check && npm --prefix packages/pi test && (! grep -rn 'registry.npmjs.org' .npmrc >/dev/null || true) && cargo test -p pi-macros -p pi-agent -p pi-session -p pi-tui-runtime -p pi-daemon --lib && cargo clippy -p pi-macros -p pi-agent -p pi-session -p pi-tui-runtime -p pi-daemon --all-targets -- -D warnings`
Expected: PASS (`0` errors, `0` warnings from `cargo deny`).

- [ ] **Step 4: Commit**

```bash
git add Cargo.toml Cargo.lock deny.toml .github/workflows/ci.yml apps crates domains plugins bindings tests packages/pi
git commit -m "chore(workspace): complete cargo-deny policy, normalize Cargo manifests, slim TS frame validation, and remove 1.x detritus"
```

---

### Task 4: Relocate `cli_unit` & `tui` Unit Suites to Owning Crates, Feature-Gate `test_support` & Replace 2ms SQLite Timing Flake (`F028`)

**Files:**
- Move: `tests/cli-integration/tests/cli_unit/**` → `apps/pi-cli/tests/cli_unit/**`
- Move: `tests/cli-integration/tests/tui/{main,background_shells,command_completions,commands_and_pickers,presenters,subagents,transcript_and_layout}.rs` → `apps/pi-cli/tests/tui/**`
- Move/Create: `crates/pi-tui-runtime/tests/composer_and_selection.rs` (migrated from `tests/cli-integration/tests/tui/composer_and_selection.rs` with zero `pi_coding` imports) + `crates/pi-tui-runtime/tests/model_state.rs` (focused pure unit tests for `InputHistory`, `ModalStack`, `TranscriptScroll`, and `App` event reducer)
- Modify: `apps/pi-cli/{Cargo.toml,src/lib.rs}`
- Modify: `crates/pi-tui-runtime/Cargo.toml`
- Modify: `tests/cli-integration/Cargo.toml` (retain only deps needed by `binary_split.rs`, `daemon_acp_js_host.rs`, `daemon_attach_rpc_v2.rs`, `jsonrpc_mux.rs`)
- Modify: `crates/pi-session-store/tests/sqlite_repo.rs:145-160`
- Modify: `crates/pi-session-core/src/lib.rs:7` (update stale `pi-session-jsonl` doc comment to `pi-session-store`)
- Modify: `bindings/pi-napi/src/lib.rs`

**Interfaces:**
- Produces:
  - `apps/pi-cli/Cargo.toml` feature `test-support = []`; `pub mod test_support` and `pub mod bench_support` in `apps/pi-cli/src/lib.rs:544-560` gated behind `#[cfg(any(test, feature = "test-support"))]`.
  - `cargo test -p pi-tui-runtime` executing real unit suites (`composer_and_selection`, `model_state`) with zero `domains/*` or `plugins/*` dev-dependencies.
  - `cargo test -p pi-cli` executing `cli_unit` and `tui` suites directly.
  - `sqlite_repo.rs:154` asserting `EXPLAIN QUERY PLAN` contains `USING COVERING INDEX idx_sessions_top_updated` instead of `elapsed < Duration::from_millis(2)`.

- [ ] **Step 1: Write new deterministic `EXPLAIN QUERY PLAN` test in `sqlite_repo.rs`, `bindings/pi-napi` hook-mask/retirement unit tests, and `crates/pi-tui-runtime/tests/model_state.rs`**

Pin `NaN` / negative / `> 2^53` hook-mask edge handling and `retire_generation` bookkeeping in `bindings/pi-napi/src/lib.rs`, plus `EXPLAIN QUERY PLAN` covering-index check in `sqlite_repo.rs`.

- [ ] **Step 2: Relocate `composer_and_selection` to `crates/pi-tui-runtime/tests/` and `cli_unit` + product `tui` suites to `apps/pi-cli/tests/`, gating `pi_cli::test_support` behind `test-support` feature**

Enable `pi-cli = { path = "../../apps/pi-cli", features = ["test-support"] }` only where `tests/cli-integration` requires it, and prune unused `[dev-dependencies]` from both `apps/pi-cli/Cargo.toml` and `tests/cli-integration/Cargo.toml`.

- [ ] **Step 3: Run owning-crate test suites, `dependency_graph`, and Clippy**

Run: `cargo test -p pi --test integration dependency_graph && cargo test -p pi-tui-runtime && cargo test -p pi-cli && cargo test -p pi-cli-integration-tests && cargo test -p pi-session-store --features sqlite && cargo test -p pi-napi && cargo clippy -p pi-tui-runtime -p pi-cli -p pi-cli-integration-tests -p pi-session-store -p pi-napi --all-targets -- -D warnings`
Expected: PASS (`dependency_graph` green; `pi-tui-runtime`, `pi-cli`, and `pi-cli-integration-tests` all run their owned suites cleanly).

- [ ] **Step 4: Commit**

```bash
git add crates/pi-tui-runtime apps/pi-cli tests/cli-integration crates/pi-session-store bindings/pi-napi Cargo.lock
git commit -m "test(cli,tui,session-store,napi): relocate unit tests to owning crates, feature-gate test_support, and replace 2ms timing flake"
```

---

### Task 5: Reconcile All Product, Architecture & Conformance Documentation with `pi-rs 2.0` (`F029`, `OQ2`)

**Files:**
- Modify: `README.md`, `README.zh-CN.md`
- Modify: `AGENTS.md`, `CLAUDE.md`
- Modify: `apps/pi-cli/README.md`, `packages/pi/README.md`, `domains/daemon/README.md`, `crates/pi/README.md`
- Modify: `crates/pi-plugin-manager/docs/native.md`
- Modify: `docs/architecture/{README.md,daemon-rpc.md,plugins.md,tui.md}`
- Modify: `docs/rpc-conformance.md`

**Interfaces:**
- Produces:
  - Accurate 2.0 crate layout tables in `README.md` and `README.zh-CN.md` (replacing `crates/pi-runtime`, `pi-plugin-tool-images`, `pi-plugin-macros`, duplicate `pi-provider`/`pi-plugin-mcp`, `apps/pi-cli/src/markdown`, `e2e`, and `./scripts/install-package.sh` with actual 2.0 paths and `./scripts/install-local-pi.sh`).
  - `AGENTS.md` aligned with SQLite-first session persistence + relocated test commands, and `CLAUDE.md` pointing explicitly to `AGENTS.md` above its GitNexus block.
  - `apps/pi-cli/README.md` documenting opt-in `@pi-rs/daemon` / `--with-daemon`, `/pause` and `/continue`, and operational `PI_*` environment variables; `packages/pi/README.md` documenting the native→Node `exec` handoff and `crates/pi-plugin-manager/docs/native.md`.
  - `docs/architecture/{README,daemon-rpc,plugins}.md`, `domains/daemon/README.md`, `crates/pi-plugin-manager/docs/native.md`, and `docs/rpc-conformance.md` updated for `crates/pi-eval` + `apps/pi-eval` (no `domains/eval`), `<agent_dir>/daemon/state.db`, actual `pi daemon` subcommands (`service restart`, `doctor`, `signals`, `--allow-admin-pair`), `<sha256>/<file_name>` staging, `isolated_parent_key IS NULL` FTS indexing, C-ABI v1 `UiContextAccess`-only guest context scope (`OQ2`), and `conformance/legacy-pi-core/test/C09-rpc.test.mjs`.

- [ ] **Step 1: Verify stale doc patterns exist before editing**

Run: `grep -rnE "crates/pi-runtime|pi-plugin-tool-images|pi-plugin-macros|install-package\.sh|pi-daemon-kernel|domains/eval|crates/pi-plugin/docs/native\.md|pi-plugin-memory-hermes" README.md README.zh-CN.md apps/pi-cli/README.md packages/pi/README.md domains/daemon/README.md docs/architecture/*.md`
Expected: Matches all stale 1.x references.

- [ ] **Step 2: Update all listed Markdown documentation files accurately (keeping desensitization rules intact)**

Ensure every command, directory path, and crate name in the updated `.md` files matches current workspace members and `scripts/` filenames.

- [ ] **Step 3: Run documentation link checker, stale-reference sweep, desensitization check, and `git diff --check` (zero Rust builds per `RULE[user_global]`)**

Run: `python3 scripts/check-doc-links.py && (! grep -rnE "crates/pi-runtime|pi-plugin-tool-images|pi-plugin-macros|install-package\.sh|pi-daemon-kernel|domains/eval|crates/pi-plugin/docs/native\.md|pi-plugin-memory-hermes" README.md README.zh-CN.md apps/pi-cli/README.md packages/pi/README.md domains/daemon/README.md docs/architecture/*.md crates/pi/README.md) && git diff --check`
Expected: PASS (`0` broken links, `0` stale 1.x references, `0` desensitization hits).

- [ ] **Step 4: Commit**

```bash
git add README.md README.zh-CN.md AGENTS.md CLAUDE.md apps/pi-cli/README.md packages/pi/README.md domains/daemon/README.md crates/pi/README.md crates/pi-plugin-manager/docs/native.md docs/architecture docs/rpc-conformance.md
git commit -m "docs: reconcile READMEs, architecture guides, and C-ABI docs with pi-rs 2.0 layout and contracts"
```
