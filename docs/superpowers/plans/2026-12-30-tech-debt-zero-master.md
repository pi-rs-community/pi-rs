# `pi-rs` Tech-Debt Zero Overhaul (Option B) Master Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Resolve all 30 technical-debt findings (`F001`–`F030`) and 7 open questions (`OQ1`–`OQ7`) from `TECH_DEBT_AUDIT.md` under Option B (full `chrono`/`chrono-tz`/`croner` → `jiff` + 5-field cron migration, `fs2` → std `File::lock`, and owning-crate unit-test relocation), leaving zero compatibility shims and every audit item verified `[RESOLVED]`.

**Architecture:** Work is partitioned into four sequentially gated, independently shippable tranche plans executed in isolated git worktrees: (1) security, data-integrity, and CI/CLI correctness fixes on current file locations; (2) async I/O offloading, bounded memory/temp-file retention, and core spine decoupling; (3) Option B dependency/time/lock migration, unit-test relocation respecting inward crate boundaries, `cargo-deny` completion, and 2.0 documentation cleanup; and (4) behavior-preserving decomposition of six >3k-LOC god-files, shared `DaemonJsonRpcMux` + `pi-rpc` command deduplication, and final `TECH_DEBT_AUDIT.md` closure.

**Tech Stack:** Rust 2024 (`1.101`, native `std::fs::File::lock`), Tokio, `serde_stacker`, `rusqlite` (WAL + leases), `jiff` 0.2 (IANA TZ + calendar arithmetic), `ring` (TLS + Ed25519), `ratatui` (crossterm-only), Node.js 22 + `napi-rs` (`bindings/pi-napi`, `packages/pi`), `cargo-deny`, `proptest`.

**Spec:** `docs/superpowers/specs/2026-12-30-tech-debt-zero-overhaul-design.md`

## Global Constraints

- **Isolated worktree required:** Never implement directly on `main`. Use `superpowers:using-git-worktrees` (`../pi-rs.worktrees/tech-debt-tranche-<N>` or `.worktrees/tech-debt-tranche-<N>`) branched from the agreed baseline.
- **Zero compatibility shims:** Update all workspace callers, tests, and docs in place; never leave deprecation aliases, re-exports, or dual code paths (`AGENTS.md`).
- **Strict verification scoping (`RULE[user_global]`):**
  - Routine task steps and feature-branch commits MUST run **only** affected-crate targeted checks (`cargo test -p <crate> ...`, `cargo clippy -p <crate> --all-targets -- -D warnings`, `cargo fmt --all -- --check`, `git diff --check`).
  - Doc, CI workflow, config, or TypeScript-only tasks MUST NOT run Rust compile/test commands (`python3 scripts/check-doc-links.py`, `npm --prefix packages/pi run check`, `npm --prefix packages/pi test`, `git diff --check` only). Never run `vue-tsc`.
  - Full `cargo test --workspace --no-fail-fast` runs **only** at the merge-to-`main` exit gate. Do not run full `cargo clippy --workspace` unless explicitly requested for release.
- **Inward dependency graph invariant:** `cargo test -p pi --test integration dependency_graph` must stay green; `crates/*` packages (including `[dev-dependencies]` of `crates/pi-tui-runtime`) must never depend on `domains/*`, `apps/*`, `plugins/*`, or `bindings/*`.
- **GitNexus code-graph checks:** Run `node .gitnexus/run.cjs impact "<symbol>" --direction upstream --repo .` before modifying cross-module symbols (confirming `UNKNOWN` results via `rg`) and `node .gitnexus/run.cjs detect-changes --scope all --repo .` before every commit.
- **Open-source desensitization (`RULE[user_global]`):** Never write local machine absolute paths, usernames, or internal URLs into code, fixtures, docs, plans, or commit messages; `.npmrc` must point exclusively to `https://registry.npmjs.org/`.

## Review Focus

- **Downstream `serde_json::from_str` re-parsing a validated `RawValue` on a 2 MiB worker thread:** Even if `parse_raw_value` uses `serde_stacker`, downstream `Value` parsing can still overflow small thread stacks unless `parse_raw_value` enforces a hard nesting ceiling (`MAX_JSON_DEPTH = 2048`). Pinned in Tranche 1 Task 1.
- **Lease-stolen process attempting `append` after >60s idle while new holder is mid-turn:** `WriteCommand::AppendMutations` must reject writes atomically inside the SQLite writer transaction before inserting any `session_entries` row. Pinned in Tranche 1 Task 2.
- **Remote `/v1/ws` client repeating the same small or large `blobId` dozens of times or probing off-root sessions via `truncated: true`:** Total expanded bytes and count must be enforced before base64 allocation, and `allowed_roots` must filter candidates before `limit`/`GLOBAL_MAX_MATCHES`. Pinned in Tranche 1 Task 3.
- **DST spring-forward / fall-back transitions and POSIX `dom` + `dow` OR-semantics in the custom 5-field cron evaluator:** Non-existent spring-forward minutes (e.g. `02:30` in `America/New_York`) must advance cleanly without panicking or skipping days, and specifying both day-of-month and day-of-week must follow POSIX OR semantics. Pinned in Tranche 3 Task 2.
- **External `Pie` and `pi-code` clients consuming `session/list` and `session/subscribe` across `daemon.sock` and `/v1/ws` after `DaemonJsonRpcMux` extraction:** Unified `session/list` items must preserve all 6 legacy `RpcSessionDescriptor` keys alongside the full 12-field `MuxSessionSummary` superset, while raw `DaemonSessionSummary` IM `ThreadKey`s never leak over `/v1/ws`. Pinned in Tranche 4 Task 5.

---

## Tranche Suite & Coverage Matrix

| Tranche | Plan File | Audit Findings Covered | Exit Verification Target |
| :--- | :--- | :--- | :--- |
| **1** | [2026-12-30-tech-debt-tranche-1-security-integrity-and-ci.md](2026-12-30-tech-debt-tranche-1-security-integrity-and-ci.md) | `F001`–`F015`, `F019`, `F020`, `F023`, `F026` + `OQ1`, `OQ3`, `OQ4`, `OQ5`, `OQ6` | 0 Critical/High security or data-corruption bugs; CI workflows & `scripts/test-core.sh` target valid 2.0 crates |
| **2** | [2026-12-30-tech-debt-tranche-2-async-io-bounds-and-decoupling.md](2026-12-30-tech-debt-tranche-2-async-io-bounds-and-decoupling.md) | `F016`, `F017`, `F022`, `F024`, `F025` | 0 Tokio-worker blocking SQLite/FS waits; O(1) SQLite `session/list` without `read_document`; bounded caches/temp files; spine crates free of hardcoded product tool lists |
| **3** | [2026-12-30-tech-debt-tranche-3-option-b-deps-tests-and-docs.md](2026-12-30-tech-debt-tranche-3-option-b-deps-tests-and-docs.md) | `F027`, `F028`, `F029`, `F030` + `OQ2`, `OQ7` | 0 direct `chrono`/`chrono-tz`/`croner`/`fs2` workspace deps; `cargo deny check advisories bans licenses sources` passes; `cargo test -p pi-cli` & `-p pi-tui-runtime` run owning unit suites; 0 stale 1.x doc claims |
| **4** | [2026-12-30-tech-debt-tranche-4-godfile-splits-and-rpc-mux.md](2026-12-30-tech-debt-tranche-4-godfile-splits-and-rpc-mux.md) | `F018`, `F021` + final `TECH_DEBT_AUDIT.md` `[RESOLVED]` closure | All 6 >3k-LOC god-files decomposed into focused `< 1.2k` LOC submodules; shared `DaemonJsonRpcMux` + single `pi-rpc` `RpcCommand`; 30/30 findings marked `RESOLVED` |

---

## Frozen Cross-Tranche Interfaces

- **Frozen by Tranche 1 → Consumed by Tranches 2–4:**
  - `pi_core::json::{MAX_JSON_DEPTH, parse_raw_value, deserialize_unbounded_slice, deserialize_unbounded_str}`
  - `pi_core::path::{user_home_dir, expand_tilde}` and shared HTTP(S)-only `open_external_http_url(&str) -> Result<(), String>`
  - `SqliteSessionRepo` fenced `WriteCommand::AppendMutations { storage_key, expected_lease, mutations, updated_at_ms, durable }`
  - `CodingSessionPool::{list_unified_sessions_filtered, search_sessions}` accepting `SessionQueryConfinement` (`allowed_roots`, `profile`) prior to disk reads and `limit`
- **Frozen by Tranche 2 → Consumed by Tranches 3–4:**
  - SQLite `sessions` summary columns (`title`, `first_user_message`, `message_count`, `size_bytes`) + `PRAGMA user_version` schema migrations
  - `pi_plugin::Tool` declarative permission/risk metadata (`ToolPermissionProfile`) consumed by `pi-agent::permissions`
  - Session-scoped `TempArtifactScope` shared by `pi-shell` and `pi-plugin-codemode`
- **Frozen by Tranche 3 → Consumed by Tranche 4:**
  - `jiff`-backed calendar/timezone APIs and `pi-plugin-schedule::Schedule` 5-field POSIX cron evaluator
  - Relocated unit test targets in `apps/pi-cli/tests/{cli_unit,tui}` and `crates/pi-tui-runtime/tests/` guarding Tranche 4 god-file splits
