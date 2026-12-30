# `pi-rs` Tech-Debt Zero Overhaul Design (Option B)

- **Date:** `2026-12-30`
- **Baseline Commit:** `88ac5267` (`main`)
- **Source Audit:** `TECH_DEBT_AUDIT.md` (`F001`–`F030`, Open Questions `OQ1`–`OQ7`)

---

## 1. Intent and Why

`TECH_DEBT_AUDIT.md` cataloged 30 verified findings (`F001`–`F030`: 4 Critical, 14 High, 11 Medium, 1 Low) left behind by rapid `pi-rs 2.0` consolidation. They span crash/security vectors (unbounded JSON stack recursion, SQLite lease split-brain, Remote Gateway memory amplification and WebSocket scope bypasses, Windows `cmd.exe` browser shell injection, scanner/redirect/FFI gaps), async runtime stalls and unbounded long-session memory/temp-file leaks, drifted Cargo/time/lock dependencies and broken CI targets, and six 3,000–6,300 LOC god-files with duplicated JSON-RPC muxing.

The goal is a complete, zero-shim remediation of all 30 findings—adopting **Option B** (full migration off direct workspace `chrono`/`chrono-tz`/`croner` and `fs2`, plus returning pure CLI and TUI unit suites to their owning crates)—executed in four sequentially gated, independently verifiable tranches in isolated git worktrees, concluding with `TECH_DEBT_AUDIT.md` updated so every finding `F001`–`F030` is verified `[RESOLVED]`.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. Eliminate all 4 Critical and 14 High security, data-integrity, crash, CI, async-blocking, and unbounded-retention defects (`F001`–`F018`) with deterministic regression tests.
2. Resolve all 11 Medium and 1 Low consistency, contract, dependency, test-placement, documentation, and dead-artifact findings (`F019`–`F030`).
3. **Option B Dependency Migration (`F027`):**
   - Remove `fs2` across all 10 workspace crates in favor of Rust 1.101 standard-library `std::fs::File::{lock, lock_shared, try_lock, unlock}` (wrapped in a small workspace helper where needed).
   - Remove all direct workspace dependencies on `chrono`, `chrono-tz`, and `croner`: replace `chrono::Utc::now().timestamp_millis()` in `pi-tui-runtime` with `pi_core::time::unix_timestamp_ms()`, migrate the remaining 7 date/timezone crates (`pi-daemon`, `pi-daemon-store`, `pi-plugin-schedule`, `pi-plugin-tidy`, `pi-plugin-memory`, `pi-plugin-session-search`, `pi-plugin-budget`) to `jiff` (`0.2`, IANA timezone database + RFC3339/date arithmetic), and replace `croner` in `pi-plugin-schedule` with an owned, property-tested 5-field POSIX cron evaluator over `jiff::Zoned`.
   - Complete `deny.toml` (`[advisories]`, `[licenses]`, `[sources]`) and enforce `cargo deny --locked check advisories bans licenses sources` in CI (scoping any remaining transitive `chrono` advisory exception strictly to upstream `oauth2` until `oauth2` drops `chrono`).
4. **Option B Test Suite Ownership (`F028`):**
   - Move `tests/cli-integration/tests/cli_unit/*` and product-coupled TUI tests (`tests/cli-integration/tests/tui/{background_shells,command_completions,commands_and_pickers,presenters,subagents,transcript_and_layout}.rs`) into `apps/pi-cli/tests/`, and move domain-free TUI runtime unit tests (`composer_and_selection.rs` plus extracted `model/*` unit tests) into `crates/pi-tui-runtime/tests/`—respecting `crates/pi/tests/integration/dependency_graph.rs` (which forbids `crates/*` dev-dependencies on `domains/*` or `plugins/*`).
   - Gate `pi_cli::test_support` and `pi_cli::bench_support` behind explicit Cargo features (`test-support`) / test targets instead of compiling them unconditionally into production binaries, and prune dead `dev-dependencies`.
5. **Preserve Load-Bearing Patterns & External Wire Compatibility:**
   - Keep all 7 `"Looks Bad But Is Actually Fine"` mechanisms documented in `TECH_DEBT_AUDIT.md` intact (`ManuallyDrop<Library>`, `GuestFfiTask` slot clearing, macOS `SIGSTOP`→`SIGTERM`→`SIGCONT` process-group dance, Windows reopened `.write(true)` JSONL truncation handle, `pi-launcher` shared `dlopen` + 8 MiB coordinator thread, pre-Clap Pi flag normalization, and `collect_safe_service_env`).
   - Preserve external JSON-RPC v2 wire compatibility on `daemon.sock`, `/v1/ws`, and `--mode jsonrpc-mux` consumed by sibling clients (`Pie`, `pi-code`).

### Non-Goals
- Designing a remote native-plugin registry or PKI infrastructure beyond local/manifest Ed25519/pinned-SHA256 verification and redirect hardening (`F008`).
- Rewriting `legacy/pi` TypeScript reference code or historical files under `docs/archive/`.

### Anti-Goals (Failure Conditions Even If Tests Pass)
- Introducing deprecation aliases, compatibility re-exports, or dual code paths (`AGENTS.md` Breaking changes rule).
- Breaking `crates/pi/tests/integration/dependency_graph.rs` inward-layering checks (for example by adding `pi-coding` to `crates/pi-tui-runtime` `[dev-dependencies]`).
- Breaking `Pie` or `pi-code` JSON-RPC wire payloads while deduplicating `DaemonJsonRpcMux` or `pi-rpc` command enums (`F021`).
- Writing local machine absolute paths, usernames, or internal URLs into code, fixtures, docs, plans, or commit messages (`RULE[user_global]` desensitization rule).

---

## 3. Constraints & Validation Rules

1. **Workspace & Branch Isolation:** Never implement directly on `main`. Execute inside an isolated git worktree (`superpowers:using-git-worktrees`).
2. **Validation Tier Scoping (`RULE[user_global]` & `AGENTS.md`):**
   - Routine task iterations and feature-branch commits run **only** affected-crate targeted checks (`cargo test -p <crate> ...`, `cargo clippy -p <crate> --all-targets -- -D warnings`, `cargo fmt --all -- --check`, `git diff --check`).
   - Doc/config/workflow/TS-only tasks do **not** run Rust compile/test commands (use `python3 scripts/check-doc-links.py`, `npm --prefix packages/pi run check`, `npm --prefix packages/pi test`, `git diff --check` as applicable).
   - Never run `vue-tsc`.
   - Full `cargo test --workspace --no-fail-fast` runs **only** at the final merge-to-`main` readiness gate (or per-tranche `main` landing if requested). Do not run full `cargo clippy --workspace` unless explicitly requested for release.
3. **GitNexus Code-Graph Hygiene (`AGENTS.md`):** Run `node .gitnexus/run.cjs impact "<symbol>" --direction upstream --repo .` before editing cross-module symbols (confirming `UNKNOWN` results via text search) and `node .gitnexus/run.cjs detect-changes --scope all --repo .` before commits.
4. **Open-Source Desensitization:** `.npmrc` must remain pointed at `https://registry.npmjs.org/`, and all paths in docs/tests/commits must be repo-relative or neutral placeholders (`/path/to/workspace`).

---

## 4. Approaches Considered & Selected

### Approach 1: Single Monolithic Branch Fixing All 30 Items Together (Rejected)
- *Trade-off:* Mixing 22,000+ LOC of god-file splits (`F018`, `F021`) and an 8-crate `chrono`→`jiff` migration (`F027`) in the same task sequence as subtle SQLite savepoint/lease fixes (`F002`, `F010`) creates massive merge blast radius and ambiguous regression bisection.

### Approach 2: Four Sequential Tranches with Pragmatic `chrono` / `tests/cli-integration` Retention ("Option A", Rejected by Partner)
- *Trade-off:* Faster on `F027`/`F028`, but leaves unmaintained `chrono` directly imported across 8 workspace crates, keeps `croner` + `chrono-tz` workarounds, and leaves `cargo test -p pi-cli` / `-p pi-tui-runtime` without local unit tests.

### Approach 3: Four Sequential Tranches with Full Option B Migration (Selected)
- *Structure:* Group all 30 findings into four dependency-ordered tranches where security/data-loss/CI bugs land first on stable file locations, async/resource bounds land second, full dependency/time/lock/test-ownership/doc cleanup lands third, and behavior-preserving god-file & protocol decompositions land fourth once tests live in their owning crates and CI gates are green:
  - **Tranche 1 — Security, Data Integrity & CI/CLI Correctness** (`F001`–`F015`, `F019`, `F020`, `F023`, `F026`)
  - **Tranche 2 — Async I/O Offloading, Resource Bounds & Spine Decoupling** (`F016`, `F017`, `F022`, `F024`, `F025`)
  - **Tranche 3 — Option B Dependency/Time/Lock Migration, Test Relocation & Doc Hygiene** (`F027`, `F028`, `F029`, `F030`)
  - **Tranche 4 — God-File Decomposition & Protocol Mux Deduplication** (`F018`, `F021`) plus final `TECH_DEBT_AUDIT.md` `[RESOLVED]` sweep.

---

## 5. Detailed Design by Tranche & Decisions

### 5.1 Partner Decisions (Option B)
- **Time, Timezone & Cron Stack (`F027`):** Remove direct `chrono`, `chrono-tz`, and `croner` dependencies across the workspace. Add `jiff = { version = "0.2", features = ["serde"] }` to `[workspace.dependencies]`. Use `pi_core::time::unix_timestamp_ms()` for pure epoch-ms callers (`pi-tui-runtime`), `jiff::{Timestamp, Zoned, civil::Date, tz::TimeZone}` across the 7 calendar/timezone crates, and a 5-field POSIX cron parser/stepper over `jiff::Zoned` in `domains/daemon/plugins/features/pi-plugin-schedule/src/schedule.rs` (preserving existing `Schedule` JSON schema, error semantics, and timezone/DST behavior). Also unify `time = "0.3"` usages in `pi-mcp` / `pi-plugin-mcp` onto `jiff` (or `std::time` where only epoch/HTTP dates are formatted) where practical so the workspace converges on one date/time library.
- **File Locking (`F027`):** Replace `fs2` in all 10 crates with Rust 1.101 `std::fs::File::{lock, lock_shared, try_lock, unlock}` (mapping `TryLockError::WouldBlock` cleanly to each crate's existing lock contention error).
- **Test Ownership (`F028`):**
  - Move `tests/cli-integration/tests/cli_unit/*` → `apps/pi-cli/tests/cli_unit/*` and `tests/cli-integration/tests/tui/{main,background_shells,command_completions,commands_and_pickers,presenters,subagents,transcript_and_layout}.rs` → `apps/pi-cli/tests/tui/*`.
  - Move domain-free `composer_and_selection.rs` (decoupled from any `pi_coding` helper) plus unit tests for `InputHistory`, `ModalStack`, `TranscriptScroll`, and `App` state reducer into `crates/pi-tui-runtime/tests/`.
  - Keep cross-binary end-to-end suites (`binary_split.rs`, `daemon_acp_js_host.rs`, `daemon_attach_rpc_v2.rs`, `jsonrpc_mux.rs`) in `tests/cli-integration`, trimming its `[dev-dependencies]` accordingly.
  - Gate `apps/pi-cli/src/lib.rs` `test_support` and `bench_support` behind `#[cfg(feature = "test-support")]` (enabled only in dev/integration/bench builds) and remove unused `[dev-dependencies]` from `apps/pi-cli/Cargo.toml`.

### 5.2 Proposed Calls on Audit Open Questions (`OQ1`–`OQ7`) *(Author Calls — Reviewable)*
To ensure zero ambiguity during planning, this design resolves `OQ1`–`OQ7` from `TECH_DEBT_AUDIT.md` as follows:
1. **`OQ1` (`models.json` `!command` execution, `resolver.rs:44-84`) — Author Call:** Add `allow_command_values: bool` to `ConfigValueResolver` (defaulting to `false` in constructors; explicitly set `true` only when loading user-owned `<agent_dir>/models.json`), preventing accidental RCE if project-scoped model configs are ever loaded. (Folded into Tranche 1 security hardening.)
2. **`OQ2` (C-ABI v1 `SessionContextAccess` / `ModelsContextAccess`, `cabi_guest.rs:219-224`) — Author Call:** Keep C-ABI v1 ABI-frozen at `PI_C_ABI_VERSION_V1 = 1` (UI/tool/command/hook callbacks) without expanding `HostVTableV1` in this overhaul, and explicitly document the `UiContextAccess`-only guest capability boundary in `crates/pi-plugin-manager/docs/native.md` and `docs/architecture/plugins.md`. (Folded into Tranche 3 `F029`.)
3. **`OQ3` (Daemon schedule crash-recovery semantics, `F013`) — Author Call:** Enforce `pi-plugin-schedule`'s documented **at-most-once** contract consistently across CLI and Daemon: if a `TimerWake` inbox item's backing schedule run lease was already settled or marked `Status::Unknown` (`"not replayed"`), `DaemonRuntime` marks the inbox claim settled/skipped on recovery rather than re-running the prompt unlocked. (Folded into Tranche 1 `F013`.)
4. **`OQ4` (`RemoteScope::AdminPair`, `remote_auth.rs:106-119`) — Author Call:** Keep pairing issuance local-CLI-only (`Owner::default_scopes()` continues to omit `AdminPair` by default for principle of least privilege), add an opt-in `--allow-admin-pair` flag to `pi daemon pair` for explicit remote device administration, and document it in `docs/architecture/daemon-rpc.md`. (Folded into Tranche 1 `F006` / Tranche 3 `F029`.)
5. **`OQ5` (Workspace-switch persistence target, `generation/mod.rs:365-409`) — Author Call:** When the active session uses `SqliteSessionRepo` (`sessions.db`) and no explicit `--session` / `--session-dir` JSONL override was configured, workspace-switched new sessions also persist into `SqliteSessionRepo`; explicit `--session` / `--session-dir` sessions continue allocating `.jsonl` journals. (Folded into Tranche 1 `F002`/`F023`.)
6. **`OQ6` (`CommitDurability::Durable` on SQLite WAL, `sqlite/repo.rs:756`) — Author Call:** Honor `CommitDurability::Durable` in the SQLite writer thread by executing a targeted WAL sync (`PRAGMA synchronous = FULL` around durable batches or `sqlite3_wal_checkpoint`/file sync barrier) when `batch` requires `CommitDurability::Durable` (pre-tool-execution crash safety), while keeping `NORMAL` for routine streaming deltas. (Folded into Tranche 1 `F002`.)
7. **`OQ7` (`zod` in `packages/pi`, `F012`/`F027`) — Author Call:** Replace internal Rust→Node frame re-validation in `packages/pi/src/protocol/{presentation,ui-frame}.ts` with lightweight structural guards + generated TypeScript types from `generated.ts`, retaining `zod` only if public Pi JS-extension tool-parameter APIs require it (removing `"zod"` from `packages/pi/package.json` if zero extension-facing imports remain). (Folded into Tranche 3 `F027`/`F029`.)

### 5.3 Tranche Breakdown & Exact Scope

#### Tranche 1: Security, Data Integrity & CI/CLI Correctness
Covers: `F001`, `F002`, `F003`, `F004`, `F005`, `F006`, `F007`, `F008`, `F009`, `F010`, `F011`, `F012`, `F013`, `F014`, `F015`, `F019`, `F020`, `F023`, `F026` (+ `OQ1`, `OQ3`, `OQ4`, `OQ5`, `OQ6`).
- **`F001` JSON stack safety:** Add `pi_core::json::{deserialize_unbounded_slice, deserialize_unbounded_str}` wrapping `serde_stacker::Deserializer` + hard nesting cap `MAX_JSON_DEPTH = 2048` in `parse_raw_value`; replace all 15 raw `disable_recursion_limit()` sites across `pi-core`, `pi-plugin`, and `pi-session-core`.
- **`F002` + `F010` + `OQ6` SQLite lease fencing & savepoint rollback:** Pass expected `(holder_id, lease_ttl_ms)` with `WriteCommand::AppendMutations` so the writer transaction atomically rejects appends if a different active holder owns `session_leases` and refreshes `expires_at_ms` in-transaction (removing blocking `let _ = lease.renew(...)`); roll back the entire group-commit transaction if `RELEASE SAVEPOINT` or `ROLLBACK TO SAVEPOINT` fails; sync WAL on `CommitDurability::Durable`.
- **`F003` + `F006` + `F009` + `OQ4` Remote Gateway & Mux confinement:** Cap `blobIds` (`<= 16` items, `<= 32 MiB` total expanded bytes) inside `spawn_blocking`, bound `/v1/ws` frame size (`4 MiB`) and pre-auth connection concurrency (`64`), remove `?ticket=` query-string auth, cap `ws_tickets` (`1,024`) and `remote-blobs/` total disk quota (`512 MiB`) + run `prune_expired_blobs` at startup; enforce `RemoteScope::PermissionMode` for all non-`Default` modes in `ws_create_session`; fail closed in `redeem_pairing_code`; push `allowed_roots` + `profile` + bounded `RegexBuilder` (`10 MiB`) into `CodingSessionPool::{search_sessions, list_unified_sessions_filtered}` *before* reading documents or truncating at `limit`.
- **`F004` + `F026` Cross-platform browser opener, Windows home resolution & Tidy clipping:** Centralize `open_external_http_url` (`http://`/`https://` only, no control chars, `rundll32 url.dll,FileProtocolHandler` on Windows) and `pi_core::path::{user_home_dir, expand_tilde}` (`HOME` → `USERPROFILE` → `HOMEDRIVE`+`HOMEPATH`); switch TUI Markdown link clicks (`mouse.rs:811`) to HTTP(S)-only; fix `original_len` pre-trim capture in `TidyToolWidgetRenderer::render_tool`.
- **`F007` + `F019` + `OQ1` Memory/Skill security & fail-closed defaults:** Chunk-scan full documents up to `2 MiB` in `MemorySecurityScanner` (no 65,536-char truncation), block `U+E0000..=U+E007F` + variation selectors, normalize `\\\r?\n` before regex matching, enforce `SkillContentValidator` inside `SkillLibrary::{save,create,import}`, flip `SkillLoaderOptions` and `PromptTemplateLoaderOptions` defaults to `project_trusted: false`, gate `ConfigValueResolver` `!command` on `allow_command_values`, and implement redacted `fmt::Debug` on `StoredCredential` and provider config/token structs.
- **`F008` + `F011` Native plugin redirect & C-ABI `FfiFuture` safety:** Enforce HTTPS (or loopback-only HTTP) on every redirect hop via `reqwest::redirect::Policy::custom` (rejecting redirects to plaintext HTTP or non-loopback private/link-local addresses). **[Author Call — `F008` Schema & Verification Scope]:** Keep `INTENT_SCHEMA = 1` and `RELEASE_SCHEMA = 1` additively backward-compatible by adding optional `sha256: Option<String>` and `public_key: Option<String>` (hex/base64 Ed25519) on `PluginIntent` and optional per-artifact `signature: Option<String>` (Ed25519 over the canonical `(id, version, target, sha256)` tuple via `ring::signature::ED25519`, preserving multi-OS `pi plugin merge` compatibility) on `ReleaseArtifact`; enforce fail-closed verification inside `PluginManager` whenever `sha256` or `public_key` is present while keeping unpinned HTTPS installs permitted in user/trusted-project scope (full CLI signing/keygen PKI remains out of scope per Section 2 Non-Goals). Make `pi_plugin_abi::FfiFuture::new` private so public C-ABI async exports must use panic-catching `FfiFuture::new_catching_panic`.
- **`F005` + `F012` + `F013` + `F014` + `F015` + `F020` + `F023` CI, CLI, Daemon & Session lifecycle fixes:** Fix `-p pi-session-jsonl` → `-p pi-session-store` in `.github/workflows/{ci,nightly-stability}.yml` and update `scripts/test-core.sh`; pass daemon/takeover `--api-key` via scrubbed `PI_API_KEY_OVERRIDE` env var and redact all catalog provider key env vars in `DaemonLogWriter`; forward `timeout_seconds`, `cwd`, `workspace`, and `IsolatedSessionOptions` in `CodingTimerSource` with at-most-once recovery (`OQ3`); always record `OperationFinished::Failed` on compaction persist errors and route standalone `MAIN_LANE` operation transitions through `SessionActor`; fix `apps/pi-cli` exit-code propagation (`Result<i32, String>`) and forwarded `arguments`; deduplicate daemon flag pre-parsing via `BuiltinFlagSchema::global()` + codegen check for `node-host.ts`; eliminate raw `eprintln!`, `.expect()` pool panics, swallowed `"Always Allow"`/UI-setting errors, and SWR catalog `in_flight` lock leaks (`Drop` guard + `OQ5`).

#### Tranche 2: Async I/O Offloading, Resource Bounds & Spine Decoupling
Covers: `F016`, `F017`, `F022`, `F024`, `F025`.
- **`F016` Async I/O & `session/list` fast path:** Make SQLite lease acquire/release non-blocking async commands (`oneshot` + fire-and-forget release in `Drop`) and run SQLite reader queries / legacy `.jsonl` sync in `spawn_blocking`; persist/maintain `title`, `first_user_message`, `message_count`, and `size_bytes` summary columns in SQLite `sessions` (schema migration) so `pi-rpc` and `CodingSessionPool` `session/list` never parse full transcripts per row; wrap `RemoteGateway`, `CodingSessionPool`, `PluginManager`, and `SkillManageTool` synchronous disk I/O in `spawn_blocking`; move `SystemClipboard::set_text` onto a bounded background worker with a 2s subprocess timeout and cached `tmux` capability detection.
- **`F017` + `F024` Bounded memory, channels & disk caches:** Unify `EngineSharedState` and `CodingSessionPool` onto one shared `background_hubs` registry with idle eviction (`rx_count == 0`), prune idle `thread_turn_gates`, bound `sqlite_preview_cache` and `ORPHAN_PRUNE_TRACKER` with LRU caps, remove retired IDs from `NativePiHost.generations` on retirement acknowledgement, cap `DiagnosticState.diagnostics` (`VecDeque` max 512) and live TUI `TranscriptItem::Shell` streaming buffers, switch V1 RPC `read_input` (`crates/pi-rpc/src/ui.rs:949`) to `read_bounded_line`, replace unscoped `PERSISTED_TEMP_LOGS` with session-scoped temp registries cleaning up both `pi-bash-*` and `pi-codemode-*` spill files on session close / daemon eviction, prune stale `<agent_dir>/cache/plugins/artifacts/<sha256>` directories on startup, serialize concurrent `AcpState::open_session` per `session_id` with idle eviction + deterministic `(Reverse(created_at), id)` pagination + persisted titles, abort `spawn_abort_bridge` on `GuestFfiTask::drop`, and bound streaming update channels.
- **`F022` + `F025` Spine decoupling, provider OAuth transport & shell loop unification:** Move tool permission/risk classification onto declarative `pi_plugin::Tool` metadata (keeping generic defaults in `pi-agent` and product rules in `domains/coding` / `domains/daemon`), resolve home/cache env vars strictly from `pi_core::Environment`, move prompt-cache replay capability onto `ModelSpec`, and gate `repair_misclassified_isolated_sync` behind `PRAGMA user_version` in `sessions.db`; hoist `encode_raw_request_payload` into `pi-provider-core`, thread configured `Arc<dyn HttpTransport>` through all 7 OAuth modules, add `connect_timeout(10s)` + cross-origin auth-header stripping on `pi-mcp` `HttpBackend`, and unify `pi-shell`'s `execute_launch_inner` and `DetachedShell::run_to_completion` around one `RunningShell` state machine.

#### Tranche 3: Option B Dependency/Time/Lock Migration, Test Relocation & Doc Hygiene
Covers: `F027`, `F028`, `F029`, `F030` (+ `OQ2`, `OQ7`).
- **`F027` Option B dependencies & `cargo-deny`:**
  - Replace `fs2` across all 10 crates with std `File::lock` / `lock_shared` / `try_lock` / `unlock`.
  - Migrate all workspace `chrono`, `chrono-tz`, and `croner` usages to workspace `jiff = "0.2"` + `pi_core::time::unix_timestamp_ms()` + owned 5-field POSIX cron matcher in `pi-plugin-schedule/src/schedule.rs` (with `proptest` DST/leap-year/OR-vs-AND day semantics tests).
  - Normalize all workspace `Cargo.toml` packages to `version.workspace = true` (`1.0.6`) and `.workspace = true` dependencies; remove `tempfile` from normal `[dependencies]` where unused; streamline `packages/pi` redundant `zod` frame schemas (`OQ7`).
  - Configure `[advisories]`, `[licenses]`, and `[sources]` (explicitly allowing the pinned `djs` git revision and wrapper-scoping any upstream `oauth2`→`chrono` advisory) in `deny.toml`, remove stale `walkdir` skip, and update `.github/workflows/ci.yml:98` to `cargo deny --locked check advisories bans licenses sources`.
- **`F028` Option B test suite relocation & flake removal:**
  - Relocate `cli_unit/*` and product `tui/*` tests into `apps/pi-cli/tests/`, and domain-free `composer_and_selection` + `model/*` unit tests into `crates/pi-tui-runtime/tests/` (verifying `cargo test -p pi --test integration dependency_graph` passes).
  - Feature-gate `pi_cli::{test_support, bench_support}`, prune unused `apps/pi-cli` dev-dependencies, replace `sqlite_repo.rs:154`'s `< 2ms` wall-clock assertion with deterministic `EXPLAIN QUERY PLAN` covering-index verification, and add unit tests in `bindings/pi-napi` for generation retirement and hook masks.
- **`F029` + `F030` + `OQ2` Documentation & dead-artifact cleanup:**
  - Reconcile `README.md`, `README.zh-CN.md`, `AGENTS.md`, `CLAUDE.md` (point directly to `AGENTS.md`), `apps/pi-cli/README.md`, `packages/pi/README.md`, `domains/daemon/README.md`, `docs/architecture/{README,daemon-rpc,plugins,tui}.md`, `docs/rpc-conformance.md`, `crates/pi/README.md`, and `crates/pi-session-core/src/lib.rs` with 2.0 reality (including environment variable tables and C-ABI `UiContextAccess` scope).
  - Delete orphan `crates/pi-provider/`, `ExportArgs::ratatui`, dead `DaemonRuntimeConfig` fields, fix `/thinking` `|max` hint, and standardize touched files on `parking_lot::Mutex`.

#### Tranche 4: God-File Decomposition & Protocol Mux Deduplication
Covers: `F018`, `F021`, and final `TECH_DEBT_AUDIT.md` resolution audit.
- **`F018` Pure structural decomposition of the 6 >3k-LOC god-files:**
  - `domains/coding/src/mux/mod.rs` (6,309 LOC) → `src/mux/{mod,entry,offline_catalog,directory,search,sidecar,confinement,sweeper,tests}.rs`
  - `plugins/features/pi-plugin-subagents/src/runtime.rs` (4,966 LOC) → `src/runtime/{mod,state,checkpoint,progress,lifecycle,wait,tests}.rs`
  - `crates/pi-tui-runtime/src/model/state.rs` (3,422 LOC) → `src/model/{state,input_history,modal_stack,scroll,reducer}.rs` (with filesystem/git side effects routed through ports/effects)
  - `crates/pi-agent/src/tool_scheduler.rs` (3,016 LOC) → `src/tool_scheduler/{mod,plan,prepare,execute,telemetry,tests}.rs`
  - `domains/daemon/src/cli_host/{daemon,ops}.rs` (5,814 LOC) → focused `cli_host/{start,supervisor,doctor,feishu_adapter,pairing,signals}.rs` submodules + `ChannelPlugin` trait hooks (`redact_secrets`, `doctor_probe`, `merge_watch_conversations`) decoupling Feishu policy from generic daemon CLI host.
- **`F021` Shared `DaemonJsonRpcMux` & unified `pi-rpc` command schema:**
  - Extract shared transport-neutral `DaemonJsonRpcMux` used by both `domains/daemon/src/runtime/ipc/server.rs` (`daemon.sock`) and `domains/daemon/src/remote/ws.rs` (`/v1/ws`), eliminating ~700 LOC of duplicated subscription/approval/error-mapping code. **[Author Call — `/v1/ws` & `daemon.sock` Method/Schema Matrix]:** Route cold/catalog session methods on both transports through `CodingMuxDispatcher` (`LocalTrusted` on `daemon.sock`; `RemoteConfined { allowed_roots }` on `/v1/ws`, gating `session/{list,getSummary,getHistory,listSidecars,search}` on `RemoteScope::SessionRead` and `session/{create,setName,promoteSidecar,delete}` + `tree/{fork,clone}` on `RemoteScope::SessionWrite`). Standardize `session/list` for interactive/unified queries on `CodingMuxDispatcher`'s 12-field superset object (which strictly includes all 6 `RpcSessionDescriptor` fields for backward compatibility while supplying `Pie`'s full `MuxSessionSummary` fields); keep raw `state.host.list_sessions` `DaemonSessionSummary` output (`profile: "background"` exposing IM `ThreadKey`s and host paths) restricted to `LocalTrusted` `daemon.sock` (on `/v1/ws`, `profile: "background"` filters `allowed_roots`-confined `UnifiedSessionItem` rows only).
  - Collapse `crates/pi-rpc` (`src/rpc.rs` 3,122 LOC + `src/jsonrpc.rs` 2,589 LOC) onto one canonical `RpcCommand` model, one generic connection loop, `RawValue`-based JSON-RPC envelope decoding supporting `i64` IDs, `"pong": true` on stdio `ping`, and strict non-empty `"instruction"` validation on `"revise"`.
- **Final Audit Closure:** Re-run `tech-debt-audit` repeat-run verification across `F001`–`F030`, update `TECH_DEBT_AUDIT.md` moving verified items to the `Resolved` table, and run the final exit gates.

---

## 6. What Is Left to the Builder

- Exact submodule private helper boundaries when splitting the six god-files in Tranche 4 (provided each resulting production file targets `< 1,200` LOC with single clear responsibility and zero public API regression).
- Exact internal struct/helper names for the workspace `FileLock` wrapper over `std::fs::File::lock`, the 5-field cron AST in `pi-plugin-schedule/src/schedule.rs`, and the SQLite summary migration version number (`PRAGMA user_version`), pinned concretely in each Tranche Implementation Plan.
