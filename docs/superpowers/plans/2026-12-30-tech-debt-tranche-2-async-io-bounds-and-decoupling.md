# Tech-Debt Tranche 2: Async I/O Offloading, Resource Bounds & Spine Decoupling Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate Tokio-worker blocking I/O and O(N) full-transcript `session/list` reads (`F016`), bound all 10 long-lived memory/channel/temp-disk structures (`F017`, `F024`), decouple generic spine crates from product/vendor specifics (`F022`), and deduplicate provider OAuth transports, MCP redirect handling, and `pi-shell` process supervision (`F025`).

**Architecture:** Push SQLite lease commands and `sessions` summary metadata (`PRAGMA user_version` migration) into the async SQLite writer/blocking pool so neither `append`, `Drop`, nor `session/list` ever stalls Tokio workers or parses cold transcripts; bound long-lived maps, channels, and temp spill directories via session-scoped registries and idle eviction; move tool risk classification onto declarative `pi_plugin::Tool` metadata and `ModelSpec`; and unify `pi-provider-core` raw payload/OAuth transport wiring and `pi-shell`'s `RunningShell` loop.

**Tech Stack:** Rust 2024, Tokio (`spawn_blocking`, `oneshot`, bounded `mpsc`), `rusqlite` (`PRAGMA user_version`), `reqwest`, `pi-plugin`, `pi-agent`, `pi-session`, `pi-shell`, `pi-acp`, `pi-mcp`, `pi-napi`.

**Spec:** `docs/superpowers/specs/2026-12-30-tech-debt-zero-overhaul-design.md`

## Global Constraints

- Execute in an isolated git worktree (`superpowers:using-git-worktrees`) branched after Tranche 1.
- Run GitNexus `impact` before modifying cross-module symbols and `detect-changes --scope all --repo .` before every commit.
- Run **only** affected-crate targeted checks per task (`cargo test -p <crate>`, `cargo clippy -p <crate> --all-targets -- -D warnings`, `cargo fmt --all -- --check`, `git diff --check`). Never run `vue-tsc` or routine `--workspace` suites (`RULE[user_global]`).
- Keep `cargo test -p pi --test integration dependency_graph` green.

## Review Focus

- **Dropping an open `Session` inside an async Tokio task while the SQLite writer thread is flushing a 64-command batch:** `SessionLease::drop` must enqueue a non-blocking `WriteCommand::ReleaseLease` without blocking the Tokio worker on `mpsc::Receiver::recv()`. Pinned in Task 1.
- **`session/list` on a `sessions.db` containing 500 sessions with multi-MB transcripts:** Must read `title`, `first_user_message`, `message_count`, and `size_bytes` directly from indexed `sessions` summary columns in O(rows) with zero `read_document` calls, including backfilling pre-migration databases once via `PRAGMA user_version`. Pinned in Task 1.
- **V1 RPC client piping a 20 MiB newline-free payload into `--mode rpc --rpc-v1-compat`, or two concurrent ACP `session/load` calls racing on the same `session_id`:** V1 `read_input` must reject lines exceeding `DEFAULT_RPC_QUEUE_MAX_BYTES`, and losing/duplicate ACP session opens must serialize or shut down spawned MCP child processes cleanly without leaking subprocesses. Pinned in Task 3.
- **Multi-session `pi-daemon` running shell commands >50 KiB and `codemode` scripts in Session A while Session B is mid-turn:** Evicting Session A must clean up Session A's `/tmp/pi-bash-*` and `/tmp/pi-codemode-*` spill files without unlinking Session B's active spill logs. Pinned in Task 3.
- **Custom SDK `pi::Tool` embedded without `pi-coding` vs built-in `write`/`bash` tools under `PermissionMode::Plan`:** Declarative `ToolPermissionProfile` on `pi_plugin::Tool` must preserve exact built-in coding/daemon risk decisions while letting custom SDK tools declare read-only/mutating profiles without hardcoded tool-name tables in `pi-agent`. Pinned in Task 4.

---

## File Structure

- `crates/pi-session-store/src/sqlite/{schema.rs,writer.rs,repo.rs,leases.rs}`, `crates/pi-session-core/src/types.rs`, `crates/pi-rpc/src/rpc.rs`, `domains/coding/src/mux/mod.rs` — Non-blocking async lease ops, `spawn_blocking` SQLite reads/legacy sync, `PRAGMA user_version` one-time migration + summary columns (`title`, `first_user_message`, `message_count`, `size_bytes`) eliminating `read_document` in `session/list` (`F016`, `F022`).
- `domains/daemon/src/remote/{workspace_api.rs,mod.rs,ws.rs}`, `crates/pi-plugin-manager/src/install/mod.rs`, `plugins/features/pi-plugin-skills/src/tools.rs`, `crates/pi-tui-runtime/src/{platform/clipboard.rs,event_loop.rs,controller/actions.rs,model/state.rs}` — `spawn_blocking` disk offloading and timed 2s background TUI clipboard worker with cached `tmux` capability + capped live `TranscriptItem::Shell` buffer (`F016`, `F017`).
- `domains/daemon/src/{runtime/mod.rs,remote/mod.rs,host/mod.rs}`, `domains/coding/src/mux/mod.rs`, `bindings/pi-napi/src/lib.rs`, `packages/pi/src/runtime/extension-host.ts`, `crates/pi-plugin/src/{plugin/diagnostics.rs,tool.rs}`, `crates/pi-rpc/src/ui.rs`, `crates/pi-shell/src/{lib.rs,operations.rs}`, `domains/coding/plugins/features/pi-plugin-codemode/src/{lib.rs,output.rs}`, `crates/pi-plugin-manager/src/{loader/mod.rs,native/cabi_guest.rs}`, `crates/pi-acp/src/lib.rs`, `crates/pi-session/src/management/isolated.rs` — Bounded caches, shared/evicted `background_hubs`, retired NAPI generation removal, session-scoped temp-artifact cleanup, C-ABI artifact cache GC + `spawn_abort_bridge` abort, bounded streaming channels, and `pi-acp` per-session open lock + eviction + deterministic pagination (`F017`, `F024`).
- `crates/pi-plugin/src/tool.rs`, `crates/pi-core/src/model.rs`, `crates/pi-agent/src/permissions/{policy.rs,risk.rs,rules.rs,interactive.rs}`, `crates/pi-session/src/runtime/cache_warmer.rs`, `domains/coding/tools/src/**`, `domains/coding/src/**`, `domains/daemon/src/**` — Declarative `ToolPermissionProfile`, `Environment`-sourced home/`PI_CACHE_RETENTION`, and `ModelSpec` cache-warming metadata (`F022`).
- `crates/pi-provider-core/src/lib.rs`, `plugins/providers/{pi-wire-anthropic,pi-wire-openai,pi-wire-cloud,pi-provider-catalog}/src/**`, `crates/pi-mcp/src/runtime/http_client/backend.rs`, `crates/pi-shell/src/lib.rs` — Shared `encode_raw_request_payload`, configured `Arc<dyn HttpTransport>` across OAuth helpers, MCP `connect_timeout` + cross-origin auth-header stripping, and unified `RunningShell` loop (`F025`).

---

### Task 1: Make SQLite Reads/Leases Non-Blocking, Gate Startup Repair on `PRAGMA user_version` & Project `session/list` Summary Columns (`F016`, `F022`)

**Files:**
- Modify: `crates/pi-session-core/src/types.rs` (extend `SessionSummary` with `title: Option<String>`, `first_user_message: Option<String>`, `message_count: u64`, `size_bytes: u64`)
- Modify: `crates/pi-session-store/src/sqlite/{schema.rs,writer.rs,repo.rs,leases.rs}`
- Modify: `crates/pi-rpc/src/rpc.rs:804-860`
- Modify: `domains/coding/src/mux/mod.rs:3795-3840`

**Interfaces:**
- Produces:
  - `PRAGMA user_version = 2` migration in `crates/pi-session-store/src/sqlite/schema.rs`: runs `repair_misclassified_isolated_sync` **once** on v0/v1 → v2 upgrade, adds `title`, `first_user_message`, `message_count`, and `size_bytes` columns to `sessions`, backfills existing rows once, and updates those columns incrementally inside `exec_insert_session` / `exec_append_mutations`.
  - Async `oneshot`-backed lease acquire/release (`SessionLease::drop` sends non-blocking fire-and-forget `WriteCommand::ReleaseLease` over bounded/coalesced writer channel and `SqliteWriter` joins its OS thread on final `Arc` drop); `with_reader` and `sync_legacy_if_configured` run inside `tokio::task::spawn_blocking`.

- [ ] **Step 1: Write failing tests in `crates/pi-session-store/tests/sqlite_repo.rs` and `crates/pi-rpc`**

1. `session_list_populates_summary_fields_without_reading_documents_and_runs_migration_once`: Insert session with user prompt + custom name, reopen DB, assert `PRAGMA user_version == 2`, `SessionSummary` carries `title`, `first_user_message`, `message_count`, and `size_bytes` directly from `repo.list().await`.
2. `dropping_session_lease_inside_tokio_runtime_does_not_block_worker`: Drop `SessionLease` on a single-threaded `current_thread` Tokio runtime while writer queue has queued items without deadlocking.

- [ ] **Step 2: Run targeted tests to verify failure**

Run: `cargo test -p pi-session-store --all-features`
Expected: FAIL.

- [ ] **Step 3: Implement `user_version = 2` summary migration, incremental writer updates, async lease commands, `spawn_blocking` readers, and O(1)-per-row `repo_list_sessions` / `summary_from_sqlite_row`**

Remove the `repo.read_document(&sum.id).await` loop in `crates/pi-rpc/src/rpc.rs:835` and `domains/coding/src/mux/mod.rs:3810` whenever `SessionSummary` provides SQLite summary metadata.

- [ ] **Step 4: Run targeted tests and Clippy**

Run: `cargo test -p pi-session-core -p pi-session-store --all-features && cargo test -p pi-rpc && cargo test -p pi-coding mux:: && cargo clippy -p pi-session-core -p pi-session-store -p pi-rpc -p pi-coding --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/pi-session-core crates/pi-session-store crates/pi-rpc domains/coding
git commit -m "perf(session-store,rpc,mux): add SQLite summary columns, user_version migration gate, and non-blocking async lease/reader I/O"
```

---

### Task 2: Offload Blocking Disk Walks & TUI Clipboard Subprocesses off Async Event Loops (`F016`, `F017`)

**Files:**
- Modify: `domains/daemon/src/remote/{workspace_api.rs,mod.rs,ws.rs}`
- Modify: `domains/coding/src/mux/mod.rs`
- Modify: `crates/pi-plugin-manager/src/install/mod.rs`
- Modify: `plugins/features/pi-plugin-skills/src/tools.rs`
- Modify: `crates/pi-tui-runtime/src/{platform/clipboard.rs,event_loop.rs,controller/actions.rs,model/state.rs}`

**Interfaces:**
- Produces:
  - `spawn_blocking` wrappers around `discover_projects`, `list_file_tree`, `search_files`, `save_blob`/`load_blob`, `CodingSessionPool::{get_cold_history, search_sessions, list_unified_sessions_filtered}`, `PluginManager` artifact hashing/writes, and `SkillManageTool`/`SkillViewTool` filesystem walks/syncs.
  - Background timed `ClipboardWorker` (`Duration::from_secs(2)` subprocess timeout, session-cached `tmux` capability result) reporting completion/errors back via `AppMessage`, plus rolling `MAX_LIVE_SHELL_PREVIEW_BYTES = 256 * 1024` cap on `TranscriptItem::Shell` during `BashExecutionUpdate`.

- [ ] **Step 1: Write failing unit tests in `crates/pi-tui-runtime` for timed clipboard command abortion, cached `tmux` probing, and bounded `BashExecutionUpdate` transcript buffering**

1. Test `run_copy_command_with_timeout` killing a sleeping subprocess (`sleep 10`) after `100ms` timeout and returning `Err("... timed out")`.
2. Test `BashExecutionUpdate` streaming 2 MiB of chunks into `App` and verifying `TranscriptItem::Shell.output.len() <= MAX_LIVE_SHELL_PREVIEW_BYTES + 256`.

- [ ] **Step 2: Run targeted `pi-tui-runtime` tests to verify failure**

Run: `cargo test -p pi-tui-runtime clipboard`
Expected: FAIL.

- [ ] **Step 3: Implement timed async TUI clipboard worker, rolling live shell buffer cap, and `spawn_blocking` disk wrappers across Gateway/Mux/PluginManager/Skills**

Ensure cancelled/timed-out clipboard child processes are killed and reaped so zombies do not accumulate.

- [ ] **Step 4: Run targeted tests and Clippy**

Run: `cargo test -p pi-tui-runtime -p pi-plugin-manager -p pi-plugin-skills -p pi-coding -p pi-daemon && cargo clippy -p pi-tui-runtime -p pi-plugin-manager -p pi-plugin-skills -p pi-coding -p pi-daemon --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/pi-tui-runtime crates/pi-plugin-manager plugins/features/pi-plugin-skills domains/coding domains/daemon
git commit -m "perf(tui,daemon,coding): offload sync disk I/O to spawn_blocking and run TUI clipboard copies with bounded timeouts"
```

---

### Task 3: Bound Long-Lived Caches, Channels, Temp Files, Native Artifact Cache & `pi-acp` Session Lifecycle (`F017`, `F024`)

**Files:**
- Modify: `domains/daemon/src/{runtime/mod.rs,remote/mod.rs,host/mod.rs}`
- Modify: `domains/coding/src/mux/mod.rs`
- Modify: `bindings/pi-napi/src/lib.rs` & `packages/pi/src/runtime/extension-host.ts`
- Modify: `crates/pi-plugin/src/{plugin/diagnostics.rs,tool.rs}`
- Modify: `crates/pi-rpc/src/ui.rs:943-960`
- Modify: `crates/pi-shell/src/{lib.rs,operations.rs}`
- Modify: `domains/coding/plugins/features/pi-plugin-codemode/src/{lib.rs,output.rs}`
- Modify: `crates/pi-plugin-manager/src/{loader/mod.rs,native/cabi_guest.rs}`
- Modify: `crates/pi-session/src/management/isolated.rs`
- Modify: `crates/pi-acp/src/lib.rs`

**Interfaces:**
- Produces:
  - Single shared `BackgroundHubRegistry` with idle eviction (`rx_count == 0`); pruned `thread_turn_gates`; LRU cap (`1,024`) on `sqlite_preview_cache` and `ORPHAN_PRUNE_TRACKER`.
  - `NativePiHost::retire_generation` removing `generation_id` once retirement request/ack settles (`flush_retirements` only awaits unacknowledged live/retiring generations).
  - `DiagnosticState::diagnostics` bounded `VecDeque` (`MAX_PLUGIN_DIAGNOSTICS = 512`); bounded `mpsc::channel(256)` (with latest-progress coalescing where appropriate) on `ToolUpdateSink`, `IsolatedSessionProgressSubscription`, and `execute_with_operations`; `read_bounded_line` in V1 RPC `crates/pi-rpc/src/ui.rs:949`.
  - Scoped `TempArtifactScope` cleaning up session-owned `pi-bash-*` and `pi-codemode-*` spill files on session drop/eviction without touching sibling sessions; startup GC in `crates/pi-plugin-manager/src/loader/mod.rs` pruning unreferenced `<agent_dir>/cache/plugins/artifacts/<sha256>` folders older than active manifests/24h; `GuestFfiTask::drop` aborting `spawn_abort_bridge`'s `JoinHandle`.
  - `AcpState` per-`session_id` async open lock (preventing duplicate MCP subprocess spawns), idle inactive-session eviction (`max 64` or configurable TTL), deterministic `(Reverse(created_at), id)` pagination, and persisted `SessionSummary.title` projection.

- [ ] **Step 1: Write failing unit/integration tests covering each bounded invariant**

1. `pi-rpc` V1 `read_input` rejecting an oversized newline-free frame above `DEFAULT_RPC_QUEUE_MAX_BYTES`.
2. `pi-shell` + `pi-plugin-codemode` scoped temp cleanup: closing Session A removes A's `pi-bash-*` and `pi-codemode-*` files while preserving Session B's live spill files.
3. `bindings/pi-napi` unit test: 50 `prepare_generation` + `retire_generation` cycles leave `generations` empty once acknowledged instead of retaining 50 historical IDs.
4. `pi-acp` test: two concurrent `load_session` calls for the same `session_id` spawn MCP overlays once (zero orphaned processes), and `list_sessions` returns deterministic pages with persisted session titles.
5. `pi-plugin-manager` test: stale unreferenced `<sha256>` directories in `cache/plugins/artifacts/` are pruned while active staged digests remain intact.

- [ ] **Step 2: Run targeted tests to verify failure**

Run: `cargo test -p pi-rpc -p pi-shell -p pi-plugin-codemode -p pi-napi -p pi-acp -p pi-plugin-manager`
Expected: FAIL.

- [ ] **Step 3: Implement all bounded caches, scoped temp registries, NAPI retirement removal, C-ABI abort/artifact cleanup, bounded channels, and `pi-acp` open serialization**

Verify via `rg "unbounded_channel"` in touched modules that no high-volume tool/shell/subagent byte stream remains unbounded.

- [ ] **Step 4: Run targeted tests and Clippy**

Run: `cargo test -p pi-plugin -p pi-rpc -p pi-shell -p pi-plugin-codemode -p pi-napi -p pi-acp -p pi-plugin-manager -p pi-session -p pi-coding -p pi-daemon && cargo clippy -p pi-plugin -p pi-rpc -p pi-shell -p pi-plugin-codemode -p pi-napi -p pi-acp -p pi-plugin-manager -p pi-session -p pi-coding -p pi-daemon --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add bindings/pi-napi packages/pi crates/pi-plugin crates/pi-rpc crates/pi-shell crates/pi-plugin-manager crates/pi-session crates/pi-acp domains/coding domains/daemon
git commit -m "fix(runtime,daemon,acp): bound long-lived caches, channels, NAPI generations, C-ABI artifacts, and session-scoped temp files"
```

---

### Task 4: Decouple Generic Spine (`pi-agent`, `pi-session`) from Hardcoded Product Tool Tables, Ambient Env & Vendor Names (`F022`)

**Files:**
- Modify: `crates/pi-plugin/src/tool.rs`
- Modify: `crates/pi-core/src/model.rs`
- Modify: `crates/pi-agent/src/permissions/{policy.rs,risk.rs,rules.rs,interactive.rs}`
- Modify: `crates/pi-session/src/runtime/cache_warmer.rs`
- Modify: `domains/coding/tools/src/**`, `domains/coding/plugins/**`, `domains/coding/src/**`
- Modify: `domains/daemon/src/**`, `plugins/features/**`, `plugins/providers/**`

**Interfaces:**
- Produces:
  - `ToolPermissionProfile` on `pi_plugin::Tool` (`effect_kind: ReadOnly | MutatingFile | Shell | Delegation | ExternalSideEffect`, optional target-path extractor / protected-path hints), implemented by coding, daemon, and feature tools, plus `PermissionPolicy::with_plan_mode_instructions(String)` supplied by `domains/coding`.
  - `ModelSpec::supports_prompt_cache_warming(&self) -> bool` set by `pi-wire-anthropic` / provider catalog instead of `model.api != "anthropic-messages"` inside `pi-session`.
  - Zero `std::env::var` / `std::env::var_os("HOME")` inside `crates/pi-agent` and `crates/pi-session` (resolved strictly from injected `pi_core::Environment`).

- [ ] **Step 1: Write failing tests in `crates/pi-agent` and `crates/pi-session`**

1. Custom `pi_plugin::Tool` declaring `ToolPermissionProfile::read_only()` is auto-permitted in `Plan` mode without adding its name to any string table in `pi-agent`, while a custom `MutatingFile` tool prompts/blocks as expected.
2. `cache_warmer` ignores ambient `std::env` when `Environment` omits `PI_CACHE_RETENTION` (preserving `crates/pi`'s zero-ambient-env guarantee) and honors `Environment`-supplied `PI_CACHE_RETENTION` + `ModelSpec::supports_prompt_cache_warming()`.

- [ ] **Step 2: Run targeted tests to verify failure**

Run: `cargo test -p pi-agent permissions:: && cargo test -p pi-session cache_warmer`
Expected: FAIL.

- [ ] **Step 3: Implement declarative `ToolPermissionProfile`, `Environment`-only home/cache resolution, and `ModelSpec` cache-warming metadata**

Populate ` Environment` in `domains/coding` / `domains/daemon` with `PI_CACHE_RETENTION` and `HOME`/`USERPROFILE` when launching product sessions so CLI/daemon behavior is 100% preserved.

- [ ] **Step 4: Run targeted tests and Clippy**

Run: `cargo test -p pi-plugin -p pi-core -p pi-agent -p pi-session -p pi -p pi-coding-tools -p pi-coding -p pi-daemon && cargo test -p pi --test integration dependency_graph && cargo clippy -p pi-plugin -p pi-core -p pi-agent -p pi-session -p pi -p pi-coding-tools -p pi-coding --all-targets -- -D warnings`
Expected: PASS (`rg 'std::env::var' crates/pi-agent crates/pi-session` returns 0 non-test hits).

- [ ] **Step 5: Commit**

```bash
git add crates/pi-core crates/pi-plugin crates/pi-agent crates/pi-session crates/pi domains/coding domains/daemon plugins
git commit -m "refactor(agent,session): replace hardcoded product tool/vendor checks and ambient env reads with declarative Tool and ModelSpec contracts"
```

---

### Task 5: Deduplicate Provider Raw-Payload & OAuth Transports, Harden `pi-mcp` HTTP Redirects & Unify `pi-shell` Supervision Loop (`F025`)

**Files:**
- Modify: `crates/pi-provider-core/src/lib.rs`
- Modify: `plugins/providers/pi-wire-anthropic/src/{messages.rs,oauth.rs}`
- Modify: `plugins/providers/pi-wire-openai/src/{responses.rs,request.rs,codex.rs,azure/mod.rs,mistral/mod.rs,oauth.rs,chatgpt_oauth.rs,xai/oauth.rs}`
- Modify: `plugins/providers/pi-wire-cloud/src/{google/mod.rs,bedrock/wire.rs}`
- Modify: `plugins/providers/pi-provider-catalog/src/{oauth.rs,models/operations.rs,copilot/oauth.rs,gateways/kimi_oauth.rs,gateways/meta_oauth.rs}`
- Modify: `domains/coding/src/auth/login.rs`
- Modify: `crates/pi-mcp/src/runtime/http_client/backend.rs`
- Modify: `crates/pi-shell/src/lib.rs`

**Interfaces:**
- Produces:
  - `pub fn pi_provider_core::encode_raw_request_payload(encoded: Vec<u8>) -> Result<Arc<RawValue>, ProviderError>` replacing all 9 `mod raw_payload_adapter` copies.
  - OAuth login/refresh entrypoints taking `&dyn HttpTransport` (or `Arc<dyn HttpTransport>` derived from `ProviderCatalogConfig.transport_config`), eliminating unconfigured `ReqwestTransport::new()` fallbacks on production OAuth paths.
  - `pi-mcp` `HttpBackend::default()` setting `.connect_timeout(Duration::from_secs(10))` and stripping static `Authorization` / `X-Api-Key` / custom credential headers when redirected cross-origin.
  - Single `RunningShell` supervision loop in `crates/pi-shell/src/lib.rs` shared by foreground `execute_launch_inner` and background `DetachedShell::run_to_completion` (keeping the macOS `SIGSTOP` → `SIGTERM` → `SIGCONT` process-group dance in `process_tree.rs` untouched).

- [ ] **Step 1: Write failing tests in `pi-provider-catalog`, `pi-mcp`, and `pi-shell`**

1. OAuth refresh test asserting custom `HttpTransport` (recording proxy/timeout/UA config) is invoked by `BuiltinOAuthRefresher` for Anthropic, OpenAI, Codex, Copilot, Kimi, and xAI.
2. `pi-mcp` HTTP backend test: `https://mcp-a.example` redirecting `302` to `https://mcp-b.example` does not forward `Authorization` or custom `X-Api-Key` headers to `mcp-b.example`.
3. Existing + new `pi-shell` foreground/detached signal-grace and inherited-pipe idle-grace tests against the unified `RunningShell` driver.

- [ ] **Step 2: Run targeted tests to verify failure**

Run: `cargo test -p pi-provider-catalog -p pi-mcp -p pi-shell`
Expected: FAIL.

- [ ] **Step 3: Hoist `encode_raw_request_payload`, thread `HttpTransport` through all OAuth callers, harden `pi-mcp` redirect policy, and unify `RunningShell`**

Delete all 9 local `mod raw_payload_adapter` blocks and transport-less OAuth wrappers once callers pass the configured transport.

- [ ] **Step 4: Run targeted tests and Clippy**

Run: `cargo test -p pi-provider-core -p pi-wire-anthropic -p pi-wire-openai -p pi-wire-cloud -p pi-provider-catalog -p pi-mcp -p pi-shell -p pi-coding && cargo clippy -p pi-provider-core -p pi-wire-anthropic -p pi-wire-openai -p pi-wire-cloud -p pi-provider-catalog -p pi-mcp -p pi-shell --all-targets -- -D warnings`
Expected: PASS (`rg "mod raw_payload_adapter" plugins/` returns 0 hits).

- [ ] **Step 5: Commit**

```bash
git add crates/pi-provider-core plugins/providers domains/coding crates/pi-mcp crates/pi-shell
git commit -m "refactor(providers,mcp,shell): deduplicate raw payload and shell loops, thread configured OAuth transport, and strip cross-origin MCP auth headers"
```
