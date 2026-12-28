# Pi Code Direct `daemon.sock` Cutover Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Cut all local `pi-code` chat tabs and session metadata operations over to a single per-`agent_dir` multiplexed `<agent_dir>/daemon/daemon.sock` (JSON-RPC 2.0) connection backed by SQLite-unified `pi-daemon` with `JsPluginHost` enabled by default, deleting `pi-code/src/sessions_sqlite.rs` and local `pi` stdio spawning.

**Architecture:** `pi-rs` upgrades `pi daemon` to boot with `JsPluginHost` by default (advertising `capabilities.jsPluginHost: bool`), unifies `InteractiveSessionManager` on `SqliteSessionRepo` (`<agent_dir>/sessions.db` + legacy `.jsonl` compatibility), adds multi-client-safe `tree/fork`/`tree/clone` returning new `sessionId`s, and exposes `session/create` (`ephemeral`, local-only `extensions`), cold-open `session/subscribe`, `session/list` (`profile`, `includeStats`, `workspaces`), `session/getSummary`, `session/search`, cold/live `session/setName`, and `session/delete` over `daemon.sock`. `pi-code` introduces a per-`agent_dir` multiplexed `LocalDaemon` client (`src/local_daemon.rs`) wrapped in `JsonlProcess::LocalDaemon`, switches `pi.rs`, `chat.rs`, `hub.rs`, `sessions.rs`, `session_search.rs`, `session_links.rs`, and `project_insights.rs` onto it, and removes `src/sessions_sqlite.rs`.

**Tech Stack:** Rust (`tokio`, `serde_json`, `schemars`, `regex`, `rusqlite` in `pi-rs` / `pi-code` budget module), GPUI (`pi-code`), Unix Domain Sockets (NDJSON JSON-RPC 2.0), Node + `pi-napi` launcher.

**Spec:** `/path/to/workspace/pi-rs/docs/superpowers/specs/2026-12-28-pi-code-daemon-sock-design.md`

## Global Constraints

- **Work on isolated feature branches** (`feat/pi-code-daemon-sock`) in both `/path/to/workspace/pi-rs` and `/path/to/workspace/pi-code`; never commit directly to `main` during task execution.
- **Do NOT overwrite `/Users/dev/.local/bin/pi` during task execution**; verify live E2E tests against `pi-rs/target/debug/pi` (and updated local `packages/pi/pi-napi.darwin-arm64.node` via `rm -f && cp && codesign -f -s -`) and ask the user before overwriting `~/.local/bin/pi`.
- **Keep `rusqlite` in `pi-code/Cargo.toml`**: `pi-code/src/pi_config/budget.rs` still reads the budget SQLite database; delete ONLY `pi-code/src/sessions_sqlite.rs` and session-DB direct readers.
- **Keep `JsonlProcess::spawn` (`LocalProcess`) exclusively for `pi-code/src/plugins.rs`** (app plugins); remove local `pi` stdio spawning from `src/pi.rs` and `src/chat.rs`.
- **Keep remote SSH machines (`pi-code/src/machine.rs` + `crates/host`), bare `pi` TUI, `pi attach`, and `WSS /v1/ws` security confinement untouched and passing**: `/v1/ws` MUST NEVER accept or forward `extensions`.
- **`JsPluginHost` enabled by default for `pi daemon start`/`run`/`restart`** unless `--no-extensions` is explicitly passed; advertise `capabilities.jsPluginHost: bool` in `daemon.sock` `InitializeResult`.
- **Interactive-only sidebar filter in `pi-code`**: `pi-code` passes `profile: "interactive"` to `session/list`; background Always-On channel sessions remain excluded from `pi-code` `ChatView` in this cutover.
- **Targeted verification per task**: run crate-level `cargo test -p <crate>` and `cargo clippy -p <crate> --all-targets` during branch development; reserve full `cargo test --workspace` for merging to `main`.
- **Test isolation**: every daemon test MUST use an isolated temp `agent_dir` and cleanly stop its daemon (`daemon/stop`) on drop; never touch `~/.pi/agent/daemon/daemon.sock` or `~/.pi/agent/sessions.db`.

## Review Focus

1. **Stale `daemon.sock` left after daemon `SIGKILL`** — `LocalDaemon::ensure_connected` encounters `ConnectionRefused`, runs `pi --agent-dir <dir> daemon start --direct` under a per-`agent_dir` lock, and connects cleanly without hanging or leaking duplicate daemons (pinned in Task 3).
2. **Legacy `sqlite://<agent_dir>/sessions.db#<session_id>` locators persisted in `hub_state.json` or markdown links** — `sessions::parse_daemon_locator` normalizes them to `daemon://<agent_dir>#<session_id>` so opening, inspecting, renaming, and deleting work seamlessly (pinned in Task 4).
3. **One slow/stalled chat tab sharing a `LocalDaemon` socket with other tabs and sidebar RPCs** — the shared reader thread never blocks on one tab's bounded channel; it uses `try_send` and sends `LinkChange::Missed` only to the overflowing tab while other tabs and `call()` RPCs stay responsive (pinned in Task 3).
4. **Already-running native-only daemon (`capabilities.jsPluginHost == false`)** — `pi-code` never kills/restarts the running daemon; it omits JS `extensions` from `session/create`/`session/subscribe` and surfaces a single non-blocking notice while chat continues working (pinned in Task 2 & Task 3).
5. **Multi-client `tree/fork` and `tree/clone` while another client (`pi attach` or a second tab) is subscribed to the original session** — the original `InteractiveSessionEntry` keeps its immutable `sessionId` and stays uninterrupted for co-attached clients, while the forking client receives a fresh `sessionId` and switches its subscription cleanly (pinned in Task 1, Task 2 & Task 4).

---

### File Structure Map

**`pi-rs`:**
- `apps/pi-cli/src/lib.rs` — Auto-re-exec `pi daemon start|run|restart` via Node JS host when invoked from native binary and `!cli.no_extensions`.
- `domains/daemon/src/cli_host/daemon.rs` — Fix `resolve_spawn_executable(no_extensions: bool)` so `node + PI_CLI_SCRIPT_ENTRYPOINT` takes precedence over `PI_RS_NATIVE_BIN` when JS host is enabled.
- `domains/daemon/src/interactive/mod.rs` — Unify `InteractiveSessionManager` on `SqliteSessionRepo` (`sessions.db` + legacy `.jsonl`), add `ephemeral` + `extensions` to `CreateInteractiveSessionRequest`, add `open_or_get_session_with_extensions`, `get_session_summary`, `rename_session_cold_or_live`, `search_sessions`, `fork_or_clone_session`, and SQLite-aware `list_unified_sessions` & `delete_session`.
- `crates/pi-rpc/src/jsonrpc.rs` — Extend `SchemaClientMethod` schemas (`SessionCreate`, `SessionList`, `SessionSubscribe`, `SessionSearch`, `SessionGetSummary`, `SessionDelete`, `SessionSetName`) + regenerate `specs/jsonrpc-v1.schema.json` and `packages/rpc-types/index.d.ts`.
- `domains/daemon/src/runtime/ipc/server.rs` — Advertise `capabilities.jsPluginHost`, route `session/create` (`ephemeral`, local-only `extensions`), cold-open `session/subscribe`, enriched `session/list`, `session/getSummary`, `session/search`, cold/live `session/setName`, `session/delete`, multi-client-safe `tree/fork` & `tree/clone`, and cold-session fallback on session commands.

**`pi-code`:**
- `src/local_daemon.rs` (NEW) — Per-`agent_dir` multiplexed `LocalDaemon` registry, auto-start lock + `pi daemon start --direct`, single `UnixStream` + reader/writer threads, wire ID rewriting, synchronous `call()`, `DaemonSessionHandle` (`open_new_session`, `attach_session`, `switch_session`, `Drop` → `session/unsubscribe`), non-blocking slow-tab overflow isolation, automatic reconnect + `(epoch, seq)` replay.
- `src/jsonl.rs` — Add `Process::LocalDaemon(DaemonSessionHandle)`; retain `Here(LocalProcess)` exclusively for `src/plugins.rs`.
- `src/jsonrpc.rs` — Add `sessionId` injection and `LocalDaemon` frame helpers.
- `src/sessions.rs` — Replace `SqliteSessionLocator` with `DaemonSessionLocator` (`daemon://<agent_dir>#<id>` + `sqlite://` normalization); cut list/title/exists/workspace/delete over to `LocalDaemon`; remove SQLite lease checks.
- `src/session_search.rs`, `src/session_links.rs`, `src/pi_config/project_insights.rs` — Cut local metadata queries over to `LocalDaemon` (`session/search`, `session/getSummary`, `session/list` with `includeStats: true`).
- `src/pi.rs`, `src/chat.rs`, `src/hub.rs`, `src/settings_ui/{components.rs,tabs/projects.rs}` — Cut local `spawn_pi`, `rename_session`, `ChatView` attach/fork/clone/detach, and `HubView` delete over to `LocalDaemon`.
- `src/sessions_sqlite.rs` (DELETE) and `src/main.rs` — Remove `mod sessions_sqlite;`, add `mod local_daemon;`.

---

### Task 1: `pi-rs` Default `JsPluginHost` for `pi daemon` & SQLite-Unified `InteractiveSessionManager`

**Files:**
- Modify: `pi-rs/apps/pi-cli/src/lib.rs:80-110`
- Modify: `pi-rs/domains/daemon/src/cli_host/daemon.rs:418-445,560-590`
- Modify: `pi-rs/domains/daemon/src/interactive/mod.rs:80-165,480-615,705-800,950-1085,1230-1505`
- Test: `pi-rs/domains/daemon/tests/integration/daemon_sessions.rs`, `pi-rs/apps/pi-cli/tests/daemon_lifecycle.rs`

**Interfaces:**
- Consumes: `pi_session_sqlite::SqliteSessionRepo`, `pi_session::{CreateSessionOptions, OpenSessionOptions, SessionRepository}`
- Produces:
  - `CreateInteractiveSessionRequest { cwd, workspace_preset, additional_directories, permission_mode, model, session_kind, parent_session_id, ephemeral: bool, extensions: Vec<PathBuf> }`
  - `UnifiedSessionSummary` with optional `message_count: Option<usize>`, `size_bytes: Option<u64>`, `storage_kind: Option<String>`, `is_worktree: Option<bool>`
  - `InteractiveSessionManager::has_js_plugin_host(&self) -> bool`
  - `InteractiveSessionManager::open_or_get_session_with_extensions(&self, session_id_or_path: &str, allowed_roots: &[PathBuf], extra_extensions: &[PathBuf]) -> Result<Arc<InteractiveSessionEntry>, DaemonError>`
  - `InteractiveSessionManager::get_session_summary(&self, session_id: &str, now_ms: i64) -> Result<Option<UnifiedSessionSummary>, DaemonError>`
  - `InteractiveSessionManager::rename_session_cold_or_live(&self, session_id: &str, name: &str) -> Result<(), DaemonError>`
  - `InteractiveSessionManager::search_sessions(&self, req: InteractiveSessionSearchRequest) -> Result<InteractiveSessionSearchResponse, DaemonError>`
  - `InteractiveSessionManager::fork_or_clone_session(&self, source_session_id: &str, entry_id: Option<&str>, extra_extensions: &[PathBuf]) -> Result<ForkOrCloneResult, DaemonError>`
  - `resolve_spawn_executable(prefer_js_host: bool) -> Result<(PathBuf, Vec<String>), String>`

- [ ] **Step 1: Create feature branches and write failing TDD tests**

Create branch `feat/pi-code-daemon-sock` in both `pi-rs` and `pi-code` from `main`.
Add failing test `interactive_manager_unifies_sqlite_create_list_cold_open_rename_search_delete_ephemeral_and_multiclient_fork` in `pi-rs/domains/daemon/tests/integration/daemon_sessions.rs` asserting:
1. `create_session` persists a `Main` session into `<agent_dir>/sessions.db` (not a new `.jsonl`), while `ephemeral: true` creates an in-memory session omitted from `list_unified_sessions` and `sessions.db`.
2. `list_unified_sessions` returns both SQLite sessions and an un-imported legacy `.jsonl` file (with `message_count`, `size_bytes`, `storage_kind`), deduplicating already-imported files.
3. `rename_session_cold_or_live` renames a cold SQLite session without spawning a live entry, and `get_session_summary` reflects the updated `title`.
4. `search_sessions` supports `regex: true`, `case_sensitive`, `role` (`"user"`/`"assistant"`/`"any"`), and `workspaces` filtering, returning structured `hits` with byte offsets (`match_start`, `match_end`).
5. `open_or_get_session_with_extensions` cold-opens a SQLite session by ID and loads it into memory.
6. `fork_or_clone_session` creates a distinct `InteractiveSessionEntry` with `new_session_id != source_session_id` while leaving the original live entry's `session_id()` and active subscriber uninterrupted.
7. `delete_session` stops any live entry, removes the SQLite row (preserving `imported_jsonl` stamp), and returns `Ok(true)`.

Add failing unit test `resolve_spawn_executable_prefers_node_entrypoint_over_native_bin_when_js_host_enabled` in `pi-rs/domains/daemon/src/cli_host/daemon.rs` verifying `prefer_js_host = true` picks `(node, [PI_CLI_SCRIPT_ENTRYPOINT])` even when `PI_RS_NATIVE_BIN` is set, whereas `prefer_js_host = false` respects `PI_RS_NATIVE_BIN`.

- [ ] **Step 2: Run tests to verify RED**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-daemon interactive_manager_unifies_sqlite_create_list_cold_open_rename_search_delete_ephemeral_and_multiclient_fork`
Expected: FAIL (missing new fields/methods on `CreateInteractiveSessionRequest` / `InteractiveSessionManager`).

- [ ] **Step 3: Implement `JsPluginHost` default-on daemon startup and SQLite-unified `InteractiveSessionManager`**

1. In `pi-rs/apps/pi-cli/src/lib.rs`: inside `if let Some(CliCommand::Daemon { command }) = &cli.command`, when `js_host.is_none() && !cli.no_extensions && matches!(command, DaemonCommand::Start { .. } | DaemonCommand::Run { .. } | DaemonCommand::Restart { .. })` and `std::env::var_os(JS_HOST_EXEC_GUARD_ENV).is_none()`, probe `discover_js_host_entrypoint(None)` and `try_exec_js_host` if found (falling back cleanly to native if no JS entrypoint exists).
2. In `pi-rs/domains/daemon/src/cli_host/daemon.rs`: update `resolve_spawn_executable(prefer_js_host: bool)` so when `prefer_js_host` is true and running under `node`/`tsx` with `PI_CLI_SCRIPT_ENTRYPOINT`, return `(current_exe, vec![script])` before checking `PI_RS_NATIVE_BIN`; pass `!cli.no_extensions` at call sites.
3. In `pi-rs/domains/daemon/src/interactive/mod.rs`:
   - Add `sqlite_repo: Option<Arc<SqliteSessionRepo>>` to `InteractiveSessionManager` (opened via `SqliteSessionRepo::open_with_lease_owner(&agent_dir.join("sessions.db"), Some(&sessions_dir), LeaseHolderKind::Daemon, "daemon", 60_000)`).
   - Add `has_js_plugin_host(&self) -> bool` returning `self.js_plugin_host.is_some() && self.base_config.discover_extensions` (or `!no_extensions` flag on `base_config`).
   - Add `ephemeral: bool` and `extensions: Vec<PathBuf>` to `CreateInteractiveSessionRequest`; update `create_session` to use `CreateSessionOptions::ephemeral()` when `ephemeral`, `CreateSessionOptions::repository()` for `Main`, and existing `sidecar_sessions_dir` for persistent `Sidecar`; append `req.extensions` to `config.extensions`.
   - Implement `open_or_get_session_with_extensions` checking live map → background runner lease guard → `SqliteSessionRepo` lookup + `allowed_roots` check + `manager.open_session(session_id, ...)` → legacy `.jsonl` fallback. Keep `open_or_get_session` and `open_or_get_session_confined` delegating with `&[]`.
   - Implement SQLite-unified `list_unified_sessions` (SQLite rows + un-imported `.jsonl` deduplicated by session ID & imported path + background runner + live map overlay, skipping ephemeral/sidecar), `get_session_summary`, `rename_session_cold_or_live`, `search_sessions` (using `regex::RegexBuilder` / substring matching across SQLite entries + un-imported `.jsonl`), `delete_session` (live + background + SQLite + `.jsonl`), and `fork_or_clone_session` (extracts branch entries from source session up to `entry_id` or full branch, persists a new SQLite session via `SqliteSessionRepo` / `SessionManager`, spawns a new `InteractiveSessionEntry` without mutating the source entry, and returns `{ session_id, epoch, seq, text, cancelled }`).

- [ ] **Step 4: Run tests & clippy to verify GREEN**

Run:
```bash
cargo test --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-daemon -p pi-cli && \
cargo clippy --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-daemon -p pi-cli --all-targets -- -D warnings
```
Expected: PASS, 0 failures, 0 warnings.

- [ ] **Step 5: Commit Task 1**

```bash
git -C /path/to/workspace/pi-rs add -A
git -C /path/to/workspace/pi-rs commit -m "feat(daemon,cli): enable JsPluginHost by default and unify interactive sessions on SQLite"
```

---

### Task 2: `pi-rs` `daemon.sock` JSON-RPC 2.0 Control Plane Expansion & Codegen

**Files:**
- Modify: `pi-rs/crates/pi-rpc/src/jsonrpc.rs`
- Modify: `pi-rs/domains/daemon/src/runtime/ipc/server.rs`
- Modify: `pi-rs/domains/daemon/src/remote/ws.rs` (verify `/v1/ws` ignores/rejects `extensions` and `tree/fork` / `tree/clone` stays safe)
- Regenerate: `pi-rs/specs/jsonrpc-v1.schema.json`, `pi-rs/packages/rpc-types/index.d.ts`
- Test: `pi-rs/domains/daemon/src/runtime/ipc/tests.rs`, `pi-rs/domains/daemon/tests/integration/daemon_sessions.rs`, `pi-rs/crates/pi-rpc/tests/jsonrpc.rs`

**Interfaces:**
- Consumes: Task 1's `InteractiveSessionManager` SQLite methods, `has_js_plugin_host()`, `CreateInteractiveSessionRequest::{ephemeral, extensions}`, `open_or_get_session_with_extensions`, `get_session_summary`, `rename_session_cold_or_live`, `search_sessions`, `fork_or_clone_session`.
- Produces (wire JSON-RPC 2.0 contract on `daemon.sock`):
  - `initialize` → `capabilities.jsPluginHost: bool`
  - `session/create` params: `{ cwd?, workspacePreset?, additionalDirectories?, permissionMode?, model?, sessionKind?, parentSessionId?, ephemeral?, extensions? }` → `{ sessionId, epoch, seq }`
  - `session/subscribe` params: `{ sessionId, epoch?, fromSeqExclusive?, extensions? }` → `{ mode: "snapshot"|"replay", sessionId, epoch, seq, currentSeq?, replayedCount?, snapshot }`
  - `session/list` params: `{ cwd?, workspaces?, limit?, includeStats?, profile?: "interactive"|"background" }` → `{ sessions: [...] }`
  - `session/getSummary` params: `{ sessionId }` → `{ found, sessionId?, cwd?, name?, firstUserMessage?, updatedAtMs?, messageCount?, sizeBytes?, isRunning?, pendingApprovals?, isWorktree? }`
  - `session/search` params: `{ query, regex?, caseSensitive?, role?, cwd?, workspaces?, limit?, maxLinesPerSession? }` → `{ sessions: [{ sessionId, cwd, title, updatedAtMs, hits: [{ role, text, matchStart, matchEnd }] }], matches, truncated }`
  - `session/setName` params: `{ sessionId, name }` → `{}`
  - `session/delete` params: `{ sessionId }` → `{ deleted: bool }`
  - `tree/fork` / `tree/clone` params: `{ sessionId, entryId?, extensions? }` → `{ sessionId, epoch, seq, text?, cancelled }`

- [ ] **Step 1: Write failing TDD tests**

1. In `pi-rs/domains/daemon/src/runtime/ipc/tests.rs`: add `daemon_sock_full_sqlite_lifecycle_search_cold_rename_multiclient_fork_and_js_host_capability` verifying over a real `daemon.sock` Unix socket:
   - `initialize` returns `capabilities.jsPluginHost` (boolean).
   - `session/create` with `ephemeral: true` is excluded from `session/list { profile: "interactive" }`, while normal `session/create` appears in `session/list { profile: "interactive", includeStats: true }` with `messageCount`/`sizeBytes`.
   - `session/subscribe` cold-opens a persisted SQLite session not yet in memory (and honors `extensions` on local `daemon.sock`).
   - `session/setName` renames a cold SQLite session and `session/getSummary` returns the new `name`.
   - `session/search` with `regex: true` and `workspaces: [...]` returns matching `hits` with byte offsets.
   - `tree/fork` & `tree/clone` with a second socket subscribed to the original `sessionId` returns a new `sessionId` while the second socket's original session remains untouched and receives no spurious switch.
   - `session/delete` removes the session so `session/getSummary` returns `found: false`.
2. In `pi-rs/domains/daemon/tests/integration/daemon_sessions.rs`: add assertion in the `/v1/ws` test verifying that passing `extensions: ["/tmp/evil.js"]` in `session/create` or `session/subscribe` over `/v1/ws` is ignored/rejected and never loaded.

- [ ] **Step 2: Run tests to verify RED**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-daemon daemon_sock_full_sqlite_lifecycle_search_cold_rename_multiclient_fork_and_js_host_capability`
Expected: FAIL (missing `jsPluginHost` capability, `session/getSummary`, `session/search`, `session/delete`, cold-open on `session/subscribe`, new `sessionId` on `tree/fork`).

- [ ] **Step 3: Implement `daemon.sock` routing & update schema codegen**

1. In `pi-rs/domains/daemon/src/runtime/ipc/server.rs`:
   - In `initialize`: query `interactive_manager(state).is_some_and(|m| m.has_js_plugin_host())` and include `"jsPluginHost"` in `capabilities`.
   - In `session/create`: parse `ephemeral: bool` and `extensions: Vec<PathBuf>` and pass to `CreateInteractiveSessionRequest`.
   - In `handle_ipc_subscribe_session`: parse optional `extensions: Vec<PathBuf>`; if not already live in `mgr.get_live_session(target_id)` and not a live background session, call `mgr.open_or_get_session_with_extensions(target_id, &[], &extensions)` before falling back to background sessions.
   - In `session/list`: support `profile: "interactive" | "background"`, `cwd` / `workspaces`, `limit`, and `includeStats: bool` using `mgr.list_unified_sessions(now_ms)`.
   - Add direct handlers for `session/getSummary`, `session/search`, `session/setName` (cold or live via `mgr.rename_session_cold_or_live`), `session/delete` (`mgr.delete_session`), and `tree/fork` / `tree/clone` (`mgr.fork_or_clone_session` returning `{ sessionId, epoch, seq, ... }`).
   - In `dispatch_daemon_session_command` catch-all: resolve via `mgr.open_or_get_session(target_id)` instead of only `get_live_session`.
2. In `pi-rs/crates/pi-rpc/src/jsonrpc.rs`: update `SchemaClientMethod` variants (`SessionCreate`, `SessionList`, `SessionSubscribe`, `SessionSearch`, `SessionGetSummary`, `SessionDelete`, `SessionSetName`) with the new optional fields.
3. Regenerate schema & TS declarations:
   `cargo run --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-rpc --example gen_rpc_v2_schema`

- [ ] **Step 4: Run tests, clippy, and rebuild `pi` + `pi-napi` for Task 4 E2E**

Run:
```bash
cargo test --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-rpc -p pi-tui-runtime -p pi-daemon -p pi-daemon-cli -p pi-cli && \
cargo test --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-cli-integration-tests --test daemon_attach_rpc_v2 && \
cargo clippy --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-rpc -p pi-tui-runtime -p pi-daemon -p pi-daemon-cli -p pi-cli --all-targets -- -D warnings && \
cargo build --manifest-path /path/to/workspace/pi-rs/Cargo.toml -p pi-cli -p pi-napi && \
rm -f /path/to/workspace/pi-rs/packages/pi/pi-napi.darwin-arm64.node && \
cp /path/to/workspace/pi-rs/target/debug/libpi_napi.dylib /path/to/workspace/pi-rs/packages/pi/pi-napi.darwin-arm64.node && \
codesign -f -s - /path/to/workspace/pi-rs/packages/pi/pi-napi.darwin-arm64.node
```
Expected: All tests PASS, 0 clippy warnings, `pi` + `pi-napi` built and ad-hoc signed.

- [ ] **Step 5: Commit Task 2**

```bash
git -C /path/to/workspace/pi-rs add -A
git -C /path/to/workspace/pi-rs commit -m "feat(daemon,rpc): expose full SQLite session CRUD, cold-open, fork, and jsPluginHost over daemon.sock"
```

---

### Task 3: `pi-code` Multiplexed `LocalDaemon` Connection Manager & `JsonlProcess::LocalDaemon`

**Files:**
- Create: `pi-code/src/local_daemon.rs`
- Modify: `pi-code/src/main.rs` (add `mod local_daemon;`)
- Modify: `pi-code/src/jsonl.rs:60-210` (add `Process::LocalDaemon(DaemonSessionHandle)`)
- Modify: `pi-code/src/jsonrpc.rs` (add `inject_session_id` / wire ID helpers)
- Test: `pi-code/src/local_daemon.rs` (`#[cfg(test)] mod tests`)

**Interfaces:**
- Consumes: Task 2's `daemon.sock` JSON-RPC 2.0 wire contract.
- Produces:
  - `local_daemon::for_agent_dir(agent_dir: PathBuf, launch_cmd: Option<DaemonLaunchSpec>) -> Arc<LocalDaemon>`
  - `LocalDaemon::call(&self, method: &str, params: Value, timeout: Duration) -> Result<Value, String>`
  - `LocalDaemon::has_js_plugin_host(&self) -> Option<bool>`
  - `LocalDaemon::open_new_session(&self, req: NewDaemonSession) -> std::io::Result<(DaemonSessionHandle, mpsc::Receiver<JsonlMessage>)>`
  - `LocalDaemon::attach_session(&self, session_id: &str, extensions: Vec<PathBuf>) -> std::io::Result<(DaemonSessionHandle, mpsc::Receiver<JsonlMessage>)>`
  - `DaemonSessionHandle::session_id(&self) -> String`, `switch_session(&self, new_session_id: String, epoch: u64, seq: u64) -> Result<(), String>`, `send_line(&self, line: &str) -> Result<(), String>`, `capabilities(&self) -> Value`
  - `JsonlProcess::local_daemon(handle: DaemonSessionHandle) -> Self` and `JsonlProcess::daemon_session(&self) -> Option<&DaemonSessionHandle>`

- [ ] **Step 1: Write failing unit & mock-socket tests in `pi-code/src/local_daemon.rs`**

Write tests against an in-process mock `UnixListener` simulating `daemon.sock`:
1. `multiplexes_two_tabs_and_sync_calls_without_id_collision`: Two tabs both send `"id": "r-1"` concurrently while a background `call("session/list", ...)` runs; each receives only its own response with its original ID restored and only notifications matching its `sessionId`.
2. `slow_tab_channel_overflow_emits_missed_without_stalling_sibling_tab_or_rpc_call`: Fill Tab A's bounded `mpsc` receiver without reading; send 1,100 notifications to Tab A followed by a notification to Tab B and a `call("ping", ...)`; Tab B and `call("ping")` complete within <200ms and Tab A receives `LinkChange::Missed`.
3. `disconnect_reconnects_and_replays_or_reports_missed_or_gone`: Drop server connection → tabs get `LinkChange::Lost`; restart mock listener returning `mode: "replay"` for Tab 1, `mode: "snapshot"` for Tab 2, and `-32001` for Tab 3 → tabs receive `LinkChange::Back` + replayed event, `LinkChange::Missed`, and `LinkChange::Gone` respectively.
4. `native_only_daemon_omits_js_extensions_without_restarting_and_warns_once`: Mock server replies `capabilities: { "jsPluginHost": false }` → `open_new_session` sends `session/create` WITHOUT `extensions` and delivers a non-blocking warning notice without closing/restarting the socket.
5. `stale_socket_triggers_serialized_autostart_once`: Pre-create a dead/unbound socket path (`ConnectionRefused`), spawn 4 concurrent `ensure_connected` calls with a stub auto-start hook → hook is invoked exactly once, all 4 callers succeed.
6. `dropping_handle_sends_unsubscribe_without_abort`: Dropping `DaemonSessionHandle` sends `session/unsubscribe { sessionId }` and never sends `turn/abort` or `daemon/stop`.

- [ ] **Step 2: Run tests to verify RED**

Run: `cargo test --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-code local_daemon::tests`
Expected: FAIL (`local_daemon` module/methods not implemented yet).

- [ ] **Step 3: Implement `pi-code/src/local_daemon.rs`, `JsonlProcess::LocalDaemon`, and `jsonrpc.rs` helpers**

1. Create `pi-code/src/local_daemon.rs` implementing:
   - Global `Mutex<HashMap<PathBuf, Arc<LocalDaemon>>>` keyed by canonical `agent_dir`.
   - Per-`LocalDaemon` startup mutex running `installation` launcher with `--agent-dir <agent_dir> daemon start --direct` on `NotFound`/`ConnectionRefused` (polling `<agent_dir>/daemon/daemon.sock` up to 10s; capturing stderr + `<agent_dir>/daemon/daemon.log` tail on failure).
   - Dedicated reader & writer threads over cloned `UnixStream`, handshake (`initialize` + `initialized`) caching `InitializeResult` (`capabilities.jsPluginHost`).
   - Wire ID allocator (`d-1`, `d-2`, ...) mapping `(wire_id -> TabTarget { tab_key, original_id })` or `SyncWaiter(Sender<Result<Value, String>>)`.
   - Non-blocking `try_send` fanout per `sessionId` (tracking `(epoch, seq)` cursor per tab; on `Full`, marking tab `needs_resync` and signaling `LinkChange::Missed`).
   - Automatic reconnect loop with exponential backoff (`250ms`..`5s`), re-handshake, and `(epoch, fromSeqExclusive)` re-subscription mapping `replay` → `Back`, `snapshot` → `Missed`, `-32001` → `Gone`.
   - `DaemonSessionHandle::switch_session` for multi-client-safe `tree/fork` / `tree/clone` (unsubscribes old `sessionId`, subscribes new `sessionId` in the demux table).
2. Wire `Process::LocalDaemon(DaemonSessionHandle)` in `pi-code/src/jsonl.rs` (keeping `Here(LocalProcess)` untouched for `src/plugins.rs`) and `sessionId` injection helper in `pi-code/src/jsonrpc.rs`.

- [ ] **Step 4: Run tests & clippy to verify GREEN**

Run:
```bash
cargo test --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-code local_daemon::tests && \
cargo clippy --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-code --all-targets 2>&1 | rg "src/local_daemon.rs|src/jsonl.rs|src/jsonrpc.rs" || true
```
Expected: All 6 `local_daemon` tests PASS, 0 clippy warnings in `local_daemon.rs`/`jsonl.rs`/`jsonrpc.rs`.

- [ ] **Step 5: Commit Task 3**

```bash
git -C /path/to/workspace/pi-code add src/local_daemon.rs src/main.rs src/jsonl.rs src/jsonrpc.rs
git -C /path/to/workspace/pi-code commit -m "feat(rpc): add multiplexed LocalDaemon connection manager over daemon.sock"
```

---

### Task 4: `pi-code` Full Cutover (`pi.rs`, `chat.rs`, `hub.rs`, Metadata Consumers) & Deletion of `sessions_sqlite.rs`

**Files:**
- Delete: `pi-code/src/sessions_sqlite.rs`
- Modify: `pi-code/src/main.rs` (remove `mod sessions_sqlite;`)
- Modify: `pi-code/src/sessions.rs`
- Modify: `pi-code/src/session_search.rs`
- Modify: `pi-code/src/session_links.rs`
- Modify: `pi-code/src/pi_config/project_insights.rs`
- Modify: `pi-code/src/pi.rs`
- Modify: `pi-code/src/chat.rs`
- Modify: `pi-code/src/hub.rs`
- Modify: `pi-code/src/settings_ui/components.rs`
- Modify: `pi-code/src/settings_ui/tabs/projects.rs`
- Test: `pi-code/src/local_daemon.rs` (live E2E test against isolated `pi daemon`) + existing unit tests across modified modules.

**Interfaces:**
- Consumes: Task 3's `LocalDaemon`, `DaemonSessionHandle`, `JsonlProcess::local_daemon`, Task 2's `daemon.sock` JSON-RPC 2.0 methods.
- Produces:
  - `DaemonSessionLocator { agent_dir: PathBuf, session_id: String }` in `pi-code/src/sessions.rs`
  - `sessions::parse_daemon_locator(path: &Path) -> Option<DaemonSessionLocator>` (accepting BOTH `daemon://<agent_dir>#<id>` and legacy `sqlite://<agent_dir>/sessions.db#<id>`)
  - `sessions::format_daemon_locator(agent_dir: &Path, session_id: &str) -> PathBuf`
  - Zero remaining references to `sessions_sqlite` or local `pi` `LocalProcess` spawning.

- [ ] **Step 1: Write failing tests for locator normalization, `ChatView` fork-switch, and live `daemon.sock` E2E**

1. In `pi-code/src/sessions.rs`: add unit test `parses_daemon_locators_and_normalizes_legacy_sqlite_locators` verifying:
   - `daemon:///Users/x/.pi/agent#sid-1` parses cleanly.
   - legacy `sqlite:///Users/x/.pi/agent/sessions.db#sid-1` parses to `DaemonSessionLocator { agent_dir: "/Users/x/.pi/agent", session_id: "sid-1" }` and normalizes to `daemon:///Users/x/.pi/agent#sid-1`.
2. In `pi-code/src/local_daemon.rs`: add `#[ignore]` live E2E test `live_daemon_sock_full_session_lifecycle_bridge_usage_fork_and_detach_reattach` using an isolated temp `agent_dir` and `PI_EXECUTABLE` (`pi-rs/target/debug/pi`):
   - Auto-starts isolated `pi daemon`, verifies `capabilities.jsPluginHost == true` (when running via Node launcher), creates a session with `pi-gpui-bridge.ts`, observes `ui/notify` (`pi-gpui:usage`), queries `session/getState` + `model/listAvailable`, renames via `session/setName`, lists via `session/list { profile: "interactive", includeStats: true }`, searches via `session/search`, forks via `tree/fork` verifying a new `sessionId` is returned, detaches (`Drop`) and re-attaches without killing the session, deletes via `session/delete`, and stops the test daemon via `daemon/stop` on drop.

- [ ] **Step 2: Run unit test to verify RED**

Run: `cargo test --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-code parses_daemon_locators_and_normalizes_legacy_sqlite_locators`
Expected: FAIL (`DaemonSessionLocator` / `parse_daemon_locator` not implemented yet).

- [ ] **Step 3: Perform full `pi-code` cutover and delete `src/sessions_sqlite.rs`**

1. **`src/sessions.rs`**:
   - Define `DaemonSessionLocator`, `parse_daemon_locator` (handling `daemon://` + legacy `sqlite://`), `is_daemon_locator`, `format_daemon_locator`, `normalize_session_locator`, `daemon_locator_for_launch`.
   - Route `list_sessions_for_launches` → `LocalDaemon::call("session/list", json!({ "cwd": workspace, "limit": limit, "profile": "interactive" }))` across unique canonical `agent_dir`s of `launches` (gracefully returning empty if `pi` is not yet installed).
   - Route `session_title`, `session_exists`, `workspace_of` → `session/getSummary`; `delete_session` → `session/delete`.
   - Remove `foreign_lease_holder` / `foreign_lease_holder_excluding` SQLite lease checks (return `None` or remove callers).
2. **`src/session_search.rs`**: route `search_local` → `LocalDaemon::call("session/search", ...)` across unique local `agent_dir`s, converting returned `hits` into `pi_gpui_host::search::Results`.
3. **`src/session_links.rs`**: route local `DaemonSessionLocator` (including normalized legacy `sqlite://`) in `inspect()` → `LocalDaemon::call("session/getSummary", ...)`.
4. **`src/pi_config/project_insights.rs`**: route local `inspect_sessions` → `LocalDaemon::call("session/list", json!({ "cwd": workspace, "limit": MAX_INSPECTED_SESSIONS, "includeStats": true, "profile": "interactive" }))`.
5. **`src/pi.rs`**:
   - Update `spawn_pi`: for local workspaces, resolve `agent_dir` from `installation.launch`, collect `extensions` (`bridge_extension()` + plugin extensions), detect `is_sidecar` (`--no-session`), call `local_daemon::open_new_session` (when `session.is_none()`) or `local_daemon::attach_session` (when `session.is_some()`), returning `(JsonlProcess::local_daemon(handle), receiver)`.
   - Update `rename_session`: for local sessions, call `LocalDaemon::call("session/setName", ...)`.
6. **`src/chat.rs`, `src/hub.rs`, `src/settings_ui/{components.rs,tabs/projects.rs}`**:
   - In `ChatView`: when connected via `JsonlProcess::local_daemon`, skip sending per-tab `initialize`/`initialized`, hydrate `running` & pending approvals from attach snapshot + `get_state`/`get_messages`, inject `sessionId` automatically in `DaemonSessionHandle::send_line`, and in `finish_fork(data, cx)` detect returned `sessionId` and call `handle.switch_session(new_sid, epoch, seq)` + update `self.session_file = Some(format_daemon_locator(&agent_dir, &new_sid))` before `reload_transcript`.
   - In `HubView`: replace `is_sqlite_locator` checks with `is_daemon_locator` (which also recognizes legacy `sqlite://`), and simplify `delete_session` to unsubscribe open tab + call `sessions::delete_session`.
   - Delete `pi-code/src/sessions_sqlite.rs` and remove `mod sessions_sqlite;` from `src/main.rs`.
   - Update existing unit tests in `sessions.rs`, `session_search.rs`, `session_links.rs`, `project_insights.rs`, `chat.rs`, `pi.rs`, and `jsonrpc.rs` (replace `live_pi_jsonrpc_handshake_and_round_trip` or update it to test via `daemon.sock`).

- [ ] **Step 4: Run full `pi-code` verification, grep cleanliness check, and live E2E test**

Run:
```bash
! rg -n "sessions_sqlite|parse_sqlite_locator|sqlite_session_locator" /path/to/workspace/pi-code/src && \
cargo test --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-gpui-host && \
cargo test --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-code -- --test-threads=4 && \
PI_EXECUTABLE=/path/to/workspace/pi-rs/target/debug/pi cargo test --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-code live_daemon_sock_full_session_lifecycle_bridge_usage_fork_and_detach_reattach -- --ignored && \
cargo clippy --manifest-path /path/to/workspace/pi-code/Cargo.toml -p pi-gpui-host --all-targets -- -D warnings
```
Expected: Zero `sessions_sqlite` references, all `pi-gpui-host` + `pi-code` unit/integration tests PASS, live `daemon.sock` E2E PASS, 0 clippy warnings in `pi-gpui-host` and new `pi-code` modules.

- [ ] **Step 5: Commit Task 4**

```bash
git -C /path/to/workspace/pi-code add -A
git -C /path/to/workspace/pi-code commit -m "feat(rpc): cut pi-code local sessions and metadata over to multiplexed daemon.sock"
```
