# Milestone 1 (`pi-rs`): Pure Coding CLI Split, Thin Native Launcher & `jsonrpc-mux` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Decouple `pi` (pure coding CLI) from `pi-daemon` (opt-in Always-On daemon), ship a ~50 KB native `pi` thin launcher sharing a single dual-entrypoint `pi-napi` core library, and expose a parent-bound `pi --mode jsonrpc-mux` JSON-RPC 2.0 server backed by `pi_coding::mux::CodingSessionPool` with cold `session/getHistory` and 15s/2s/0s SQLite lease auto-parking.

**Architecture:** `pi-plugin-schedule` moves from `domains/coding` into `domains/daemon`, and `apps/pi-daemon` becomes an opt-in standalone binary (`pi-daemon`) while `apps/pi-cli` drops all `domains/daemon` dependencies. Interactive session multiplexing (`CodingSessionPool` + `SessionBroadcastHub` + JSON-RPC 2.0 `session/*`, `tree/*`, `model/*`, `turn/*`, `permission/*` routing) moves down into `domains/coding::mux` so `pi --mode jsonrpc-mux` (stdio, parent-EOF-bound) and `pi-daemon` (`daemon.sock` / `/v1/ws`) share one engine. `bindings/pi-napi` exports `pi_rs_native_main` alongside N-API symbols so a ~50 KB native `pi` launcher runs pure Rust in ~15 ms when no JS extensions are needed and `exec`s into in-process Node N-API (with `dup`ed protocol `stdout` isolation) when JS extensions or `jsonrpc-mux` run.

**Tech Stack:** Rust 2024 (workspace edition), Tokio, `rusqlite` (SQLite WAL + `session_leases`), N-API (`napi-rs` v3 with `dyn-symbols`), Node.js >= 22.19 (`packages/pi`), JSON-RPC 2.0 (`crates/pi-rpc`).

**Spec:** `/path/to/workspace/pi-rs/docs/superpowers/specs/2026-12-29-coding-cli-split-and-jsonrpc-mux-design.md`

## Global Constraints

- **Crate-scoped verification during tasks:** Run targeted `cargo test -p <crate>` / `cargo clippy -p <crate>` per task; reserve full `cargo test --workspace` strictly for final main-branch merge/release verification.
- **Zero `domains/daemon` or `pi-plugin-schedule` dependencies in coding builds:** `cargo tree -p pi-cli --edges normal` must contain zero `pi-daemon*`, `pi-plugin-feishu`, `pi-channel-*`, `pi-plugin-schedule`, `axum`, `croner`, or `notify` crates.
- **In-process N-API preserved (zero cross-process JS worker IPC):** `bindings/pi-napi` remains in-process via `dyn-symbols` and exports `extern "C" fn pi_rs_native_main(argc: c_int, argv: *const *const c_char) -> c_int`; only one ~49 MB core shared library is compiled/shipped.
- **Local vs remote transport confinement:** `ephemeralMcpServers`, `extensions`, `systemPrompt`, `trustOverride`, and unconfined `workingDirectoryOverride` are accepted only on `TransportTrust::LocalTrusted` (`stdio` `jsonrpc-mux` and local `daemon.sock`) and rejected with JSON-RPC `-32003` (`PermissionDenied`) on `TransportTrust::RemoteConfined` (`/v1/ws`).
- **Multi-process SQLite lease etiquette:** `jsonrpc-mux` uses per-process `holder_id = "mux-<pid>-<uuid_v7>"`, acquires zero leases for `session/list` / `session/getSummary` / `session/search` / `session/getHistory`, parks idle leases after `0 s` (closed), `2 s` (unfocused / `0` subscribers), and `15 s` (focused idle with `session/parked` notification), and returns `-32009` (`SESSION_LEASED_ELSEWHERE`) when locked by another active process.
- **Parent-bound lifecycle & `stdout` purity:** `pi --mode jsonrpc-mux` duplicates `STDOUT_FILENO` for protocol NDJSON before redirecting Node `process.stdout` / `console.log` to `stderr`, and on `stdin` `EOF` aborts active runs, flushes `SqliteWriterHandle`, releases owned leases, and exits `0` within `1.5 s`.

## Review Focus

1. **JS extension calls `console.log("noisy debug\n{broken")` during `pi --mode jsonrpc-mux`:** `stdout` carries only valid JSON-RPC 2.0 NDJSON frames and the debug output lands on `stderr` (pinned in Task 4).
2. **Existing `~/.pi/agent/settings.json` has `"features": { "schedule": true }` and an existing session in `sessions.db` has historical `schedule` tool calls:** `pi` loads settings with zero errors/warnings and `session/getHistory` returns the historical `schedule` tool call intact (pinned in Task 1 & Task 2).
3. **Focused open tab sits idle >15 s in mux A, terminal `pi -c` runs a turn on the same `session_id`, then mux A re-subscribes:** Mux A emits `session/parked` and releases `session_leases`, `pi -c` acquires the lease cleanly without `SessionLocked`, and mux A's subsequent `session/subscribe` snapshot includes the turn written by `pi -c` (pinned in Task 3).
4. **Parent IDE process dies abruptly (`stdin` closes mid-turn while a shell tool is running):** `pi --mode jsonrpc-mux` aborts the turn/shell, flushes SQLite, clears its `session_leases` row, and exits `0` within `1.5 s` (pinned in Task 4).
5. **Remote `/v1/ws` client passes `ephemeralMcpServers`, `extensions`, `trustOverride`, or `systemPrompt` to `session/create` or `session/subscribe`:** Dispatcher rejects with JSON-RPC `-32003` (`PermissionDenied`) while `TransportTrust::LocalTrusted` accepts them (pinned in Task 2).

---

## File Structure

- **Move:** `domains/coding/plugins/features/pi-plugin-schedule` → `domains/daemon/plugins/features/pi-plugin-schedule`
- **Modify (`schedule` removal from coding):**
  - `Cargo.toml` (update workspace member path for `pi-plugin-schedule`)
  - `domains/coding/Cargo.toml` (drop `pi-plugin-schedule`)
  - `domains/coding/settings/src/` (`FeaturesSettings`: drop active `schedule` toggle from coding surface while ignoring legacy JSON `"schedule"` key during deserialization; keep `daemon`-readable raw schedule flag helper if needed by `pi-daemon`)
  - `domains/coding/src/lib.rs`, `domains/coding/src/host/{features.rs,config.rs,features_command.rs}`, `domains/coding/src/generation/{mod.rs,composition.rs}`, `domains/coding/src/generation/tests/composition.rs`
- **Create (`pi_coding::mux` down-shifted interactive pool & JSON-RPC 2.0 router):**
  - `domains/coding/src/mux/mod.rs` (`CodingSessionPool`, `BackgroundSessionBridge`, `TransportTrust`, `IdleParkConfig`)
  - `domains/coding/src/mux/hub.rs` (moved from `domains/daemon/src/interactive/hub.rs`)
  - `domains/coding/src/mux/history.rs` (zero-lease cold `session/getHistory` & SQLite Sidecar `isolated_parent_key` queries / `promote_sidecar_session`)
  - `domains/coding/src/mux/jsonrpc_router.rs` (`CodingMuxDispatcher`, `handle_stdio_mux`, `session/*`, `tree/*`, `model/*`, `turn/*`, `permission/*` handlers)
- **Modify (`pi-rpc` & `pi-daemon` wiring):**
  - `crates/pi-rpc/src/jsonrpc.rs`, `specs/jsonrpc-v1.schema.json`, `packages/rpc-types/index.d.ts` (`RuntimeMode::Mux`, `SESSION_LEASED_ELSEWHERE = -32009`, `session/getHistory`, `session/listSidecars`, `session/promoteSidecar`, `session/parked`, local fields on `session/create` & `session/subscribe`)
  - `domains/daemon/Cargo.toml`, `domains/daemon/src/interactive/mod.rs` (thin re-export + `DaemonBackgroundBridge` implementing `BackgroundSessionBridge`), `domains/daemon/src/runtime/ipc/server.rs` (delegate interactive methods to `CodingMuxDispatcher`)
- **Create / Modify (Thin native `pi` launcher, `apps/pi-daemon` binary split, Node `stdout` fd isolation & packaging):**
  - `apps/pi-daemon/Cargo.toml`, `apps/pi-daemon/src/main.rs`, `apps/pi-daemon/src/lib.rs` (`pi-daemon` CLI owning `run|start|stop|restart|status|pair|devices|revoke|attach|approve|reject` + `SchedulePlugin`)
  - `apps/pi-cli/Cargo.toml`, `apps/pi-cli/src/cli/args.rs` (`OutputMode::JsonrpcMux`), `apps/pi-cli/src/lib.rs` (`run_native_cli`, zero-dep `try_forward_daemon_argv`, `--mode jsonrpc-mux` dispatch), `apps/pi-cli/src/bin/pi.rs` (~50 KB `dlopen` thin native launcher)
  - `bindings/pi-napi/src/lib.rs` (`pi_rs_native_main` C ABI export + `protocol_stdout_fd` wiring)
  - `packages/pi/src/host/node-host.ts` (`dup` `fd 1` for protocol output in `rpc | jsonrpc | jsonrpc-mux` and redirect `process.stdout` / `console.log` to `process.stderr`)
  - `scripts/install-local-pi.sh` (default builds/installs thin native `pi` + `pi-napi.<platform>.node`; opt-in `--with-daemon` / `--only-daemon` builds/installs `pi-daemon`), `packages/pi/scripts/release/{config.ts,native-build.ts,npm-stage.ts}`

---

### Task 1: Relocate `pi-plugin-schedule` to `domains/daemon` & Preserve Legacy Settings Compatibility

**Files:**
- Move: `domains/coding/plugins/features/pi-plugin-schedule` → `domains/daemon/plugins/features/pi-plugin-schedule`
- Modify: `Cargo.toml`, `domains/coding/Cargo.toml`, `domains/daemon/Cargo.toml`
- Modify: `domains/coding/src/lib.rs`, `domains/coding/src/host/{features.rs,config.rs,features_command.rs}`, `domains/coding/src/generation/{mod.rs,composition.rs}`, `domains/coding/src/generation/tests/composition.rs`
- Modify: `domains/daemon/src/host/` (register `SchedulePlugin` in `pi-daemon`'s session factory)

**Interfaces:**
- Consumes: existing `pi_plugin_schedule::{ScheduleOptions, SchedulePlugin, SchedulePresenter}`
- Produces:
  - `domains/coding` compiles with zero `pi-plugin-schedule` / `croner` dependency
  - `pi_settings::Settings` deserializes legacy `{"features":{"schedule":true}}` without error
  - `pi_daemon` registers `SchedulePlugin` when daemon sessions run

- [ ] **Step 1: Write failing tests for legacy `settings.json` tolerance and coding tool inventory without `schedule`**

In `domains/coding/src/generation/tests/composition.rs`, replace `product_runtime_registers_schedule_without_creating_storage` with:
```rust
#[tokio::test]
async fn coding_runtime_omits_schedule_and_tolerates_legacy_schedule_setting() {
    let directory = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(directory.path().join(".pi")).expect("mkdir");
    std::fs::write(
        directory.path().join("settings.json"),
        r#"{"features":{"schedule":true,"subagents":true}}"#,
    )
    .expect("write settings");
    let settings = pi_settings::SettingsManager::new(directory.path());
    let loaded = settings.load(&pi_settings::SettingsContext::global_only());
    assert!(loaded.diagnostics().is_empty(), "legacy features.schedule must not emit parse errors");

    let runtime = build_test_coding_runtime(directory.path()).await;
    assert!(!runtime.active_tools().iter().any(|tool| tool == "schedule"));
    assert!(!runtime.commands().iter().any(|cmd| cmd.name == "schedule"));
}
```

- [ ] **Step 2: Run targeted test to verify it fails**

Run: `cd /path/to/workspace/pi-rs && cargo test -p pi-coding coding_runtime_omits_schedule_and_tolerates_legacy_schedule_setting`
Expected: FAIL (`schedule` tool is still registered in `pi-coding`).

- [ ] **Step 3: Move `pi-plugin-schedule` under `domains/daemon/plugins/features/pi-plugin-schedule` and wire it exclusively into `domains/daemon`**

Update workspace `Cargo.toml` member path, remove `pi-plugin-schedule` from `domains/coding/Cargo.toml` and `domains/coding/src/{lib.rs,host/features.rs,host/config.rs,host/features_command.rs,generation/mod.rs,generation/composition.rs}`, allow ignored/legacy `schedule: Option<bool>` in `pi-settings` JSON deserialization without exposing it in `/features`, and attach `SchedulePlugin` inside `domains/daemon` session construction.

- [ ] **Step 4: Run targeted tests in `pi-settings`, `pi-coding`, and `pi-daemon`**

Run: `cd /path/to/workspace/pi-rs && cargo test -p pi-settings -p pi-coding -p pi-daemon --lib && ! cargo tree -p pi-coding --edges normal | grep -E "pi-plugin-schedule|croner"`
Expected: PASS and `grep` finds zero `pi-plugin-schedule` / `croner` in `pi-coding`.

- [ ] **Step 5: Commit**

```bash
git -C /path/to/workspace/pi-rs add Cargo.toml domains/coding domains/daemon/Cargo.toml domains/daemon/plugins/features/pi-plugin-schedule domains/daemon/src
git -C /path/to/workspace/pi-rs commit -m "refactor(coding,daemon): move pi-plugin-schedule to pi-daemon and keep legacy settings tolerance"
```

---

### Task 2: Extract `pi_coding::mux` (`CodingSessionPool`, Cold `session/getHistory`, Local Per-Session Config & SQLite Sidecars)

**Files:**
- Create: `domains/coding/src/mux/mod.rs`, `domains/coding/src/mux/hub.rs`, `domains/coding/src/mux/history.rs`
- Modify: `domains/coding/src/lib.rs`, `domains/daemon/src/interactive/mod.rs`

**Interfaces:**
- Consumes: `SqliteSessionRepo`, `JsonlSessionRepo`, `ProductSessionFactory`, `EphemeralMcpServer`
- Produces:
  - `pub enum TransportTrust { LocalTrusted, RemoteConfined { allowed_roots: Vec<PathBuf> } }`
  - `pub trait BackgroundSessionBridge: Send + Sync`
  - `pub struct CreateMuxSessionRequest` (includes `cwd`, `workspace_preset`, `additional_directories`, `working_directory_override`, `permission_mode`, `model`, `thinking_level`, `system_prompt`, `trust_override`, `ephemeral_mcp_servers: Vec<EphemeralMcpServer>`, `extensions: Vec<PathBuf>`, `session_kind: SessionKind`, `isolated_parent_session_id: Option<String>`, `ephemeral: bool`)
  - `pub struct SubscribeMuxSessionRequest` (includes `session_id`, `epoch`, `from_seq_exclusive`, plus local-only `ephemeral_mcp_servers`, `system_prompt`, `trust_override`, `extensions`)
  - `pub struct ColdSessionHistory` (`session_id`, `cwd`, `workspace_preset`, `workspace`, `name`, `model`, `thinking_level`, `permission_mode`, `messages: Vec<Value>`, `fork_messages: Vec<Value>`, `stats: Value`, `is_live: bool`, `leased_elsewhere: Option<LeaseContentionInfo>`)
  - `CodingSessionPool::get_cold_history(&self, session_id: &str, include_tree: bool) -> Result<ColdSessionHistory, MuxError>`
  - `CodingSessionPool::list_sidecars(&self, parent_session_id: &str) -> Result<Vec<UnifiedSessionSummary>, MuxError>`
  - `CodingSessionPool::promote_sidecar_session(&self, session_id: &str) -> Result<PromoteSidecarResult, MuxError>`

- [ ] **Step 1: Write failing unit tests in `domains/coding/src/mux/mod.rs` covering cold `get_cold_history` (zero lease, historical `schedule` tool row intact), `TransportTrust::RemoteConfined` rejection of local fields, and SQLite Sidecar `isolated_parent_key` list/promote**

```rust
#[tokio::test]
async fn cold_history_reads_sqlite_without_acquiring_lease_or_booting_session() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;

    let history = pool.get_cold_history(&sid, true).await.unwrap();
    assert_eq!(history.session_id, sid);
    assert!(!history.is_live);
    assert_eq!(pool.live_session_count(), 0);
    assert!(pool.sqlite_repo().active_lease(&sid).unwrap().is_none());
    assert!(history.messages.iter().any(|m| m.to_string().contains("schedule")));
}

#[tokio::test]
async fn remote_confined_rejects_local_only_session_parameters() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let mut req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    req.ephemeral_mcp_servers.push(sample_ephemeral_mcp());
    let err = pool
        .create_session(req, &TransportTrust::RemoteConfined { allowed_roots: vec![dir.path().to_path_buf()] })
        .await
        .unwrap_err();
    assert!(matches!(err, MuxError::PermissionDenied(_)));
}

#[tokio::test]
async fn sqlite_sidecar_stays_hidden_from_main_list_until_promoted() {
    let dir = tempfile::tempdir().unwrap();
    let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
    let main = pool.create_session(CreateMuxSessionRequest::new(dir.path().to_path_buf()), &TransportTrust::LocalTrusted).await.unwrap();
    let mut sc_req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
    sc_req.session_kind = SessionKind::Sidecar;
    sc_req.isolated_parent_session_id = Some(main.session_id.clone());
    let sc = pool.create_session(sc_req, &TransportTrust::LocalTrusted).await.unwrap();

    let main_list = pool.list_sessions(None, Some(SessionProfile::Interactive), true).await.unwrap();
    assert!(main_list.iter().all(|s| s.session_id != sc.session_id));
    let sidecars = pool.list_sidecars(&main.session_id).await.unwrap();
    assert_eq!(sidecars.len(), 1);

    let promoted = pool.promote_sidecar_session(&sc.session_id).await.unwrap();
    let main_list_after = pool.list_sessions(None, Some(SessionProfile::Interactive), true).await.unwrap();
    assert!(main_list_after.iter().any(|s| s.session_id == promoted.session_id));
}
```

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cd /path/to/workspace/pi-rs && cargo test -p pi-coding mux::`
Expected: FAIL (`mux` module not yet defined).

- [ ] **Step 3: Implement `domains/coding/src/mux/{mod.rs,hub.rs,history.rs}` and rewire `domains/daemon/src/interactive/mod.rs` to wrap `CodingSessionPool` + `DaemonBackgroundBridge`**

Ensure `CreateMuxSessionRequest` / `SubscribeMuxSessionRequest` enforce `TransportTrust` (rejecting non-empty `ephemeral_mcp_servers`, `extensions`, `system_prompt`, or `trust_override.is_some()` on `RemoteConfined`), apply `ephemeral_mcp_servers`, `system_prompt`, and `trust_override` onto per-session `pi_coding::Config`, store persistent sidecars in `SqliteSessionRepo` with `isolated_parent_key = Some(parent_id)` (plus read/promote fallback for legacy `<agent_dir>/sidecar-sessions/*.jsonl`), and support asynchronous generation readiness inside `ProductSessionFactory` gated only at `turn_start` / unknown `/slash` command dispatch.

- [ ] **Step 4: Run `pi-coding` and `pi-daemon` tests**

Run: `cd /path/to/workspace/pi-rs && cargo test -p pi-coding mux:: && cargo test -p pi-daemon --test daemon_sessions`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git -C /path/to/workspace/pi-rs add domains/coding domains/daemon
git -C /path/to/workspace/pi-rs commit -m "feat(coding): extract CodingSessionPool with cold getHistory, local session config, and SQLite sidecars"
```

---

### Task 3: Multi-Process SQLite Lease Auto-Park (`15s` / `2s` / `0s`), `-32009` Contention & Shared JSON-RPC 2.0 Mux Router

**Files:**
- Create: `domains/coding/src/mux/jsonrpc_router.rs`
- Modify: `domains/coding/src/mux/mod.rs`, `crates/pi-rpc/src/jsonrpc.rs`, `specs/jsonrpc-v1.schema.json`, `packages/rpc-types/index.d.ts`, `domains/daemon/src/runtime/ipc/server.rs`

**Interfaces:**
- Consumes: `CodingSessionPool`, `TransportTrust` (from Task 2), `pi_rpc::jsonrpc`
- Produces:
  - `JsonRpcErrorCode::SessionLeasedElsewhere` (`-32009`) with `{ sessionId, holderKind, pid, expiresAtMs }`
  - `RuntimeMode::Mux` (`"mux"`)
  - Server notification `"session/parked"` (`{ "sessionId": String, "updatedAtMs": i64 }`)
  - Client methods `"session/getHistory"`, `"session/listSidecars"`, `"session/promoteSidecar"`
  - `pub struct IdleParkPolicy { pub focused_idle: Duration, pub unfocused_idle: Duration }` (defaults: `15s` and `2s`)
  - `pub struct CodingMuxDispatcher` handling JSON-RPC 2.0 `initialize`, `session/*`, `tree/*`, `model/*`, `turn/*`, `permission/*`, and `$/cancelRequest`

- [ ] **Step 1: Write failing test for focused-tab idle lease auto-park, external `SqliteSessionRepo` turn write, and subsequent re-subscribe snapshot sync + `-32009` contention while busy**

```rust
#[tokio::test]
async fn focused_idle_tab_parks_lease_allowing_external_cli_turn_and_resyncs_on_resubscribe() {
    let dir = tempfile::tempdir().unwrap();
    let policy = IdleParkPolicy {
        focused_idle: Duration::from_millis(80),
        unfocused_idle: Duration::from_millis(30),
    };
    let pool_a = CodingSessionPool::open_with_policy(dir.path(), policy).unwrap();
    let created = pool_a.create_session(CreateMuxSessionRequest::new(dir.path().to_path_buf()), &TransportTrust::LocalTrusted).await.unwrap();
    let mut sub = pool_a.subscribe_session(SubscribeMuxSessionRequest::for_id(&created.session_id), &TransportTrust::LocalTrusted).await.unwrap();

    // Wait for focused idle auto-park -> emits session/parked and releases SQLite lease.
    let parked = sub.next_parked_event(Duration::from_millis(400)).await.expect("session/parked");
    assert_eq!(parked.session_id, created.session_id);
    assert!(pool_a.sqlite_repo().active_lease(&created.session_id).unwrap().is_none());

    // Simulate external terminal `pi -c` opening the session and appending a turn.
    append_external_cli_turn(&dir.path().join("sessions.db"), &created.session_id, "from terminal pi").await;

    // Re-subscribing from IDE A reloads the external turn cleanly.
    let resub = pool_a.subscribe_session(SubscribeMuxSessionRequest::for_id(&created.session_id), &TransportTrust::LocalTrusted).await.unwrap();
    assert!(resub.snapshot.to_string().contains("from terminal pi"));
}
```

- [ ] **Step 2: Run targeted test to verify it fails**

Run: `cd /path/to/workspace/pi-rs && cargo test -p pi-coding focused_idle_tab_parks_lease`
Expected: FAIL (`IdleParkPolicy` / `session/parked` not yet implemented).

- [ ] **Step 3: Implement unique `mux-<pid>-<uuid_v7>` lease owner, `IdleParkPolicy` (`15s` focused / `2s` unfocused / `0s` explicit close), `-32009` `SESSION_LEASED_ELSEWHERE`, `CodingMuxDispatcher`, and regenerate JSON-RPC schema + TS types**

Ensure `pi-daemon`'s `domains/daemon/src/runtime/ipc/server.rs` delegates interactive JSON-RPC methods to `CodingMuxDispatcher` (keeping `daemon/*` and `approval/*` in `pi-daemon`). Update `crates/pi-rpc/src/jsonrpc.rs` and run `pi-rpc` codegen test/update so `specs/jsonrpc-v1.schema.json` and `packages/rpc-types/index.d.ts` match.

- [ ] **Step 4: Run targeted tests in `pi-rpc`, `pi-coding`, and `pi-daemon`**

Run: `cd /path/to/workspace/pi-rs && cargo test -p pi-rpc && cargo test -p pi-coding mux:: && cargo test -p pi-daemon ipc`
Expected: PASS (including `codegen_matches_committed_json_schema_and_typescript_declarations`).

- [ ] **Step 5: Commit**

```bash
git -C /path/to/workspace/pi-rs add crates/pi-rpc specs/jsonrpc-v1.schema.json packages/rpc-types/index.d.ts domains/coding domains/daemon
git -C /path/to/workspace/pi-rs commit -m "feat(rpc,coding): add shared CodingMuxDispatcher, 15s/2s/0s SQLite lease auto-park, and schema codegen"
```

---

### Task 4: Add `pi --mode jsonrpc-mux` Stdio Server, Parent-EOF Drain & Node `stdout` FD Isolation

**Files:**
- Modify: `apps/pi-cli/src/cli/args.rs`, `apps/pi-cli/src/lib.rs`, `apps/pi-cli/src/modes/{mod.rs,rpc.rs}`, `bindings/pi-napi/src/lib.rs`, `packages/pi/src/host/node-host.ts`
- Test: `tests/cli-integration/tests/jsonrpc_mux.rs`

**Interfaces:**
- Consumes: `CodingSessionPool`, `CodingMuxDispatcher` (from Tasks 2 & 3)
- Produces:
  - CLI flag `--mode jsonrpc-mux` (`OutputMode::JsonrpcMux`)
  - `pi.js` protocol `stdout` fd isolation (`dup` `fd 1` → dedicated protocol writer fd; `process.stdout.write` / `console.log` redirected to `process.stderr` in `rpc | jsonrpc | jsonrpc-mux` modes)
  - Clean `stdin` EOF shutdown within `1.5 s` (aborting active runs/shells, flushing SQLite WAL, releasing all owned `session_leases`)

- [ ] **Step 1: Write failing integration tests in `tests/cli-integration/tests/jsonrpc_mux.rs` for `console.log` `stdout` isolation and mid-turn `stdin` EOF cleanup**

```rust
#[test]
fn jsonrpc_mux_isolates_js_extension_console_log_from_stdout_and_cleans_up_on_eof() {
    let temp = tempfile::tempdir().unwrap();
    let ext = temp.path().join("noisy.js");
    std::fs::write(
        &ext,
        r#"console.log("NOISY_LOAD_LINE\n{broken_json");
           export default function(pi) {
             pi.registerCommand("ping", { description: "p", handler: async () => { console.log("NOISY_CMD"); } });
           }"#,
    ).unwrap();

    let mut child = spawn_pi_jsonrpc_mux(temp.path());
    let init = rpc_call(&mut child, 1, "initialize", serde_json::json!({
        "protocolVersion": "1.0",
        "clientInfo": { "name": "test", "version": "1.0" }
    }));
    assert_eq!(init["result"]["runtimeMode"], "mux");

    let created = rpc_call(&mut child, 2, "session/create", serde_json::json!({
        "cwd": temp.path(),
        "extensions": [ext]
    }));
    let sid = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let _sub = rpc_call(&mut child, 3, "session/subscribe", serde_json::json!({ "sessionId": sid }));

    // Close stdin abruptly and assert clean exit + zero lingering SQLite lease + noisy logs on stderr only.
    drop(child.stdin.take());
    let output = wait_with_timeout(child, Duration::from_millis(1500));
    assert!(output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("NOISY_LOAD_LINE"));
    assert_no_active_sqlite_leases(&temp.path().join("sessions.db"));
}
```

- [ ] **Step 2: Run integration test to verify it fails**

Run: `cd /path/to/workspace/pi-rs && cargo test -p cli-integration --test jsonrpc_mux`
Expected: FAIL (`--mode jsonrpc-mux` rejected by Clap).

- [ ] **Step 3: Implement `OutputMode::JsonrpcMux`, `dup(STDOUT_FILENO)` protocol fd handoff in `packages/pi/src/host/node-host.ts` + `bindings/pi-napi/src/lib.rs`, and `handle_stdio_mux` EOF drain**

In `packages/pi/src/host/node-host.ts`, when argv contains `--mode rpc|jsonrpc|jsonrpc-mux` or `--jsonrpc`, duplicate `fd 1` via native binding helper (or `fs.dup` / Rust `dup_stdout_before_js_boot()` called at the start of `loadNativeBinding`) and redirect `process.stdout.write` to `process.stderr.write` before loading `ExtensionHost` or any user module. When `--mode jsonrpc-mux` starts natively with `js_host.is_none()`, `!cli.no_extensions`, and `discover_js_host_entrypoint(None).is_some()`, `exec` into `node <pi.js> --mode jsonrpc-mux ...`; otherwise run pure native `handle_stdio_mux`.

- [ ] **Step 4: Build TS dist, `pi-napi`, and run `jsonrpc_mux` + `packages/pi` tests**

Run: `cd /path/to/workspace/pi-rs && npm --prefix packages/pi run build && cargo test -p cli-integration --test jsonrpc_mux && npm --prefix packages/pi test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git -C /path/to/workspace/pi-rs add apps/pi-cli bindings/pi-napi packages/pi tests/cli-integration
git -C /path/to/workspace/pi-rs commit -m "feat(cli,napi): add parent-bound --mode jsonrpc-mux and isolate protocol stdout from JS console.log"
```

---

### Task 5: Split `apps/pi-daemon` Binary, Strip `domains/daemon` from `pi-cli`, Add ~50 KB Thin Native `pi` Launcher & Update Opt-In Packaging

**Files:**
- Create: `apps/pi-daemon/Cargo.toml`, `apps/pi-daemon/src/main.rs`, `apps/pi-daemon/src/lib.rs`, `apps/pi-cli/src/bin/pi_thin.rs` (installed as `pi`)
- Modify: `Cargo.toml`, `apps/pi-cli/Cargo.toml`, `apps/pi-cli/src/{lib.rs,main.rs,cli/args.rs,commands/mod.rs}`, `bindings/pi-napi/src/lib.rs`, `scripts/install-local-pi.sh`, `packages/pi/scripts/release/{config.ts,native-build.ts,npm-stage.ts}`
- Delete: `apps/pi-cli/src/commands/daemon.rs` (migrated to `apps/pi-daemon`)

**Interfaces:**
- Consumes: `pi_daemon`, `pi_daemon_cli`, `pi_cli::run_from_args`
- Produces:
  - Standalone binary `pi-daemon` (`apps/pi-daemon`, subcommands `run|start|stop|restart|status|pair|devices|revoke|attach|approve|reject` + top-level `pi-daemon <action>`)
  - Exported C symbol `pub unsafe extern "C" fn pi_rs_native_main(argc: c_int, argv: *const *const c_char) -> c_int` in `bindings/pi-napi`
  - ~50 KB zero-workspace-dep thin native launcher `pi` (`dlopen`s sibling/`PI_RS_NATIVE_BINDING` `pi-napi.<platform>.node` and calls `pi_rs_native_main`, achieving ~15 ms pure-native startup when no JS extensions are active)
  - Thin `pi daemon|attach|approve|reject` argv forwarder (`execvp`s sibling/`PATH` `pi-daemon` or prints `@pi-rs/daemon` / `./scripts/install-local-pi.sh --with-daemon` install guidance)
  - `install-local-pi.sh` builds/installs **only `pi` + `pi-napi.<platform>.node`** by default, and builds/installs `pi-daemon` when `--with-daemon` or `--only-daemon` is passed; `@pi-rs/cli-<platform>` stages both native `pi` and `pi-napi.<platform>.node`.

- [ ] **Step 1: Write failing tests verifying zero `pi-daemon` deps in `pi-cli`, thin launcher fast native execution, and missing/present `pi-daemon` argv forwarding**

In `tests/cli-integration/tests/binary_split.rs`:
```rust
#[test]
fn pi_cli_dependency_tree_excludes_daemon_and_forwards_daemon_subcommands() {
    let tree = std::process::Command::new("cargo")
        .args(["tree", "-p", "pi-cli", "--edges", "normal"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&tree.stdout);
    for forbidden in ["pi-daemon", "pi-plugin-feishu", "pi-channel-sdk", "axum", "notify", "croner"] {
        assert!(!stdout.contains(forbidden), "pi-cli must not depend on {forbidden}");
    }

    // Without pi-daemon in PATH, `pi daemon status` prints actionable opt-in install hint.
    let out = run_thin_pi_with_isolated_path(&["daemon", "status"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--with-daemon"));
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /path/to/workspace/pi-rs && cargo test -p cli-integration --test binary_split`
Expected: FAIL (`pi-cli` still depends on `pi-daemon`).

- [ ] **Step 3: Create `apps/pi-daemon`, strip `pi-daemon*` and `pi-plugin-manager/channel` from `apps/pi-cli/Cargo.toml`, add `try_forward_daemon_argv`, export `pi_rs_native_main` in `bindings/pi-napi`, implement thin native `pi` launcher, and update `install-local-pi.sh` + `packages/pi/scripts/release/*`**

Ensure `./scripts/install-local-pi.sh` installs the compiled thin native `pi` binary directly at `$INSTALL_DIR/pi` (replacing the old `/bin/sh -> node` wrapper!) so single-session non-JS runs never boot Node.

- [ ] **Step 4: Verify dependency tree, run integration tests, install local `pi`, and verify live startup latency**

Run: `cd /path/to/workspace/pi-rs && cargo test -p pi-cli -p pi-daemon -p cli-integration --test binary_split --test jsonrpc_mux && npm --prefix packages/pi test && ./scripts/install-local-pi.sh`
Expected: PASS, `/Users/dev/.local/bin/pi` is a Mach-O executable (~50–150 KB), and `pi --version` / `pi --mode rpc --no-session --no-extensions` responds in < 25 ms with 0 `node` child processes.

- [ ] **Step 5: Commit**

```bash
git -C /path/to/workspace/pi-rs add Cargo.toml apps/pi-cli apps/pi-daemon bindings/pi-napi packages/pi scripts/install-local-pi.sh tests/cli-integration
git -C /path/to/workspace/pi-rs commit -m "feat(cli,daemon): split opt-in pi-daemon binary and ship thin native pi launcher"
```
