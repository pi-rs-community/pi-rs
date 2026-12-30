# Pure Coding CLI Split, Thin Native Launcher & `jsonrpc-mux` Unified Architecture (`pi-rs` · `Pie` · `pi-code`)

**Date:** 2026-12-29  
**Status:** Ready for User Approval (Builder Check Completed)  
**Repositories Covered:**
- `pi-rs` (`domains/coding`, `domains/daemon`, `apps/pi-cli`, new `apps/pi-daemon`, `bindings/pi-napi`, `crates/pi-rpc`, `packages/pi`)
- `Pie` (`Packages/PieCore`, `PiCode`, `PiCodeIOS`)
- `pi-code` (`src/local_daemon.rs` → `src/local_mux.rs`, `src/sessions.rs`, `src/chat.rs`, `src/hub.rs`)

---

## 1. Intent & Why

Two concrete pain points motivated this design:

1. **`Pie` lost local session visibility after `pi-rs` migrated interactive sessions to SQLite (`~/.pi/agent/sessions.db`):**
   - `pi-rs` unified interactive session persistence onto `<agent_dir>/sessions.db` and retired `<agent_dir>/sessions/*.jsonl`.
   - `Pie` (`SessionIndex.swift`) still scans `<agent_dir>/sessions/*/*.jsonl` directly on disk and relies on `sessionFile` file paths for opening, local history fast-path decoding, renaming, deleting, and Sidecar promotion — causing every project in `Pie` to show "暂无会话" ("No sessions yet").
   - Meanwhile, `Pie`'s remote/iOS WebSocket transport (`RemoteProtocolModels.swift`) still speaks the retired `WsClientEnvelope` (`rpc-v2`) framing that `pi-rs` removed when unifying `/v1/ws` onto JSON-RPC 2.0.

2. **Local interactive coding should not depend on an Always-On background daemon (`pi-daemon`), nor pay per-tab Node + process spawn tax:**
   - `domains/daemon` currently weighs **~125,700 LOC (138 Rust files, ~92 MB of release `.rlib`s)** including HTTP/WS servers (`axum`), Feishu channels, cron scheduling, file watchers, and pairing/gateway stores. Compiling and shipping all of that inside the everyday coding CLI (`pi`) bloats builds and blurs product boundaries, while forcing `pi-code` (or `Pie`) to auto-start a persistent background `pi-daemon` couples local IDE coding to the Always-On daemon.
   - At the same time, `Pie`'s legacy "one `pi --mode rpc` child process per tab" model currently pays **~132 ms warm / ~310 ms cold** per process because `/Users/dev/.local/bin/pi` is a shell script that unconditionally boots `node pi.js` + `dlopen(58 MB pi-napi.node)` + synchronous resource discovery before reading `stdin`.

**Core Architectural Direction:**
Split `pi` (pure coding CLI) and `pi-daemon` (Always-On channels, schedules, and remote gateway) into separate binaries; keep 100% **in-process N-API performance** via a single core shared library + ~50 KB native thin launcher (`pi`); down-shift the SQLite-backed multi-session pool and JSON-RPC 2.0 session router into `domains/coding`; and expose a **parent-bound `pi --mode jsonrpc-mux` stdio server** consumed identically by **both `Pie` and `pi-code`**.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Physical binary, feature & packaging split (`pi` vs opt-in `pi-daemon`):**
   - `apps/pi-cli` (`pi`) and `domains/coding` drop all compile-time dependencies on `pi-daemon`, `pi-daemon-cli`, `pi-daemon-store`, `pi-plugin-feishu`, `pi-channel-sdk`, `pi-channel-kit`, `pi-plugin-schedule`, `axum`, `croner`, and `notify` (~125.7k+ LOC and ~92 MB of release `.rlib`s removed from coding builds).
   - **`schedule` becomes 100% `pi-daemon`-exclusive (User Decision):** `pi-plugin-schedule` moves out of `domains/coding` into `domains/daemon`; `/features`, `builtin_tool_presenters()`, and `Pie`'s Features Settings remove `Schedule` from the coding surface (while tolerating legacy `"features": { "schedule": ... }` keys in existing `settings.json` files and rendering historical `schedule` tool calls via the standard generic tool card presenter).
   - **`pi-daemon` is packaged and installed strictly opt-in (User Decision):** Default `install-local-pi.sh` and `@pi-rs/cli` build and install **only `pi`**. `pi-daemon` (`apps/pi-daemon`) is installed only when requested via `install-local-pi.sh --with-daemon`, standalone release archives (`pi-daemon-<ver>-<target>.tar.gz`), or a separate `@pi-rs/daemon` package.
   - **[Builder Call — CLI forwarder]:** `pi` retains a zero-dependency ~20-line argv forwarder: invoking `pi daemon|attach|approve|reject ...` `execvp`s `pi-daemon` from `<current_exe_dir>` or `PATH`, or prints an actionable install hint (`npm i -g @pi-rs/daemon` / `install-local-pi.sh --with-daemon`) if `pi-daemon` is not installed.
2. **Thin native `pi` launcher + single core shared library (zero IPC tax, zero duplicate 50 MB binaries):**
   - `bindings/pi-napi` (using N-API `dyn-symbols`) exports both N-API module registration and `extern "C" fn pi_native_main(...)`.
   - Installed `pi` is a ~50 KB native Mach-O/ELF/PE launcher that loads the core library directly:
     - **Pure native fast-path (~15 ms, 0 Node, ~20 MB RSS):** Used for single-session `pi` (TUI, `-p`, `--json`, `--acp`, `--mode rpc`, `--mode jsonrpc`) whenever `requires_javascript_host() == false`.
     - **In-process N-API path (0 cross-process IPC overhead):** Used when single-session `requires_javascript_host() == true` (`exec` into `node pi.js` loading the same shared library in-process), and by default for `pi --mode jsonrpc-mux` whenever `node` + `pi.js` are present (falling back cleanly to pure native mux when Node is absent or `--no-extensions` is passed).
3. **Down-shifted `CodingSessionPool` & parent-bound `pi --mode jsonrpc-mux` (`domains/coding`):**
   - Move `InteractiveSessionManager`, `SessionBroadcastHub`, and JSON-RPC 2.0 `session/*` · `tree/*` · `model/*` · `turn/*` · `permission/*` dispatch out of `domains/daemon` into `domains/coding` so `pi --mode jsonrpc-mux` (stdio) and `pi-daemon` (`daemon.sock` / `/v1/ws`) share one implementation.
   - Add cold read-only **`session/getHistory`** (reads `SqliteSessionRepo` WAL readers in 1–2 ms without instantiating a `Session`, MCP servers, skills, JS generation, or SQLite write lease).
   - Support session-scoped local parameters on `session/create` & `session/subscribe`: `ephemeralMcpServers`, `systemPrompt`, `trustOverride`, `workingDirectoryOverride`, and `extensions` (allowed on local `stdio` mux and local `daemon.sock`; rejected on remote `/v1/ws`).
   - Strict parent-bound lifecycle: when `stdin` hits `EOF`, `jsonrpc-mux` aborts in-flight turns/shells, flushes pending `SqliteWriterHandle` commits, releases all SQLite leases owned by this mux process, and exits (zero background daemon or orphan processes).
4. **Unified `Pie` (`PieCore` + `PiCode` + `PiCodeIOS`) cutover to JSON-RPC 2.0 & `jsonrpc-mux`:**
   - Frame-0 sidebar renders instantly from `Pie`'s local `SessionCatalogDatabase` cache, then refreshes via `session/list` over `Pie`'s single `pi --mode jsonrpc-mux` child process — restoring all `~/.pi/agent/sessions.db` sessions with zero SQLite schema coupling in Swift.
   - Historical sessions open in **cold read-only mode** via `session/getHistory` (0 Agent memory, 0 SQLite lease, 0 Browser MCP bridge port) and lazily hydrate via `session/subscribe` on first prompt send or live command.
   - Upgrade `PieCore`'s multiplexed JSON-RPC 2.0 client to drive **both** local `stdio` (`jsonrpc-mux`) and remote `WSS /v1/ws` (`pi-daemon`), restoring `PiCode` remote hosts and `PiCodeIOS` compatibility with `pi-rs` JSON-RPC 2.0.
5. **`pi-code` cutover from `daemon.sock` to `pi --mode jsonrpc-mux`:**
   - Replace `pi-code`'s local `UnixStream(daemon.sock)` + `pi daemon start` auto-starter with a single managed `pi --mode jsonrpc-mux` stdio child process per `agent_dir`, reusing `pi-code`'s existing JSON-RPC 2.0 multiplexer framing and normalizing legacy `daemon://` / `sqlite://` locators seamlessly.

### Non-Goals
- **Replacing N-API with an out-of-process IPC JS extension worker:** Explicitly rejected due to multi-MB `InvokeContextHookBatch` serialization/copy overhead and `Atomics.wait` latency jitter on 60 FPS TUI `uiSnapshot` synchronous queries.
- **Removing legacy single-session `pi --mode rpc` / `pi --mode jsonrpc`:** Third-party scripts, tests, and CLI integrations using single-session stdio RPC continue working unchanged.
- **Changing `pi-code` remote SSH machine hosting (`pi-gpui-host`):** Out of scope for this project; `pi-code` remote SSH hosts remain untouched.
- **Always-On background channel viewer in `pi-code`:** `pi-daemon` remains optional and independent; when `pi-daemon` *is* explicitly configured as a remote/local gateway host in `Pie`, `Pie`'s existing Remote Hosts / Background Takeover UI connects to it over `WSS /v1/ws`.

### Anti-Goals (Failure Conditions)
- **Any cross-IDE SQLite lease deadlock:** Opening a session in `pi-code`, closing/leaving it idle, and opening the same session in `Pie` (or terminal `pi -c`) must NOT fail with a stale 30-minute lease lock.
- **Orphan `pi` or `node` processes after quitting `Pie` or `pi-code`:** Force-quitting (`SIGKILL`) or normally closing `Pie` / `pi-code` must terminate its `jsonrpc-mux` child immediately upon pipe `EOF`.
- **Exposing local-only session parameters to `/v1/ws`:** Remote WebSocket clients must never be able to inject `extensions`, `ephemeralMcpServers`, `trustOverride`, or arbitrary `workingDirectoryOverride` outside `allowed_roots`.
- **Shipping two full 50+ MB Rust binaries for `pi`:** The native `pi` binary and Node N-API host must share a single compiled Rust core library rather than duplicating 50+ MB of machine code.

---

## 3. Constraints

1. **In-process N-API ABI constraint (`dyn-symbols`):**
   - `bindings/pi-napi` already compiles with `napi = { features = ["napi4", "dyn-symbols", "tokio_rt"] }`. On macOS/Linux/Windows, `napi_*` symbols are resolved dynamically only when N-API functions execute. Therefore, exporting a pure C entrypoint (`pi_native_main`) from the same shared library (`libpi_napi.dylib` / `.so` / `.dll`, aliased or symlinked alongside `pi-napi.<platform>.node`) allows the thin native `pi` executable to call `pi_native_main` directly without `libnode` loaded in memory.
2. **Multi-process SQLite WAL & lease concurrency (`~/.pi/agent/sessions.db`):**
   - Under `jsonrpc-mux`, `Pie`, `pi-code`, terminal `pi`, and optional `pi-daemon` are separate OS processes sharing `<agent_dir>/sessions.db`.
   - `SqliteSessionRepo` already uses WAL mode with 1 group-commit writer connection + 4 read-only reader connections per process (`busy_timeout` enabled), and enforces single-writer ownership *per `session_id`* via the `session_leases` table (`holder_kind`, `holder_id`, `pid`, `expires_at_ms`).
   - Every `jsonrpc-mux` instance MUST generate a unique `holder_id` (`mux-<pid>-<uuid_v7>`) rather than a static string, acquire leases **only** for actively subscribed writable sessions, and release leases promptly when a session has `0` subscribers and no running turn.
3. **`stdout` purity in `jsonrpc-mux`:**
   - Because `jsonrpc-mux` communicates over `stdin`/`stdout` NDJSON, nothing in `pi` or user JS extensions (`console.log` inside Node) may corrupt `stdout` framing. In `--mode jsonrpc-mux` (and `--mode jsonrpc` / `rpc`), Node's `process.stdout.write` during extension execution must redirect/route non-protocol `console.log` output to `process.stderr` while dedicating a dup'd raw file descriptor (`dup(STDOUT_FILENO)`) exclusively to the Rust `RpcConnection` writer! *(Critical constraint when hosting Node N-API over stdio.)*
4. **Non-Pi third-party harnesses in `Pie`:**
   - `Pie` (`AgentRuntimeFactory`) supports non-Pi harnesses via `AgentRuntime`. Keep `AgentRuntime` intact so non-Pi harnesses continue using their existing per-process adapters while `.pi` uses `MuxPiRPCClient`.

---

## 4. Approaches Considered

### Route 1 (Selected): Down-shifted `CodingSessionPool` + Single-Process `pi --mode jsonrpc-mux` (with Cold `session/getHistory`) for Both `Pie` and `pi-code`
- **Summary:** Move the SQLite multi-session pool and JSON-RPC 2.0 router into `domains/coding`; split `pi` and `pi-daemon` binaries; ship thin native `pi` + shared core library; both `Pie` and `pi-code` spawn 1 parent-bound `pi --mode jsonrpc-mux` child over stdio and use `session/list`, cold `session/getHistory`, and lazy `session/subscribe` without touching `sessions.db` directly.
- **Trade-offs:**
  - *Pros:* Zero GUI coupling to `sessions.db` SQLite schema across both `Pie` and `pi-code`; 0 ms Frame-0 sidebar in `Pie` (via `SessionCatalogDatabase`); 1–2 ms zero-Agent cold history viewing; 0 ms new session creation; 100% in-process N-API speed; zero background daemon required for coding; `PieCore` unifies local and remote `/v1/ws` JSON-RPC 2.0.
  - *Cons:* If `pi` is completely uninstalled from the machine, `Pie` shows cached sidebar titles from `SessionCatalogDatabase` but cannot load cold transcripts until `pi` is installed.

### Route 2 (Rejected): `jsonrpc-mux` for Writes/Live Turns + Direct Read-Only SQLite (`sessions.db`) Reader in Swift (`Pie`)
- **Trade-offs:** Allows reading cold transcripts even when `pi` binary is missing and avoids waiting ~60 ms for mux startup on cold uncached launch, **but** duplicates `sessions.db` schema and `session_entries.payload_json` decoding in Swift (and would still differ from `pi-code`), recreating the exact storage-coupling fragility that broke `Pie`'s sidebar.

### Route 3 (Rejected): Keep Per-Session Child Processes (`pi --mode jsonrpc`) + 1 Pre-Warmed Standby Process + Direct SQLite Access
- **Trade-offs:** Simpler in `pi-rs` (no `InteractiveSessionManager` extraction), **but** running 3–4 concurrent sessions + Sidecars with JS extensions still spawns 3–4 separate Node+Rust V8 heaps (~300+ MB), and forces `Pie`/`pi-code` to implement direct SQLite mutations for cold rename/delete that risk colliding with `session_leases`.

---

## 5. Detailed Architecture

```mermaid
flowchart TB
    subgraph Clients["Desktop & Mobile Clients"]
        Pie["Pie (macOS)\nSessionCatalogDatabase (Frame 0)\n+ PieCore JsonRpcMultiplexClient"]
        PiCode["pi-code (GPUI)\nLocalMux (stdio JSON-RPC 2.0)"]
        Term["Terminal User\n`pi` / `pi -p`"]
        IOS["Pie iOS / Remote Mac\nWSS /v1/ws (JSON-RPC 2.0)"]
    end

    subgraph CodingBin["Pure Coding CLI (`pi` thin launcher + `libpi_napi`)"]
        Launcher["`pi` (~50 KB native bin)\nChecks `requires_javascript_host()`"]
        NativeRun["Pure Native Entry\n(0 Node, ~15 ms)"]
        MuxHost["`pi --mode jsonrpc-mux`\n(In-process N-API when Node present,\ndup'd stdout protocol fd, exits on stdin EOF)"]
        Pool["`pi_coding::mux::CodingSessionPool`\n+ JSON-RPC 2.0 Session Router\n+ Cold `session/getHistory`"]
    end

    subgraph DaemonBin["Standalone Daemon CLI (`pi-daemon`)"]
        Daemon["`pi-daemon`\nFeishu · Webhooks · Cron Schedule\n`daemon.sock` + `WSS /v1/ws`"]
        DaemonPool["Reuses `pi_coding::mux::CodingSessionPool`\n+ `BackgroundSessionBridge`"]
    end

    DB[("~/.pi/agent/sessions.db\n(SQLite WAL + per-session leases)\n+ sidecar-sessions/")]

    Term --> Launcher
    Launcher -- "No JS ext (single session)" --> NativeRun
    Pie -- "1 stdio child (EOF-bound)" --> MuxHost
    PiCode -- "1 stdio child (EOF-bound)" --> MuxHost
    MuxHost --> Pool
    IOS -- "WSS /v1/ws" --> Daemon
    Daemon --> DaemonPool
    NativeRun --> DB
    Pool --> DB
    DaemonPool --> DB
```

---

### 5.1 `pi-rs` Part 1: Physical Binary, `schedule` & Opt-In Packaging Split (`pi` vs `pi-daemon`)

1. **Dependency & `schedule` Decoupling:**
   - **Move `pi-plugin-schedule` to `domains/daemon` (User Decision):** Relocate `domains/coding/plugins/features/pi-plugin-schedule` → `domains/daemon/plugins/features/pi-plugin-schedule`.
     - Remove `pi-plugin-schedule` from `domains/coding/Cargo.toml`, remove `Schedule` from `domains/coding`'s `/features` command (`features_command.rs`) and `pi_coding::builtin_tool_presenters()`, and remove `FeatureKey.schedule` from `Pie`'s `PiFeaturesService.swift` / `FeaturesSettingsView.swift` (and `pi-code`'s coding feature toggles if exposed).
     - **[Builder Call — Backward Compatibility]:** Keep `pi-settings` tolerant of legacy `"features": { "schedule": true/false }` keys in existing `~/.pi/agent/settings.json` files (ignored without parse warnings/errors for coding; still read by `pi-daemon`), and let historical `schedule` tool rows in saved transcripts render cleanly through the generic tool presenter.
   - **`apps/pi-cli/Cargo.toml`:** Remove `pi-daemon`, `pi-daemon-cli`, and `pi-plugin-manager`'s `"channel"` feature.
2. **New `apps/pi-daemon` Binary Crate (`[[bin]] name = "pi-daemon"`) & Opt-In Distribution (User Decision):**
   - Owns subcommands: `run`, `start`, `stop`, `restart`, `status`, `pair`, `devices`, `revoke`, `attach`, `approve`, `reject` (migrated from `apps/pi-cli/src/commands/daemon.rs` and `domains/daemon/cli`), plus `SchedulePlugin` registration and `Scheduler` execution.
   - **Opt-In Local Build & Release Packaging:**
     - `./scripts/install-local-pi.sh` builds and installs **only `pi`** by default (cutting local coding build times immediately); passing `--with-daemon` (or `--only-daemon`) additionally builds and installs `pi-daemon` into `INSTALL_DIR`.
     - Published separately as `@pi-rs/daemon` (`@pi-rs/daemon-<platform>`) on npm and `pi-daemon-<version>-<target>.tar.gz` / `.zip` on GitHub Releases.
3. **Thin Zero-Dependency CLI Forwarder in `pi` ([Builder Call]):**
   - Before Clap parses full arguments, if the first subcommand token is `"daemon" | "attach" | "approve" | "reject"`, `pi` looks up `pi-daemon` (`<current_exe_dir>/pi-daemon`, then `PATH`) and `execvp`s `pi-daemon <subcommand> <args...>`.
   - If `pi-daemon` is not installed, exits with code 1 and prints: `"pi-daemon is not installed. Install @pi-rs/daemon (or run ./scripts/install-local-pi.sh --with-daemon) to use background daemon, schedule, attach, and remote gateway commands."`

---

### 5.2 `pi-rs` Part 2: Single Core Shared Library + Thin Native `pi` Launcher + Stdout FD Isolation

1. **Dual-Entrypoint Core Library (`bindings/pi-napi`):**
   - Because `bindings/pi-napi` now links `pi-cli` *without* `pi-daemon` or `pi-plugin-schedule` (~49 MB instead of 58 MB) and uses N-API `dyn-symbols`, export a C ABI entrypoint from `bindings/pi-napi/src/lib.rs`:
     ```rust
     /// Entrypoint invoked directly by the thin native `pi` binary when Node is not booted.
     #[unsafe(no_mangle)]
     pub extern "C" fn pi_rs_native_main(argc: std::ffi::c_int, argv: *const *const std::ffi::c_char) -> std::ffi::c_int
     ```
   - `pi` `dlopen`s `pi-napi.<platform>.node` directly from `<exe_dir>` / adjacent platform package directory / `PI_RS_NATIVE_BINDING` — **1 core library file on disk, zero duplicate 50 MB Rust binaries**.
2. **Thin Native `pi` Executable (`apps/pi-launcher` or `apps/pi-cli/src/bin/pi.rs`, ~50 KB) & Distribution ([Builder Call]):**
   - Minimal native binary (`libc` / `windows-sys` only, zero workspace crate dependencies) that resolves `pi-napi.<platform>.node`, `dlopen`s it, and calls `pi_rs_native_main`.
   - **Distribution across npm (`--ignore-scripts` safe), `install-local-pi.sh`, and GitHub Releases:**
     - **`install-local-pi.sh` & GitHub Release archives (`pi-<version>-<target>.tar.gz` / `.zip`):** Bundle the ~50 KB native `pi` binary alongside `pi-napi.<platform>.node` and `dist/bin/pi.js`; `pi` on `PATH` is directly the native launcher.
     - **`npm install -g @pi-rs/cli` (preserving `--ignore-scripts`, zero `postinstall` scripts):** Platform package `@pi-rs/cli-<platform>` ships **both** the native `pi` (`pi.exe`) launcher and `pi-napi.<platform>.node`. Root `@pi-rs/cli` keeps `"bin": { "pi": "dist/bin/pi.js" }` for npm's OS-agnostic global shim, while `Pie` (`HarnessDiscoveryService`) and `pi-code` (`pi::Installation`) inspect an npm shim installation and automatically prefer the sibling `@pi-rs/cli-<platform>/pi` native binary when present!
   - **Startup flow inside `pi_rs_native_main`:**
     - **Single-session modes** (TUI, `-p`, `--json`, `--acp`, `--mode rpc`, `--mode jsonrpc`):
       - Evaluates `requires_javascript_host()` in ~1–2 ms.
       - If `false` → runs completely in-process in native Rust (**0 Node, ~15 ms startup**).
       - If `true` → `exec`s `node <pi.js>` with `PI_RS_JS_HOST_EXEC=1`, which `process.dlopen`s the exact same `pi-napi.<platform>.node` in-process.
     - **Multiplexed mode (`--mode jsonrpc-mux`):**
       - If `!cli.no_extensions` and `js_host.is_none()` and `node` + `pi.js` are discoverable → immediately `exec`s `node <pi.js> --mode jsonrpc-mux ...` once at mux startup so all future sessions across any workspace in that IDE session have full in-process N-API `JsPluginHost` capability (`capabilities.jsPluginHost = true`).
       - If `--no-extensions` or `node` is not installed on the user's machine → runs `jsonrpc-mux` in pure native Rust (`capabilities.jsPluginHost = false`), gracefully omitting JS extensions while 100% of native coding features work!
3. **Protocol `stdout` Isolation When Running Inside Node (`--mode rpc | jsonrpc | jsonrpc-mux`) ([Builder Call]):**
   - At the very top of `pi.js` when `--mode` is `rpc`, `jsonrpc`, or `jsonrpc-mux` (before importing any user JS extension), `pi.js` duplicates `STDOUT_FILENO` (`fd 1`) to a dedicated protocol file descriptor passed into `runPi`, and redirects `process.stdout.write` / `console.log` to `process.stderr`.
   - Rust's `RpcConnection` writes NDJSON frames exclusively to the dedicated protocol fd, guaranteeing that `console.log(...)` calls inside third-party JS extensions never corrupt JSON-RPC framing.

---

### 5.3 `pi-rs` Part 3: `pi_coding::mux` (`CodingSessionPool` & `--mode jsonrpc-mux`)

Extract `domains/daemon/src/interactive/` and the interactive session JSON-RPC 2.0 handlers from `domains/daemon/src/runtime/ipc/server.rs` into `domains/coding/src/mux/`:

1. **Clean Separation via Optional `BackgroundSessionBridge` Trait:**
   - `CodingSessionPool` owns `SqliteSessionRepo`, legacy `JsonlSessionRepo` fallback, `<agent_dir>/sidecar-sessions` (with read fallback to `<agent_dir>/daemon/sidecar-sessions`), and `HashMap<String, Arc<InteractiveSessionEntry>>`.
   - Define a small trait `BackgroundSessionBridge: Send + Sync` (listing background channel sessions, streaming background events, releasing background leases on takeover).
   - `pi --mode jsonrpc-mux` passes `background: None`.
   - `pi-daemon` passes `background: Some(Arc<DaemonRunnerBridge>)` and adds its `daemon/*` (`daemon/status`, `daemon/pair`, `daemon/stop`, `approval/*`) methods on top of the shared `CodingMuxDispatcher`.

2. **Protocol Contract for `pi --mode jsonrpc-mux` (JSON-RPC 2.0 over stdio):**
   - Handshake: `initialize` → returns `InitializeResult` with `protocolVersion: "1.0"`, `runtimeMode: "mux"`, `capabilities: { jsPluginHost: bool, coldHistory: true, sessionEphemeralMcp: true, ... }`.
   - **Cold Metadata & Search (0 Agent, 0 Lease):**
     - `session/list`: returns all persisted `sessions.db` + un-imported `.jsonl` main sessions (`isolated_parent_key IS NULL` and `session_kind != "sidecar"`), overlaid with live in-memory `isRunning` / `pendingApprovals` / `activeSubscribers` state. Includes `sessionId`, `storageKey`, `cwd`, `workspacePreset`, `workspaceRoots`, `name`, `firstUserMessage`, `createdAtMs`, `updatedAtMs`, `parentSessionId`, `messageCount`, `sizeBytes`, `isWorktree`.
     - `session/getSummary`: single-session fast metadata lookup.
     - `session/search`: server-side substring/regex search across `SqliteSessionRepo` + legacy `.jsonl`.
     - `session/setName`: renames live session if loaded, otherwise writes cold name mutation directly to `SqliteSessionRepo` without booting a `Session`.
     - `session/delete`: stops live session if loaded, deletes from `SqliteSessionRepo` + removes any `.jsonl` / sidecar file.
   - **NEW — Cold History Inspection (`session/getHistory`, 0 Agent, 0 Lease):**
     - Request:
       ```json
       {
         "sessionId": "01a2bd9c-...",
         "includeTree": true
       }
       ```
     - Behavior:
       - If `sessionId` is already live in `self.sessions`, snapshots its current durable state/messages directly from memory.
       - Otherwise, reads `SessionRecord` directly from `SqliteSessionRepo` read-only WAL connection (or `.jsonl` / `sidecar-sessions` fallback) **without** calling `acquire_lease`, **without** instantiating `ProductSessionFactory`, MCP, skills, or JS plugins!
       - Projects the active branch messages + compaction/branch summaries + forkable user entries + last recorded model/thinkingLevel/permissionMode/stats from the journal entries.
     - Response:
       ```json
       {
         "sessionId": "01a2bd9c-...",
         "cwd": "/Users/.../service-alpha",
         "workspacePreset": "demo-workspace",
         "workspace": { "roots": [...], "primaryRoot": "..." },
         "name": "BFF 与 CDP 接口一致性梳理",
         "model": { "provider": "acme", "id": "model-fast" },
         "thinkingLevel": "max",
         "permissionMode": "default",
         "messages": [...],
         "forkMessages": [...],
         "stats": { ... },
         "isLive": false,
         "leasedElsewhere": null
       }
       ```
       *(Note: if `session_leases` shows a non-expired lease held by another live PID, `leasedElsewhere` reports `{ "holderKind": "cli", "pid": 54321 }` as informational metadata while still returning the full read-only history!)*
   - **Session Creation, Lazy Live Hydration & Per-Session Local Config (`session/create`, `session/subscribe`):**
     - Extend `session/create` and `session/subscribe` params (enforced via `TransportTrust::LocalTrusted` vs `TransportTrust::RemoteConfined`):
       - `cwd`, `workspacePreset`, `additionalDirectories`, `workingDirectoryOverride`
       - `permissionMode`, `model`, `thinkingLevel`, `systemPrompt`
       - `trustOverride: Option<bool>` (`true` / `false` / `null`)
       - `ephemeralMcpServers: Vec<EphemeralMcpServer>` (e.g., `Pie`'s per-session `pie_browser` loopback MCP bridge)
       - `extensions: Vec<PathBuf>` (e.g., `pi-code`'s `pi-gpui-bridge.ts` and plugin extensions)
       - `sessionKind: "main" | "sidecar"`, `isolatedParentSessionId: Option<String>`, `ephemeral: bool`
     - **Sidecar unification in SQLite:**
       - `ephemeral: true` (used by `pi-code` scratch sidecars): pure in-memory journal, zero disk/SQLite writes.
       - `sessionKind: "sidecar", ephemeral: false` (used by `Pie` persistent sidecars): stored in `SqliteSessionRepo` using `isolated_parent_key = Some(parent_session_id)` (which `sessions.db` schema *already* has and indexes out of `idx_sessions_top_updated WHERE isolated_parent_key IS NULL`!), with transparent read fallback for existing `<agent_dir>/sidecar-sessions/*.jsonl` files!
       - `session/listSidecars { parentSessionId }`: lists persistent sidecars for a main session.
       - `session/promoteSidecar { sessionId }`: clears `isolated_parent_key` (or imports legacy sidecar `.jsonl` into `sessions.db` with `isolated_parent_key = NULL`) so it immediately becomes a top-level main session!
     - **Non-blocking extension/MCP readiness inside a subscribed session:**
       - `ProductSessionFactory` returns initial session handle so `session/subscribe` responds immediately while slow MCP handshakes and JS `prepareGeneration` complete concurrently, emitting `ui/notify` / `session/commandsChanged` when tools/commands settle and awaiting a `Shared<oneshot>` readiness barrier only on `turn/prompt` (`turn_start`) or unknown `/slash` command execution.
   - **Multi-Process SQLite Lease Etiquette, Focused Idle Auto-Park & Parent-Bound Shutdown ([Builder Call]):**
     - `SqliteSessionRepo::open_with_lease_owner` in `jsonrpc-mux` uses `holder_kind = LeaseHolderKind::Cli`, `holder_id = format!("mux-{}-{}", std::process::id(), Uuid::now_v7())`, `ttl_ms = 60_000` (with automatic background heartbeat renewal while actively running).
     - **Idle lease auto-park (both unfocused AND focused idle tabs):** So that leaving a session open and idle in `pi-code` or `Pie` never blocks terminal `pi -c` or the other IDE with a 30-minute stale lock:
       - **Closed tab:** `0 s` — retire immediately and release `session_leases` row if `!entry.is_busy()`.
       - **Unfocused tab (`session/unsubscribe` brings `active_subscribers` to `0`):** **2-second** grace timer; if still `0` subscribers and `!entry.is_busy()`, retire `InteractiveSessionEntry` and release `session_leases`.
       - **Focused idle tab (`active_subscribers > 0` and `!entry.is_busy()` with no pending approval/dialog):** **15-second** post-turn idle park timer; once elapsed with no new RPC mutation/prompt, `CodingSessionPool` parks the live session (flushing & releasing its `session_leases` row and emitting notification `session/parked { sessionId, updatedAtMs }`). `Pie` / `pi-code` seamlessly transitions the tab back to `.coldHydrated` while keeping the transcript & draft untouched on screen!
       - **External-write reload on re-subscribe:** When the user later sends a new prompt in that parked tab, `session/subscribe` re-opens the latest `SqliteSessionRepo` record; if `updated_at_ms` / entry count advanced externally (e.g., a turn ran in terminal `pi -c` or the other IDE while parked), the fresh snapshot automatically updates the tab's transcript before dispatching the new prompt!
       - **Busy turn protection:** While `entry.is_busy()` (or awaiting an inline tool approval/dialog), the lease is never parked and heartbeats continue until the turn settles.
     - **Lease contention error:** If `session/subscribe` hits `HistoryError::SessionLocked` because another live process is actively running a turn (or within its 15 s post-turn window), return JSON-RPC error code `-32009` (`SESSION_LEASED_ELSEWHERE`) with `data: { sessionId, holderKind, pid, expiresAtMs }` so the client keeps the tab readable and shows a clear banner ("This session is currently active in another Pi window/terminal").
     - **Parent EOF shutdown:** When `stdin` reaches `EOF`, `jsonrpc-mux` cancels all active sessions (`session.abort()`, `session.abort_shell()`), awaits writer flush + lease release (bounded 1.5 s timeout), and exits `0`.

---

### 5.4 `Pie` (`PieCore` + `PiCode` + `PiCodeIOS`) Architecture

1. **Unified JSON-RPC 2.0 Multiplex Engine in `PieCore` (`JsonRpcConnectionSupervisor`):**
   - Replace `RemoteConnectionSupervisor`'s legacy `WsClientEnvelope` framing with `pi-rs`'s canonical JSON-RPC 2.0 wire protocol (`initialize` → `initialized`, request `id` correlation, per-`sessionId` `(epoch, seq)` event routing, server→client `permission/request` & `ui/dialog` requests, and `$/cancelRequest` handling).
   - Provide two pluggable `JsonRpcByteTransport` implementations under `JsonRpcConnectionSupervisor`:
     1. **`LocalStdioMuxTransport` (macOS `PiCode`):** Spawns 1 `pi --mode jsonrpc-mux` child process (passing `--agent-dir`), reads NDJSON from `stdout`, writes NDJSON to `stdin`, forwards `stderr` to diagnostics, and auto-restarts with exponential backoff + active-tab `session/subscribe` replay if the child crashes. On `AppState.stopAllSessions()` / app termination, closes `stdin` so the mux drains and exits cleanly.
     2. **`RemoteWebSocketJsonRpcTransport` (macOS Remote Hosts & `PiCodeIOS`):** Connects to `WSS /v1/ws` (authenticating with bearer token / `wst_...` ticket per `pi-rs` JSON-RPC `/v1/ws` handshake), bringing remote daemon connections and iOS back into 100% protocol alignment with `pi-rs`.

2. **Sidebar Indexing (`SessionIndex` + `SessionCatalogDatabase`):**
   - **Frame 0 (0 ms):** `AppState.launch()` loads cached `[ProjectGroup]` from `Pie`'s app-owned `SessionCatalogDatabase` (`~/Library/Application Support/PiCode/sessions.db`), painting projects and sessions before the mux child even finishes starting.
   - **Live Refresh:** As soon as `LocalMuxSupervisor` completes `initialize`, `AppState.refreshIndex()` calls `session/list(profile: "interactive", includeStats: true)` over the mux, converts descriptors into `[SessionRef]` (keyed primarily by `sessionId`, keeping `filePath` optional for legacy/display use), groups them with `SessionIndex.groupByProject` (reusing existing `workspaces.json` preset + Git worktree collapsing logic), updates `AppState.projects`, and saves the refreshed snapshot back to `SessionCatalogDatabase`.
   - **Cold Actions:**
     - Rename (`AppState+ProjectsAndRename.swift`) → `mux.setSessionName(sessionId, name)` (works on both cold and live sessions without spawning an agent).
     - Delete (`AppState+Sessions.swift`) → `mux.deleteSession(sessionId)`.
     - Project / Global Conversation Search → `mux.searchSessions(...)`.

3. **Cold Read-Only Hydration + Lazy Live Activation in `PiSessionController`:**
   - Extend `PiSessionController` connection lifecycle with a **`.coldHydrated`** state (`isConnected` for UI composing = editable composer, zero running agent):
     - **Opening an existing session from sidebar:**
       1. Controller calls `mux.getHistory(sessionId)` (~1–2 ms).
       2. Hydrates `TranscriptStore`, `model`, `thinkingLevel`, `permissionMode`, `stats`, `forkMessages`, and `workspace` immediately on screen.
       3. **Does NOT** start `LocalBrowserMCPBridge` and **does NOT** call `session/subscribe` yet! Clicking through 20 historical sessions in the sidebar consumes 0 Agent instances, 0 SQLite leases, and 0 loopback ports.
     - **Lazy activation (`ensureLiveSubscribed()`)**:
       - Triggered automatically right before any live mutation/execution: sending a prompt (`submitPrompt`), running `/compact`, `/fork`, `/clone`, changing model/thinking/permission mode on a session, or opening `Session Info` live runtime inspection.
       - Starts `LocalBrowserMCPBridge` (if Browser Automation is enabled for this session), calls `session/subscribe` with `{ sessionId, ephemeralMcpServers, systemPrompt, trustOverride }`, attaches the `MuxPiRPCClient` `AgentRuntime` stream, and immediately executes the pending user command.
       - If `session/subscribe` returns `-32009` (`SESSION_LEASED_ELSEWHERE`), keeps the transcript visible and surfaces a non-blocking banner indicating which PID holds the session.
     - **Idle tab eviction (`AppState` controller LRU):**
       - When a user switches away from an idle (non-busy) session or `AppState` prunes inactive live controllers, calling `session/unsubscribe` + stopping that session's `LocalBrowserMCPBridge` lets `pi --mode jsonrpc-mux` release the SQLite lease after 2 seconds while keeping the UI state warm if revisited via `session/getHistory`.
     - **New sessions & Sidecar threads:**
       - Empty landing state (`isLanding == true`): zero `session/create` call until first send (or eager `session/create` only when needed), preserving ephemeral clean-abandon behavior!
       - Sidecar threads: stored via `sessionKind: "sidecar"` (`isolatedParentSessionId: mainSessionId`) and promoted via `session/promoteSidecar`, removing `SidecarSessionStore.swift`'s direct `.jsonl` file-copy reliance while migrating any existing `<agent_dir>/sidecar-sessions/*.jsonl` bindings transparently.

4. **Opt-In `pi-daemon` Discovery in `Pie` Mobile Pairing & Features Settings (User Decisions):**
   - **`LocalDaemonBridge.swift` & `MobilePairingPopoverView.swift`:** Resolve `pi-daemon` directly (`<pi_exe_dir>/pi-daemon` or `PATH`) instead of assuming `pi daemon ...` is built in. When `pi-daemon` is not installed on the Mac, the Mobile Pairing / Local Remote Gateway UI displays a clean opt-in guidance card (`npm install -g @pi-rs/daemon` / `./scripts/install-local-pi.sh --with-daemon`) rather than an error alert.
   - **`PiFeaturesService.swift` & `FeaturesSettingsView.swift`:** Remove `FeatureKey.schedule` from `Pie`'s interactive coding feature toggles.

---

### 5.5 `pi-code` (GPUI) Cutover (`daemon.sock` → `pi --mode jsonrpc-mux`)

1. **Transport Swap in `pi-code/src/local_daemon.rs` (renamed/aliased as `LocalMux`):**
   - Replace `UnixStream::connect(<agent_dir>/daemon/daemon.sock)` and `pi daemon start` polling with direct child-process spawning:
     ```rust
     Command::new(&spec.executable)
         .args(["--mode", "jsonrpc-mux", "--agent-dir"])
         .arg(&self.agent_dir)
         .envs(spec.env.iter().cloned())
         .stdin(Stdio::piped())
         .stdout(Stdio::piped())
         .stderr(Stdio::piped())
         .spawn()
     ```
   - `ActiveConnection` holds `child: Child`, `writer_tx` (writing to `child.stdin`), and reader thread on `child.stdout` (plus a lightweight `child.stderr` log forwarder).
   - `Drop for LocalDaemon`: closes `child.stdin` (triggering graceful EOF drain in `pi --mode jsonrpc-mux`), avoids killing `pi-daemon`, and leaves zero background processes behind when `pi-code` quits.
   - If the `jsonrpc-mux` child crashes mid-session, `LocalDaemon`'s existing generation-based reconnect loop spawns a fresh `pi --mode jsonrpc-mux` child and replays `session/subscribe` for active tabs.
2. **Cold History Fast-Open in `pi-code` (`src/chat.rs`) — *(Builder call)*:**
   - When `pi-code` restores 5–10 saved tabs from `hub_state.json` on startup, inactive background tabs load via cold `session/getHistory` (or defer `session/subscribe` until the tab is focused / prompted), so startup with 10 restored tabs neither locks 10 SQLite leases nor boots 10 live `Session` instances at once.
3. **Locator Compatibility (`src/sessions.rs`):**
   - Accept `mux://<agent_dir>#<session_id>`, `daemon://<agent_dir>#<session_id>`, and legacy `sqlite://<db_path>#<session_id>` interchangeably in `hub_state.json` and `session_links.rs`, normalizing newly saved locators to `mux://<canonical_agent_dir>#<session_id>` (or keeping `daemon://` parser alias permanently).

---

## 6. Ordered Rollout Milestones & What's Left to the Builder

### Ordered Milestones (Safe Incremental Landing)
1. **Milestone 1 (`pi-rs` Core — Mux Extraction, `session/getHistory`, Binary Split & Thin Native Launcher):**
   - Extract `pi_coding::mux` (`CodingSessionPool` + JSON-RPC 2.0 session router), add `session/getHistory`, per-session `ephemeralMcpServers`/`systemPrompt`/`trustOverride`, SQLite Sidecar `isolated_parent_key` + `session/listSidecars` + `session/promoteSidecar`, unique `holder_id` + 2 s idle-unsubscribe lease release, and `-32009` lease contention reporting.
   - Add `pi --mode jsonrpc-mux` with Node `stdout` protocol-fd isolation.
   - Export `pi_rs_native_main` from `bindings/pi-napi`, build the ~50 KB native `pi` thin launcher, and split `apps/pi-daemon` (`pi-daemon` binary + `pi` thin `execvp` forwarder), removing all `domains/daemon` & `pi-plugin-schedule` compile dependencies from `pi-cli` / `pi-coding`.
2. **Milestone 2 (`Pie` — `PieCore` JSON-RPC 2.0 Multiplexer, Sidebar Restoration & Cold History):**
   - Implement `JsonRpcConnectionSupervisor` (`LocalStdioMuxTransport` + `RemoteWebSocketJsonRpcTransport`) in `PieCore`.
   - Wire `AppState` + `SessionIndex` + `SessionCatalogDatabase` to `LocalMuxSupervisor` (`session/list`, `session/setName`, `session/delete`, `session/search`), immediately restoring all `~/.pi/agent/sessions.db` sessions in `Pie`'s sidebar and `MenuBarExtra`.
   - Wire `PiSessionController` cold `.coldHydrated` `session/getHistory` + lazy `session/subscribe` (with per-session `LocalBrowserMCPBridge` `ephemeralMcpServers`) + SQLite Sidecar list/promote, and verify `PiCodeIOS` / remote `/v1/ws` over the shared JSON-RPC 2.0 client.
3. **Milestone 3 (`pi-code` — Cutover from `daemon.sock` to `pi --mode jsonrpc-mux`):**
   - Swap `pi-code/src/local_daemon.rs` transport from `UnixStream(daemon.sock)` + `pi daemon start` to a managed `pi --mode jsonrpc-mux` child process, adopt cold `session/getHistory` for unfocused restored tabs, and verify cross-IDE (`Pie` ↔ `pi-code` ↔ terminal `pi`) concurrent SQLite WAL & lease handoff.

### Explicitly Left to the Builder
- Exact internal crate/module layout for `pi_coding::mux` (whether a module inside `domains/coding` or a workspace subcrate `domains/coding/mux` if that keeps compile fan-out flatter).
- Exact Windows equivalent of `pi` thin launcher dynamic loading (`LoadLibraryW` + `GetProcAddress` vs import lib) and Windows `stdout` fd duplication (`_dup` / `_dup2`) for Node protocol-stream isolation, as long as macOS/Linux/Windows CI targets compile cleanly.
- Exact debounce constants (e.g., 2 s idle lease release in `jsonrpc-mux`) and `Pie` LRU live-controller cap, exposed as testable constants for deterministic unit/integration tests.
