# Pi Code Direct `daemon.sock` Cutover Design (Tranche 4)

**Date:** 2026-12-28  
**Status:** Ready for User Approval (Builder Check Completed)  
**Scope:** `pi-rs` (`apps/pi-cli`, `domains/daemon`, `crates/pi-rpc`, `specs/`, `packages/rpc-types`) and `pi-code` (`src/local_daemon.rs`, `src/pi.rs`, `src/jsonl.rs`, `src/jsonrpc.rs`, `src/chat.rs`, `src/hub.rs`, `src/sessions.rs`, `src/session_search.rs`, `src/session_links.rs`, `src/pi_config/project_insights.rs`, removal of `src/sessions_sqlite.rs`)

---

## 1. Intent & Why

Today, `pi-code` runs every local chat tab as a dedicated `pi --mode jsonrpc` child process over `stdin`/`stdout` pipes (`LocalProcess` in `pi-code/src/jsonl.rs`) and reads `~/.pi/agent/sessions.db` directly in-process (`pi-code/src/sessions_sqlite.rs`, 1,648 lines) for the sidebar, search, session links, and project insights.

Now that `pi-rs` speaks one unified **JSON-RPC 2.0 Control Plane** across `stdio`, local `<agent_dir>/daemon/daemon.sock`, and remote `WSS /v1/ws`, cutting `pi-code` local sessions over to `<agent_dir>/daemon/daemon.sock` delivers five concrete outcomes:

1. **Multi-tab efficiency & instant tab open:** All local tabs sharing an `agent_dir` multiplex over one persistent `pi-daemon` process and one Unix domain socket instead of spawning one Node + `pi-napi` runtime per tab.
2. **Background survival across app close/crash:** Closing a tab or quitting/restarting `pi-code` detaches (`session/unsubscribe`) instead of killing the agent after 3 seconds; re-opening resumes seamlessly via `(epoch, fromSeqExclusive)` delta replay (`mode: "replay"`).
3. **True multi-client live parity:** Desktop `pi-code`, terminal `pi attach`, and remote `WSS /v1/ws` clients share the same `SessionBroadcastHub` and `RpcUiBridge`, including cross-device `$/cancelRequest` (`resolved_elsewhere`) when an approval/dialog is settled on another client.
4. **Foundation for background daemon visibility:** Unifying `pi-code` onto `daemon.sock` lays the shared transport groundwork for viewing/taking over Always-On channel/schedule sessions in a dedicated follow-up (this cutover focuses cleanly on interactive sessions so `ChatView` needs no restricted half-mode).
5. **Single source of truth for session storage:** Eliminates `pi-code`'s 1,648-line direct SQLite schema reader (`src/sessions_sqlite.rs`); `pi-daemon` becomes the sole owner of `sessions.db` reads, searches, renames, deletes, and leases.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- **Complete local cutover (Breaking):** All local `pi-code` chat tabs (main sessions and sidecar companion threads) and local session metadata operations (list, search, title/summary, rename, delete, project insights, link inspection) operate exclusively over `<agent_dir>/daemon/daemon.sock` using JSON-RPC 2.0.
- **Unify `pi-daemon` interactive storage on `sessions.db` (SQLite):** Upgrade `InteractiveSessionManager` in `pi-rs` so daemon-hosted interactive sessions read/write `<agent_dir>/sessions.db` via `SqliteSessionRepo` (matching `pi` CLI), with transparent discovery/open/delete compatibility for any un-imported legacy `.jsonl` files.
- **Full JS plugin & extension parity over local `daemon.sock` (`JsPluginHost` enabled by default):** Enable `JsPluginHost` by default for `pi daemon start`/`run`/`restart` (unless `--no-extensions` is passed, including re-execing via Node launcher when invoked from a native `pi` binary and not letting `PI_RS_NATIVE_BIN` silently drop `node + PI_CLI_SCRIPT_ENTRYPOINT`). Advertise `capabilities.jsPluginHost: bool` in `InitializeResult`, and pass per-session local `extensions` (`pi-gpui-bridge.ts` and `pi-code` plugin-bundled JS extensions) over trusted local `daemon.sock` (never exposed over remote `/v1/ws`).
- **Seamless daemon lifecycle:** `pi-code` automatically ensures the local `pi-daemon` for an `agent_dir` is running (auto-starting via the configured `pi` launcher if absent), handles daemon restarts/crashes with automatic reconnect + `(epoch, seq)` replay, and never shuts down the daemon when `pi-code` quits.
- **Clean removal of obsolete local paths:** Remove `pi-code/src/sessions_sqlite.rs` and local `pi` stdio spawning (`LocalProcess` remains exclusively for third-party app plugins in `src/plugins.rs`).

### Non-Goals
- **Always-On background channel session viewer/takeover UI in `pi-code`:** `pi-code` sidebar queries pass `profile: "interactive"` so background Feishu/Webhook/Cron channel sessions are not mixed into interactive `ChatView` tabs in this cutover (avoiding a restricted read/steer-only `ChatView` half-mode or accidental auto-takeover detaching live channels). Dedicated background-session viewing and explicit takeover UX are deferred to a follow-up.
- **Remote SSH machines (`pi-code/src/machine.rs` + `crates/host` / `pi-gpui-host`):** Keep remote SSH machine sessions working unchanged in this project. Unifying remote machines onto `WSS /v1/ws` is a future follow-up.
- **Direct `pi` CLI default TUI:** Running bare `pi` in a terminal continues using in-process `LocalSessionPort` directly; `pi attach` continues using `daemon.sock` / `/v1/ws`.
- **Windows native Unix socket support:** macOS and Linux Unix domain sockets are the target (matching `pi-daemon`'s existing `#[cfg(unix)]` IPC support); Windows compile guards must remain clean.
- **Replacing `pi-gpui-bridge.ts` usage telemetry in `pi-rs` core:** Because `daemon.sock` accepts local per-session `extensions`, `pi-gpui-bridge.ts` continues providing `pi-gpui:usage` rate-limit/cache notifications out of the box without needing a separate provider-header protocol change in this project.

### Anti-Goals (Failure Conditions)
- **Existing SQLite sessions disappearing from `pi-code`:** Any cutover where existing `~/.pi/agent/sessions.db` sessions are missing, unopenable, unsearchable, or undeletable via `daemon.sock`.
- **Breaking `pi attach`, `/v1/ws`, or remote security confinement:** Exposing local `extensions` path injection to `/v1/ws`, or regressing `allowed_roots` / `RemoteScope` enforcement on `/v1/ws`.
- **Killing running sessions on window close or app quit:** Dropping a `ChatView` or closing `pi-code` must detach cleanly without terminating in-flight turns (except explicit user Stop/Delete actions).
- **Breaking `src/plugins.rs` app plugins:** Third-party desktop app plugins still use `JsonlProcess::spawn` over stdio and must not be broken.
- **Breaking legacy `sqlite://...#<id>` locators already saved in `hub_state.json` or session links:** Existing saved references must normalize seamlessly to the new daemon session locator rather than showing "file not found".

---

## 3. Approaches Considered

### Scope Decision (User Selected: Option B — Full Breaking Cutover)
- **Option A (Default `daemon.sock` + stdio fallback):** Keep `LocalProcess` stdio and `sessions_sqlite.rs` as fallback paths. Rejected by user in favor of a clean single-path local architecture.
- **Option B (Selected — Complete Cutover):** Remove local `pi` stdio spawning and `sessions_sqlite.rs` direct DB reading; 100% of local `pi` sessions and session metadata go through `<agent_dir>/daemon/daemon.sock`.

### Connection Architecture (User Selected: Approach 1 — Multiplexed `LocalDaemon`)
- **Approach 1 (Selected — Per-`agent_dir` Multiplexed `LocalDaemon`):** Maintain one shared `LocalDaemon` client per canonical `agent_dir` with a single persistent `UnixStream`, multiplexing all chat tabs (`ChatView`), sidebar queries, search, and insights over that connection, with centralized auto-start, reconnect, and `(epoch, seq)` replay.
  - *Trade-off:* Adds a ~450-line multiplexed connection/routing manager in `pi-code/src/local_daemon.rs`, but gives true single-socket multiplexing, unified connection/activity state, zero per-tab handshake overhead, and an exact architectural match for future direct `WSS /v1/ws` remote connections.
- **Approach 2 (Rejected — One Socket Per Tab + Short-Lived Sidebar Connections):** Each `ChatView` opens its own `UnixStream`, and every sidebar refresh opens a transient socket. Rejected because N tabs create N sockets + N handshakes, sidebar polling churns sockets, and there is no shared control channel for global background-session status updates.

---

## 4. Detailed Architecture

### 4.1 `pi-rs` Side: `JsPluginHost`-by-Default Daemon, Unified SQLite Interactive Pool & `daemon.sock` Methods

#### 0. `JsPluginHost` Enabled by Default in `pi daemon` (`apps/pi-cli/src/lib.rs`, `domains/daemon/src/cli_host/daemon.rs`, `domains/daemon/src/runtime/ipc/server.rs`)
- **Native CLI `daemon start`/`run`/`restart` auto-re-exec:** When `pi daemon start`, `pi daemon run`, or `pi daemon restart` is invoked from a native `pi` binary with `js_host.is_none()` and `!cli.no_extensions`, check `discover_js_host_entrypoint(None)` (`packages/pi/dist/bin/pi.js`) and re-exec through `node` (guarded by `JS_HOST_EXEC_GUARD_ENV`) so the daemon boots with `Some(JsPluginHost)` by default — matching `packages/pi/src/host/node-host.ts:53`. If no JS host entrypoint exists (pure standalone native distribution), continue starting cleanly in native-only mode.
- **Preserve Node launcher when spawning daemon worker (`resolve_spawn_executable`):** In `domains/daemon/src/cli_host/daemon.rs`, when running inside `node` with `PI_CLI_SCRIPT_ENTRYPOINT` set and `!cli.no_extensions`, prefer `(node, [PI_CLI_SCRIPT_ENTRYPOINT])` over `PI_RS_NATIVE_BIN` so `pi daemon start` never drops `JsPluginHost` when spawning the background `daemon run` worker.
- **Capability advertisement (`initialize`):** `daemon.sock` `InitializeResult.capabilities` includes `"jsPluginHost": bool` (true iff `InteractiveSessionManager` has `js_plugin_host.is_some()` and `!no_extensions`).
- **Already-running native-only daemon policy:** If `pi-code` connects to an already-running `daemon.sock` reporting `"jsPluginHost": false`, `pi-code` **never kills or auto-restarts** the running daemon (avoiding disrupting active `pi attach`, `/v1/ws`, or channel runs). Instead, `LocalDaemon` omits JS `extensions` from `session/create`/`session/subscribe` and surfaces a single non-blocking notice telling the user that JS extensions require restarting the daemon with the Node launcher.

#### A. `InteractiveSessionManager` SQLite Unification (`domains/daemon/src/interactive/mod.rs`)
Currently `InteractiveSessionManager` reads/writes only `JsonlSessionRepo` under `<agent_dir>/sessions/`. Upgrade it to share the exact SQLite storage model used by `pi` CLI:

1. **Shared `SqliteSessionRepo` handle:**
   - Open (lazily or on startup) `<agent_dir>/sessions.db` via `SqliteSessionRepo::open_with_lease_owner(&db_path, Some(&sessions_dir), LeaseHolderKind::Daemon, "daemon", 60_000)`, which automatically performs one-time lazy import of legacy `<agent_dir>/sessions/**/*.jsonl` files.
   - Pass this repo into `InteractiveSessionManager` (alongside `sessions_dir` for legacy fallback and `sidecar_sessions_dir` for persistent sidecars).
   - Keep `new_standalone` working seamlessly with `sessions.db` under `config.agent_dir`.

2. **`CreateInteractiveSessionRequest` additions:**
   ```rust
   pub struct CreateInteractiveSessionRequest {
       pub cwd: PathBuf,
       pub workspace_preset: Option<String>,
       pub additional_directories: Vec<PathBuf>,
       pub permission_mode: Option<OwnerPermissionMode>,
       pub model: Option<String>,
       pub session_kind: SessionKind,
       pub parent_session_id: Option<String>,
       /// Ephemeral in-memory session (never written to sessions.db or disk).
       /// Used by pi-code companion sidecar threads (replaces `--no-session`).
       #[serde(default)]
       pub ephemeral: bool,
       /// Local-only extra JS extension paths (e.g. pi-gpui-bridge.ts, app plugin extensions).
       /// MUST ONLY be populated from trusted local `daemon.sock`, NEVER from remote `/v1/ws`.
       #[serde(default)]
       pub extensions: Vec<PathBuf>,
   }
   ```
   - When `ephemeral == true`: use `CreateSessionOptions::ephemeral()` (no SQLite row, no `.jsonl` file, excluded from `list_unified_sessions`).
   - When `ephemeral == false && session_kind == SessionKind::Main`: use `CreateSessionOptions::repository()` (writes to `<agent_dir>/sessions.db` via `ProductSessionFactory::sqlite_session_repository()`), with `.with_cwd(&cwd)` and optional workspace preset / parent session metadata.
   - When `ephemeral == false && session_kind == SessionKind::Sidecar`: keep existing isolated sidecar storage (`sidecar_sessions_dir` + `promote_sidecar_session`) so existing `/v1/ws` remote sidecar tests continue passing untouched!
   - When `!req.extensions.is_empty()`: append canonicalized paths to `config.extensions` before constructing `ProductSessionFactory`.

3. **Opening cold/historical sessions (`open_or_get_session_confined`):**
   - Accept optional `extra_extensions: &[PathBuf]` (always `&[]` on `/v1/ws`; populated on local `daemon.sock` when `session/subscribe` passes `extensions`).
   - Resolution order for `session_id_or_path`:
     1. Live in-memory `self.sessions` map (fast path; touch & return).
     2. Check if actively leased by `daemon_runner` (background channel runner) — if so, do not double-open (caller can attach to background stream or call takeover).
     3. Query `SqliteSessionRepo` by exact `session_id` (or storage key): read header/metadata (`cwd`, `workspace_preset`, `session_kind`, `parent_session_id`), validate `allowed_roots` if non-empty, and open via `manager.open_session(session_id.to_owned(), OpenSessionOptions::default())`.
     4. Fallback to `resolve_session_jsonl_path(trimmed)` for un-imported legacy `.jsonl` files or explicit `.jsonl` file paths, preserving all existing `allowed_roots` security checks.

4. **Unified session listing (`list_unified_sessions`), summary, search, cold rename, and delete:**
   - **`UnifiedSessionSummary` enrichment:** Add optional fields (all `#[serde(default, skip_serializing_if = "Option::is_none")]` for backwards compatibility):
     - `message_count: Option<usize>`
     - `size_bytes: Option<u64>`
     - `storage_kind: Option<String>` (`"sqlite"` | `"jsonl"` | `"ephemeral"`)
     - `is_worktree: Option<bool>`
   - **`list_unified_sessions`:**
     1. Query `SqliteSessionRepo` for all persisted sessions (excluding `Sidecar` / `Dream` internal sessions), populating `session_id`, `cwd`, `title` (explicit name), `first_user_message`, `updated_at_ms`, `message_count`, `size_bytes`.
     2. Merge any un-imported `.jsonl` files in `sessions_dir` (skipping those already imported into SQLite by session ID or imported path).
     3. Merge background Always-On sessions from `daemon_runner`.
     4. Overlay live in-memory interactive sessions (`self.sessions`, skipping `SessionKind::Sidecar`) with live `is_running`, `active_subscribers`, `pending_approvals`, `title`.
   - **`get_session_summary(session_id)`:** Returns rich `UnifiedSessionSummary` (or `None`) without instantiating an agent runtime — checks live map → background runner → `SqliteSessionRepo` → `.jsonl` fallback.
   - **`rename_session_cold_or_live(session_id, name)`:** If session is live in memory, forwards `set_session_name` RPC to the live session (which persists + emits `session/infoChanged`); if cold in `SqliteSessionRepo`, updates the session's persisted name entry directly in SQLite without spawning a session runtime!
   - **`delete_session(session_id)`:** Shuts down live entry (if any), releases background runner lease (if any), deletes from `SqliteSessionRepo` (if present, cascading child rows while preserving `imported_jsonl` stamp so legacy files aren't re-imported), and removes `.jsonl` file (if present).
   - **`search_sessions(params)`:** Executes server-side regex or substring search across `SqliteSessionRepo` (and any un-imported `.jsonl` files) filtered by optional `workspaces: Vec<PathBuf>` / `cwd`, `role` (`"any" | "user" | "assistant"`), `regex: bool`, `caseSensitive: bool`, `limit: usize`, `maxLinesPerSession: usize` — returning structured per-session matches (`sessionId`, `cwd`, `title`, `updatedAtMs`, `hits: [{ role, text, matchStart, matchEnd }]`, `totalMatches`, `truncated`) so `pi-code`'s ⌘⇧F search needs zero local file/DB access.

#### B. `daemon.sock` JSON-RPC 2.0 Routing (`domains/daemon/src/runtime/ipc/server.rs`)
Extend `dispatch_jsonrpc_ipc_request` and `handle_ipc_subscribe_session` on `daemon.sock`:

- **Multi-client-safe `tree/fork` and `tree/clone` (and `session/new` / `session/switch`) on `daemon.sock`:**
  - `InteractiveSessionEntry::session_id` remains **immutable** so co-attached clients (`pi attach`, `/v1/ws`, other `pi-code` windows) are never silently hijacked onto a different branch or session.
  - On `daemon.sock`, `tree/fork` and `tree/clone` create a **new persisted session** in `SqliteSessionRepo` from the target entry/branch, instantiate a separate `InteractiveSessionEntry` in `InteractiveSessionManager` (preserving the caller's `extensions`), and return the standard fork/clone payload enriched with `{ "sessionId": new_session_id, "epoch": new_epoch, "seq": new_seq, ... }`.
  - In `pi-code`, `ChatView` reacts to a returned `sessionId != current_session_id` by updating its `DaemonSessionHandle` (unsubscribing the old `sessionId` and subscribing to `new_session_id`), then running `reload_transcript`.
  - Similarly, `session/new` / `session/switch` in `pi-code` use `session/create` + `session/subscribe` (replacing the tab's `DaemonSessionHandle`) rather than mutating a shared `InteractiveSessionEntry` in place.
- **Attaching to an already-live session with differing extensions (Graceful Degradation):**
  - When `session/subscribe` hits an already-live `InteractiveSessionEntry` (e.g., started earlier by `pi attach` or `/v1/ws` without `pi-gpui-bridge.ts` or `pi-code` plugin extensions), `pi-daemon` attaches immediately **without restarting or interrupting** the live session. Native `tree/navigate`, streaming, models, and approvals work normally; only optional bridge-provided `pi-gpui:usage` popover details and `pi-code`-bundled plugin tools are absent until the session is cold-reopened from `pi-code`.

| Method | Behavior on `daemon.sock` |
|---|---|
| `session/create` | Accepts `cwd`, `workspacePreset`, `additionalDirectories`, `permissionMode`, `model`, `sessionKind`, `parentSessionId`, **`ephemeral`**, **`extensions`** (local `daemon.sock` only). Returns `{ sessionId, epoch, seq }`. |
| `session/subscribe` | Accepts `sessionId`, optional `epoch`, `fromSeqExclusive`, **`extensions`** (used only if cold-opening). First checks live interactive sessions → if not live and not a live background session, **cold-opens via `mgr.open_or_get_session_with_extensions(target_id, &extensions)`** → otherwise falls back to background runner session. Enqueues Response (`mode: "replay"` or `"snapshot"`) before spawning `forward_task`. |
| `session/unsubscribe` | Detaches subscription for `sessionId` on this socket without stopping the session (idle TTL handles later eviction). |
| `session/list` | Supports optional `cwd` / `workspaces: Vec<String>`, `limit: usize`, `includeStats: bool` (`messageCount`, `sizeBytes`), and `profile: "interactive" | "background"` (default: all for backwards compatibility; `pi-code` passes `profile: "interactive"`). Returns enriched `sessions` array (each entry includes `sessionId`, `name`, `firstUserMessage`, `cwd`, `workspacePreset`, `isIdle`, `isRunning`, `activeSubscribers`, `pendingApprovals`, `updatedAtMs`, `messageCount`, `sizeBytes`, `profile`). Backwards-compatible with `RpcSessionDescriptor`. |
| `session/getSummary` | Returns `{ found, sessionId, cwd, name, firstUserMessage, updatedAtMs, messageCount, sizeBytes, isRunning, pendingApprovals }` for sidebar title refresh, session links (`session_links.rs`), and existence checks. |
| `session/search` | Supports `query`, `regex`, `caseSensitive`, `role`, `cwd` / `workspaces`, `limit`, `maxLinesPerSession`. Runs via `InteractiveSessionManager::search_sessions` across SQLite + un-imported JSONL. |
| `session/setName` | If `sessionId` is live, forwards to live session; if cold in SQLite, renames directly in `SqliteSessionRepo` without booting an agent. |
| `session/delete` | Calls `InteractiveSessionManager::delete_session(sessionId)` (stops live/background session if running, deletes SQLite row + any legacy JSONL). |
| `session/getState`, `session/getMessages`, `session/getCommands`, `model/*`, `tree/*`, `permission/*`, `turn/*` | For interactive sessions, resolves via `mgr.open_or_get_session(target_id)` (not just `get_live_session`), so commands issued against a valid cold `sessionId` work transparently. |

- **Schema & TypeScript Codegen:** Update `crates/pi-rpc/src/jsonrpc.rs` `SchemaClientMethod` variants (`SessionCreate`, `SessionList`, `SessionSubscribe`, `SessionSearch`, `SessionGetSummary`, `SessionDelete`, `SessionSetName`) with the new optional fields and regenerate `specs/jsonrpc-v1.schema.json` + `packages/rpc-types/index.d.ts` so `codegen_matches_committed_json_schema_and_typescript_declarations` stays green.
- **Per-session `SessionBroadcastHub` event fidelity:** Confirm `pi-gpui:usage` `setStatus` notifications emitted by `pi-gpui-bridge.ts` arrive as `ui/notify` notifications with `{ type: "status", key: "pi-gpui:usage", text: "..." }` and `sessionId` in `params`, matching what `pi-code`'s `jsonrpc.rs` already parses!

---

### 4.2 `pi-code` Side: Multiplexed `LocalDaemon` & Full Cutover

#### A. Canonical Session Locator (`daemon://` + Legacy Normalization)
Replace `sqlite://<db_path>#<session_id>` with a clean daemon locator for local sessions while preserving compatibility with existing persisted state (`hub_state.json`, session links in markdown/transcripts):
- **Format:** `daemon://<canonical_agent_dir>#<session_id>` (stored as `PathBuf` where existing `pi-code` APIs pass `&Path` for both remote `/host/...` paths and local session locators).
- **Legacy normalization:** `sessions::parse_daemon_locator(path)` accepts BOTH:
  - `daemon://<agent_dir>#<session_id>`
  - legacy `sqlite://<agent_dir>/sessions.db#<session_id>` (deriving `agent_dir = db_path.parent()`)
  - legacy local `.jsonl` session paths (mapped via `session_id` lookup or passed directly to `daemon.sock` which supports legacy `.jsonl` fallback!)
- `display_path` renders clean human-readable labels (`session_id` prefix + profile name) just like `sessions_sqlite::display_locator` did.

#### B. Multiplexed `LocalDaemon` Client (`pi-code/src/local_daemon.rs`)
One process-global registry (`HashMap<PathBuf, Arc<LocalDaemon>>`) keyed by canonical `agent_dir` (e.g., `~/.pi/agent`, or a custom `PI_CODING_AGENT_DIR` / setup's `--agent-dir`):

1. **Auto-start & Connection Bootstrap:**
   - Socket path: `<agent_dir>/daemon/daemon.sock`.
   - When `connect()` cannot open `daemon.sock` (missing or `ConnectionRefused`):
     - Acquire an in-process per-`agent_dir` startup mutex (preventing concurrent tabs/sidebar refreshes from racing `pi daemon start`).
     - Spawn the resolved `pi` launcher (`installation.command()`) with:
       `--agent-dir <agent_dir> daemon start --direct` (using `--direct` so `pi-code` never accidentally delegates to an OS service with stale env/flags, and preserving `PI_CLI_SCRIPT_ENTRYPOINT` via the Node launcher so `JsPluginHost` is active!).
     - Wait for `daemon.sock` readiness (bounded timeout, e.g., 10s, polling every 25ms) and capture stderr/daemon.log tail on failure so `ChatView` / `HubView` surfaces a clear actionable error message.
   - Upon socket connect:
     - Send `initialize` (`protocolVersion: 1`, `clientInfo: { name: "pi-code", version }`) and await `InitializeResult`.
     - Send `initialized` notification.
     - Start dedicated **reader thread** (blocking `BufReader::read_line` on cloned `UnixStream`) and **writer thread** (`mpsc::Receiver<String>` writing LF-delimited JSON-RPC lines to `UnixStream`).
     - All blocking socket I/O runs off GPUI's main UI thread (matching `machine.rs` and `jsonl.rs`).

2. **Request / Response & Subscription Demultiplexing:**
   - **Global ID generator:** `AtomicU64` producing unique string IDs `"d-1"`, `"d-2"`, ... on the shared socket (rewriting/correlating per-tab request IDs cleanly so two tabs never collide on `"r-1"`!).
   - **Synchronous/blocking RPC API (`call(method, params, timeout)`)** for background tasks (`sessions::list_sessions`, `session_search::search_local`, `session_links::inspect`, `project_insights`, `rename_session`, `delete_session`): registers a one-shot waiter keyed by wire `id` and blocks the background worker thread until the matching JSON-RPC Response arrives (or timeout/disconnect).
   - **Per-session stream handle (`DaemonSessionHandle` inside `JsonlProcess`):**
     - `open_new_session(workspace, extensions, extra_args, is_sidecar)`:
       - Maps `is_sidecar` → `sessionKind: "sidecar", ephemeral: true` (when `--no-session` was requested).
       - Sends `session/create` (`cwd`, `extensions`, optional `model`/`permissionMode`) → receives `{ sessionId, epoch, seq }`.
       - Immediately sends `session/subscribe` (`sessionId`) → receives `{ mode: "snapshot", epoch, seq, snapshot }`.
       - Registers `(sessionId -> mpsc::Sender<JsonlMessage>, last_epoch, last_seq)` in the demux table.
     - `attach_session(session_id, extensions)`:
       - Sends `session/subscribe` (`sessionId`, `extensions`) → receives `{ mode, epoch, seq, snapshot }`.
       - Registers in demux table.
     - **Inbound routing in reader thread:**
       - `Response` matching a pending `call()` waiter → delivers directly to that waiter.
       - `Response` matching an in-flight `ChatView` command → restores the tab's local request ID (or delivers directly) to that tab's `mpsc::Sender<JsonlMessage>`.
       - `Notification` (`stream/*`, `turn/*`, `tool/*`, `session/*`, `ui/notify`, `$/cancelRequest`) → inspects `params.sessionId`, updates that subscription's `(last_epoch, last_seq)` cursor, and forwards `JsonlMessage::Record(value)` to the matching tab(s).
       - `ServerRequest` (`permission/request`, `ui/request`) → inspects `params.sessionId`, records `(server_req_id -> session_id)` if needed, and forwards `JsonlMessage::Record(value)` to the matching tab; when the tab answers with a JSON-RPC `Response` carrying that `id`, `LocalDaemon` writes it straight to the socket!
   - **Automatic Reconnect & Delta Replay:**
     - If the `UnixStream` hits EOF or I/O error (e.g., `pi daemon restart` or daemon crash):
       - Fail pending one-shot `call()` waiters with an offline/disconnected error.
       - Notify every subscribed tab with `JsonlMessage::Link(LinkChange::Lost(...))`.
       - Background reconnect loop backs off (e.g., 250ms, 500ms, 1s, 2s, 5s), re-ensures `pi daemon` is running (auto-restarting if dead), re-runs `initialize` + `initialized`, and re-subscribes every active tab with `{ sessionId, epoch: last_epoch, fromSeqExclusive: last_seq }`:
         - If `mode == "replay"`: deliver `JsonlMessage::Link(LinkChange::Back)` followed by replayed notifications!
         - If `mode == "snapshot"` (ring overflowed or daemon restarted): deliver `JsonlMessage::Link(LinkChange::Missed)` so `ChatView` refreshes state/messages cleanly!
         - If `-32001` (`session_not_found`, e.g. ephemeral sidecar died with daemon): deliver `JsonlMessage::Link(LinkChange::Gone)`!

3. **Tab Close vs Session Delete Semantics:**
   - **Closing a tab or quitting `pi-code` (`Drop` for `DaemonSessionHandle`):** sends `session/unsubscribe` for that `sessionId` and removes the tab from the demux table. **Does NOT abort or kill the running agent** — background work continues in `pi-daemon`!
   - **Explicit Stop button (`turn/abort`):** sends `turn/abort` with `sessionId` (unchanged UX).
   - **Deleting a session (`HubView::delete_session`):** unsubscribes any open tab for that session, then calls `session/delete { sessionId }` on `LocalDaemon`. No more `close_for_delete` waiting 3 seconds for a local child PID to die or checking SQLite foreign lease files!

#### C. `JsonlProcess` & `pi.rs` Cutover
- In `pi-code/src/jsonl.rs`:
  - `enum Process` becomes:
    - `Here(LocalProcess)` — **kept ONLY for `src/plugins.rs` (app plugins)** via `JsonlProcess::spawn(...)`.
    - `LocalDaemon(DaemonSessionHandle)` — used for all local `pi` sessions!
    - `Elsewhere(RemoteProcess)` — kept unchanged for remote SSH machines (`src/machine.rs`).
- In `pi-code/src/pi.rs`:
  - `spawn_pi(...)` for local workspaces routes to `local_daemon::open_session(...)` instead of spawning `pi --mode jsonrpc`.
  - `rename_session(...)` for local sessions calls `local_daemon::rename_session(agent_dir, session_id, new_name)` (`session/setName`) instead of spawning a temporary `pi --mode jsonrpc` subprocess just to rename!
  - Multi-setup support (`pi_setups`): each local `Launch` resolves its canonical `agent_dir` (`PI_CODING_AGENT_DIR` / `--agent-dir` / default `~/.pi/agent`) and gets its own `LocalDaemon` instance automatically!
    - *Note on non-standard CLI args in custom setups:* Per Option B, `model`, `workspace`, and `extensions` are passed via `session/create` params; `pi-daemon` runs with the setup's `agent_dir` and `executable`. Exotic per-tab raw CLI flags not representable in `session/create` are not supported on local `daemon.sock` (documented explicitly as a deliberate Option B constraint).

#### D. `ChatView`, `HubView`, and Metadata Consumers Cutover
- **`src/chat.rs`:**
  - When `self.connection` is `LocalDaemon`, `send_command` injects `sessionId` into outgoing JSON-RPC `params` (via `DaemonSessionHandle`, keeping `ChatView` largely transport-agnostic!).
  - Skip sending `initialize` / `initialized` per tab when backed by `LocalDaemon` (the shared socket already completed handshake; `LocalDaemon` caches and exposes `InitializeResult` capabilities to `ChatView` on attach!).
  - When `ChatView` attaches to an existing session that is *currently running* in `pi-daemon` (e.g., reopened after closing the window or started via `pi attach`), hydrate `self.running` and pending `permission/request` / `ui/request` prompts from the `session/subscribe` snapshot (and `session/getState` + `session/getMessages`).
- **Delete `src/sessions_sqlite.rs` (1,648 lines)** and remove `rusqlite` dependency from `pi-code/Cargo.toml` if no other module in `pi-code` uses `rusqlite` directly (verify during planning!).
- **Update metadata consumers to call `LocalDaemon`:**
  - `src/sessions.rs`: `list_sessions` → `session/list` (filtering by `workspace`), `session_title` / `session_exists` / `workspace_of` → `session/getSummary`, `delete_session` → `session/delete`. Remove SQLite lease-file polling (`foreign_lease_holder_excluding` is obsolete because `pi-daemon` is the single writer!).
  - `src/session_search.rs`: `search_local` → `session/search` over `LocalDaemon` (respecting `cancel: &AtomicBool` by sending `$/cancelRequest` or dropping response wait).
  - `src/session_links.rs`: `inspect` for local session locators → `session/getSummary`.
  - `src/pi_config/project_insights.rs`: `inspect_sessions` → `session/list` with `includeStats: true` (`messageCount`, `sizeBytes`, `updatedAtMs`, `isWorktree`) over `LocalDaemon`!

---

## 5. Edge Cases & Failure Modes

1. **Daemon not yet running when `pi-code` launches:**
   - First `list_sessions` or `spawn_pi` triggers `LocalDaemon::ensure_connected()` → runs `pi --agent-dir <dir> daemon start --direct` under a per-`agent_dir` lock.
   - If `pi` binary is missing or broken (e.g., fresh install before onboarding), `LocalDaemon` returns a structured error without hanging startup; `list_sessions` returns empty/error cleanly and `HubView` shows the existing missing-`pi` banner.
2. **Multiple `pi-code` windows open simultaneously:**
   - Both windows live in the same `pi-code` process → share the exact same `Arc<LocalDaemon>` socket.
   - If two tabs in two windows open the same `sessionId`, `LocalDaemon` fans out inbound notifications for that `sessionId` to all registered tab subscribers (same as multi-device broadcast!).
3. **Daemon binary upgraded / restarted while `pi-code` is open:**
   - Socket drops → `LocalDaemon` reconnects, re-runs `initialize`, and re-subscribes active tabs.
   - Tabs whose sessions were persisted in `sessions.db` seamlessly cold-reopen via `session/subscribe` and refresh history (`LinkChange::Missed`); ephemeral sidecars report `LinkChange::Gone`.
4. **Slow UI / backpressure on one tab:**
   - Each tab has its own bounded `mpsc::Sender<JsonlMessage>` (`EVENT_QUEUE_CAPACITY = 1024`).
   - On the shared `LocalDaemon` reader thread, **never block the shared reader thread indefinitely on one slow tab** (otherwise one stuck tab would stall all other tabs and sidebar RPC responses!): use `try_send` with bounded backpressure or drop/mark that single tab as needing snapshot resync (`LinkChange::Missed`) if its queue overflows.
5. **Test isolation:**
   - Integration tests in `pi-rs` and `pi-code` MUST use isolated temporary `agent_dir` directories so tests never touch the user's live `~/.pi/agent/daemon/daemon.sock` or `~/.pi/agent/sessions.db`.
   - Every `LocalDaemon` test must stop its spawned test daemon on drop (e.g. `daemon/stop`).

---

## 6. What's Left to the Builder

- Exact Rust struct/field naming inside `pi-code/src/local_daemon.rs` and internal channel wiring (`std::sync::mpsc` vs `crossbeam`/`futures::channel`).
- Whether `rusqlite` can be completely removed from `pi-code/Cargo.toml` (check if any non-session module uses it; remove if unused).
- Exact pagination/batching details for `session/search` result formatting to match `pi_gpui_host::search::Results` (`SessionHits` / `Hit` byte offsets and line excerpts).
- Exact unit/integration test structure and helper fixtures across `pi-rs` and `pi-code` (TDD RED→GREEN per task).

---

## 7. Verification Strategy

1. **`pi-rs` Verification:**
   - TDD tests in `domains/daemon` verifying:
     - `InteractiveSessionManager` creates sessions in `sessions.db` (SQLite), lists both SQLite + un-imported legacy `.jsonl`, cold-opens SQLite sessions on `session/subscribe`, renames cold SQLite sessions via `session/setName`, deletes SQLite rows cleanly via `session/delete`, searches SQLite sessions with regex/role/workspace filters via `session/search`, honors `ephemeral: true`, and honors local `extensions` on `daemon.sock` while rejecting/ignoring `extensions` on `/v1/ws`.
   - `crates/pi-rpc` schema/TS codegen drift test (`codegen_matches_committed_json_schema_and_typescript_declarations`).
   - `pi-cli` + `daemon_attach_rpc_v2` integration tests verifying `pi attach` continues working seamlessly against SQLite-backed `InteractiveSessionManager`.
   - Targeted `cargo test` and `cargo clippy --all-targets -- -D warnings` on affected crates.
2. **`pi-code` Verification:**
   - Unit & mock-socket integration tests for `LocalDaemon` (auto-start lock serialization, request ID rewriting & demuxing, multi-tab fanout, slow-tab non-blocking isolation, disconnect → reconnect → `mode: "replay"` vs `mode: "snapshot"` vs `Gone`).
   - Live E2E test spawning a real isolated `pi daemon` (using `pi-rs/target/debug/pi` or installed launcher) verifying `LocalDaemon` end-to-end: `session/create` (with `pi-gpui-bridge.ts` producing `pi-gpui:usage`), `session/subscribe`, `turn/prompt` / `session/getState` / `model/listAvailable`, `session/list`, `session/search`, `session/setName`, `session/delete`, and detach + re-attach without killing the session.
   - Verify zero remaining references to `sessions_sqlite` and `pi-code` full `cargo test -p pi-code -p pi-gpui-host`.
