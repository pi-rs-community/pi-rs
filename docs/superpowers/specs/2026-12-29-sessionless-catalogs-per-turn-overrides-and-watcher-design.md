# Sessionless Catalogs, Per-Turn Sticky Overrides, and Native Catalog Watcher

**Date:** 2026-12-29  
**Repositories:** `pi-rs-coding-mux` (`domains/coding`, `crates/pi-rpc`, `apps/pi-cli`, targeted guard in `domains/daemon`) & `Pie` (`Packages/PieCore`, `PiCode`)  
**Status:** Ready for Approval (builder-reviewed)

---

## 1. Intent & Why

Pie now operates `pi --mode jsonrpc-mux` with lazy session creation (brand-new chats stay `.coldHydrated` until the first prompt) and zero-lease cold history browsing (`session/getHistory`). This dramatically cuts startup latency and eliminates empty session clutter, but three protocol gaps remain from `pi`'s single-session `--mode rpc` heritage:

1. **Static workspace catalogs still depend on a live session**: While `model/list` was just given a sessionless offline path, `/` command & skill autocomplete (`session/getCommands`), effective workspace settings (`config/read`), and permission rules (`permission/getRules` + persistent rule edits) still fail when `client == nil`. New chats and cold history chats show empty slash completions and 0 permission rules until a session is booted.
2. **Changing composer settings on a cold history session boots the session prematurely**: Switching model, thinking level, or permission mode on a parked/cold history chat currently triggers `ensureLiveSubscribed()` (`session/subscribe`, acquiring a SQLite lease and starting MCP) before the user even sends a message.
3. **External file changes require manual refresh or restarting sessions**: Editing `~/.pi/agent/models.json`, `~/.pi/agent/settings.json`, `<cwd>/.pi/settings.json`, or adding/updating a `SKILL.md` / prompt template does not proactively notify Pie; in fact, `AppState.providersDidChange()` still restarts live sessions.

Following the clean protocol separation proven by OpenAI's `codex app-server`, this design cleanly decouples **sessionless environment/catalog queries**, **sticky per-turn execution overrides**, and **native OS file watching with invalidate-then-pull notifications**, while explicitly defending against the four real-world `notify` pitfalls Codex hit in production.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- **Top-level sessionless resource RPCs (Option B)** on `CodingMuxDispatcher`:
  - `model/list` (already implemented; migrate onto pool-shared `WorkspaceGenerationCache` and watcher registration).
  - `commands/list` (new top-level sessionless method returning built-in Rust commands, Skills `/skill:<name>`, and Prompt templates; existing `session/getCommands` remains a live-session alias that also includes JS extension commands).
  - `config/read` (new top-level sessionless method returning effective non-secret settings + optional layer provenance).
  - `permission/getRules`, `permission/addRule`, `permission/removeRule` supporting sessionless mode (for `persist: true` writes) AND fixing live mux persistence by moving `SettingsPermissionRuleStore` from `apps/pi-cli` into `domains/coding`.
- **Sticky per-turn overrides on `turn/prompt`**: optional `model`, `thinkingLevel`, and `permissionMode` fields applied atomically before starting a turn and persisted as the session's active settings. Cold history chats in Pie can change composer controls without calling `session/subscribe` until Send.
- **Native OS file watching (`notify`) + invalidate-then-pull `catalog/changed` push**: low-latency (~150 ms debounced) change notifications across `models`, `commands`, and `config`, lazily started only inside `jsonrpc-mux` / `pi-daemon` (never in short-lived CLI commands).
- **Pool-level cache sharing**: hoist `WorkspaceGenerationCache` (`domains/coding/src/cache.rs`) into `CodingSessionPool` and pass it into every `ProductSessionFactory`, so cold catalog calls and live session startups share the same stamp-validated cache.

### Non-Goals
- Executing JS extensions offline to discover dynamically registered JS slash commands before a session boots (JS extension commands continue to be merged once a live session connects via `session/getCommands`).
- Wiring `domains/daemon` (`daemon.sock` IPC and `WSS /v1/ws` remote gateway) for the new sessionless catalog RPCs, `initialize` capabilities, or `catalog/changed` push forwarding in this tranche — deferred to a follow-up daemon tranche. (**Targeted security exception in scope:** add a scope guard in `domains/daemon/src/remote/ws.rs` so `turn/prompt` carrying `permissionMode` requires `RemoteScope::PermissionMode`.)
- Server-side in-place hot-reload (`Session::reload()`) of live generations or live `InteractivePermissionController` rules; instead, idle live sessions are cleanly parked on catalog change (Decision 1-B below).
- Exposing raw API keys, OAuth tokens, or secrets in `config/read`.
- Supporting per-turn **ephemeral** (auto-reverting after one turn) model/thinking/permission overrides.

### Anti-Goals
- **No watcher startup on short-lived CLI commands** (`pi -p`, `pi --version`, `pi --mode rpc` single-shot). Watcher creation must be strictly lazy on mux/daemon server attach.
- **No blind recursive OS watching on symlinked directories** (e.g., `skillshare`-managed symlinks under `~/.pi/agent/skills` or `.agents/skills`).
- **No notification spam from SQLite writes**: `<agent_dir>/sessions.db-wal` mutates on every streaming message and must never trigger `catalog/changed`.
- **No partial mutation on invalid `turn/prompt` override**: invalid `model` / `thinkingLevel` / `permissionMode` must reject the prompt before starting a turn or mutating session state.

---

## 3. Codebase Constraints & Key Findings

1. **`WorkspaceGenerationCache` already exists (`domains/coding/src/cache.rs`)**:
   - Stamp-validates `settings`, `skills` (via `SkillCatalog::load_with_watched_paths`), `prompts` (`prompt_watched_paths`), and `builtin_providers` using `(dev, ino, mtime_ns, size)`.
   - Currently instantiated fresh per `ProductSessionFactory::new()` (`domains/coding/src/generation/mod.rs:162`) instead of shared on `CodingSessionPool`.
2. **Permission rule persistence gap in mux**:
   - `SettingsPermissionRuleStore` currently lives privately in `apps/pi-cli/src/lib.rs:593-616` and wraps `SettingsManager::add_global_permission_rule` / `remove_global_permission_rule`.
   - `CodingSessionPool::build_permission_controller` (`domains/coding/src/mux/mod.rs:3705`) constructs `InteractivePermissionController::new(initial_mode, initial_rules)` **without** `.with_rule_store(...)`, meaning `persist: true` rule edits on mux sessions currently do not persist to `settings.json`. Moving `SettingsPermissionRuleStore` into `domains/coding` fixes both live mux sessions and sessionless `permission/addRule` / `permission/removeRule`.
3. **Busy-turn configuration safety (`crates/pi-session/src/runtime/configuration.rs:273`)**:
   - `Session::set_model_with_hooks` and `Session::set_thinking_level` already handle `accepts_live_messages()` without interrupting an in-flight LLM call and clamp thinking levels to the selected model.
4. **Pie client integration points**:
   - `PieCore`: `JsonRpcConnectionSupervisor.swift`, `JsonRpcTransport.swift`, `RPCModels.swift`, `PiSessionController.swift`, `PiSessionController+Workspace.swift`, `PiSessionController+Commands.swift`.
   - `PiCode`: `AppState.swift` (subscribe `localMux.onCatalogChanged`, replace destructive session restarts in `providersDidChange()` for mux controllers), `ComposerView+Actions.swift` (`/` autocomplete), `CommandPaletteView.swift`, `PermissionsSettingsView.swift`.
5. **Security confinement & `ws.rs` scope guard**:
   - Remote connections (`TransportTrust::RemoteConstrained`) enforce `allowed_roots` on any method accepting `cwd` (`domains/coding/src/mux/confinement.rs`). **Builder call:** all sessionless methods (`model/list`, `commands/list`, `config/read`, `permission/getRules`) must validate the **effective** `cwd` (`requested_cwd.unwrap_or(pool.base_config().cwd)`) against `allowed_roots` — fixing an existing omission in `handle_sessionless_model_list` when `cwd` is omitted.
   - `domains/daemon/src/remote/ws.rs` already forwards `turn/prompt` via `map_jsonrpc_to_rpc_command`, where `required_scope_for_rpc_command("prompt")` only requires `RemoteScope::SessionWrite`. Adding `permissionMode` to `turn/prompt` therefore requires a targeted guard in `ws.rs` requiring `RemoteScope::PermissionMode` whenever `params.permissionMode` is present.
6. **Live sessions hold frozen registries**:
   - A live subscribed `Session` holds a frozen `GenerationHandle` (`ModelRuntime` + `CommandRegistry`), and `InteractivePermissionController` keeps boot-time `PermissionRuleSet` in memory. Therefore, updating already-live sessions on catalog change requires either hot-reloading them or parking idle live sessions back to `.coldHydrated` so the next prompt boots a fresh generation.

---

## 4. Approaches Considered

### Protocol Naming (Chosen: Option B)
- **Option A — Reuse existing `session/*` names without `sessionId`**: Allow `session/getCommands` and `permission/getRules` to omit `sessionId`. Minimal delta, but `session/getCommands` under `session/*` blurs the boundary between global/workspace catalogs and live session operations.
- **Option B — Top-level resource namespaces (Chosen)**: Introduce `commands/list` and `config/read` alongside `model/list`, plus sessionless `permission/getRules` / `permission/addRule` / `permission/removeRule`. Retain `session/getCommands` as the live-session alias (which also returns JS extension commands). Gives the standalone coding CLI a clean, Codex-like contract.

### Catalog Change Detection (Chosen: Option 2)
- **Option 1 — Zero-dep 2s stamp polling**: Reuse `WorkspaceGenerationCache` stamps on a 2s timer. Zero extra crate deps, deterministic, but adds up to ~2s latency and periodic wakeups.
- **Option 2 — Native OS `notify` watcher + debounce + stamp verification (Chosen)**: Use Rust `notify::RecommendedWatcher` behind a dedicated lazy `CatalogWatcher` actor in `domains/coding`, watching exact non-recursive parent directories with 150ms debounce and `FileStamp` confirmation, pushing invalidate-then-pull `catalog/changed` notifications. Matches Codex's ~150ms live UX while explicitly engineering around all 4 Codex `notify` pitfalls (details in Section 5.4).
- **Option 3 — Pure pull-on-focus**: No background watcher; Pie re-fetches on `didBecomeActive` and picker open. Simplest server, but UI stays stale while Pie remains frontmost and external tools (`skillshare`, terminal editors) mutate config/skills.

### Live-Session Refresh on Catalog Change (Chosen: Option B — Park Idle Live Sessions)
- **Option A — Server-side hot-reload (`Session::reload()`)**: Reload live generations and sync `InteractivePermissionController` rules in place. Seamless, but requires substantial cross-crate changes across `pi-session`, `ProductSessionFactory`, and `InteractivePermissionController`.
- **Option B — Park idle live sessions on `catalog/changed` (Chosen)**: When `catalog/changed` fires, `CodingSessionPool` immediately parks matching **idle** live sessions (emitting `session/parked` before `catalog/changed`), while leaving **busy/streaming** sessions untouched (marking them `catalog_stale` so the idle sweeper parks them immediately once their turn finishes instead of waiting 15s). Pie preserves transcript and composer draft cleanly across `.coldHydrated`, immediately re-fetches fresh sessionless catalogs, and the user's next prompt wakes a fresh generation backed by the updated `WorkspaceGenerationCache`.
- **Option C — Cold/new sessions only**: Leave live sessions on stale registries until 15s idle or manual restart.

### `pi-daemon` Scope (Chosen: Local `jsonrpc-mux` + `Pie` Only, plus `ws.rs` Guard)
- **Local `jsonrpc-mux` + `Pie` only (Chosen)**: Keep this tranche focused on `domains/coding`, `crates/pi-rpc`, `apps/pi-cli`, and `Pie`, plus a minimal scope guard in `domains/daemon/src/remote/ws.rs` so `turn/prompt` with `permissionMode` cannot bypass `RemoteScope::PermissionMode`.
- **Full `pi-daemon` wiring**: Deferred to a dedicated daemon tranche (which will also decide remote `config/read` / `catalog/changed` authorization policies).

### `turn/prompt` Override Semantics (Chosen: Sticky)
- **Sticky (Chosen)**: Passing `model`, `thinkingLevel`, or `permissionMode` in `turn/prompt` updates the session's active configuration (persisting to subsequent turns), matching Pie's composer dropdown UX and Codex's `turn/start` behavior.
- **Ephemeral**: Reverting after a single turn contradicts desktop composer UX where selecting a model sets the conversation's active model.

---

## 5. Detailed Design

### 5.1 Pool-Level `WorkspaceGenerationCache`

1. Add `workspace_cache: Arc<WorkspaceGenerationCache>` to `CodingSessionPool` (`domains/coding/src/mux/mod.rs`), initialized once in `CodingSessionPool::open()`.
2. Add `ProductSessionFactory::with_workspace_cache(mut self, cache: Arc<WorkspaceGenerationCache>) -> Self` (`domains/coding/src/generation/mod.rs`) and wire it inside `CodingSessionPool::build_session_manager`.
3. Update `WorkspaceGenerationCache` (`domains/coding/src/cache.rs`) so that caches keyed by `cwd` (settings, skills, prompts) hold a small bounded LRU (e.g., 8 entries) instead of a single `Option<Cached*>` slot—preventing thrashing when Pie switches rapidly between multiple open project tabs in the same `CodingSessionPool`.
4. Add explicit invalidation methods on `WorkspaceGenerationCache`:
   - `invalidate_models()`
   - `invalidate_commands(cwd: Option<&Path>)`
   - `invalidate_settings(cwd: Option<&Path>)`

### 5.2 Top-Level Sessionless Catalog & Config RPCs (Option B)

All sessionless methods below:
- Accept optional `cwd: Option<String>` (defaulting to `pool.base_config().cwd`).
- **Effective `cwd` confinement (our call):** Always validate the resolved `effective_cwd` (`cwd.unwrap_or(pool.base_config().cwd)`) against `allowed_roots` when `!self.trust.allowed_roots().is_empty()`, including on `model/list` when `cwd` is omitted.
- Run disk I/O inside `tokio::task::spawn_blocking`.
- Register the resolved `cwd` (and discovered watched directories) with the pool's `CatalogWatcher` asynchronously (fire-and-forget channel send; never blocks the RPC response).
- Advertise new capabilities in `initialize`:
  ```json
  {
    "sessionlessCatalogs": true,
    "perTurnOverrides": true,
    "catalogChangeNotifications": true
  }
  ```

#### 1. `model/list` (Existing — Enhanced)
- **Request:** `{ "cwd"?: string }` (sessionless) or `{ "sessionId": string }` (live session).
- **Behavior:** Sessionless path reuses `pool.workspace_cache` for settings/models validation and registers `<agent_dir>` + `cwd` config paths with `CatalogWatcher`. Response schema unchanged:
  ```json
  {
    "models": [ /* ModelSpec JSON matching pi_rpc::rpc::model_json */ ],
    "defaultProvider": "string | null",
    "defaultModel": "string | null",
    "defaultThinkingLevel": "string | null",
    "defaultPermissionMode": "default | plan | acceptEdits | auto | dontAsk | bypass | null",
    "scopedModels": ["provider/modelId"],
    "diagnostics": ["string"]
  }
  ```

#### 2. `commands/list` (New Top-Level Sessionless Method)
- **Request:** `{ "cwd"?: string, "sessionId"?: string }`
  - When `sessionId` is provided and non-empty: delegates to the live session's `get_commands` (same behavior as `session/getCommands`, including JS extension commands).
  - When `sessionId` is omitted/empty: runs `CodingSessionPool::list_offline_commands(cwd)`.
- **Offline Collection (`list_offline_commands`):**
  1. Resolve `trusted` via `project_trust.evaluate_resource_access(&effective_cwd)` and load `GenerationSettings` through `pool.workspace_cache`.
  2. Collect commands from three offline sources (zero Agent boot, zero JS Host boot, zero MCP spawn):
     - **Built-in Rust extension commands** (e.g., `/features` from `domains/coding/src/host/features_command.rs`, plus any static descriptors exposed by built-in Rust plugins that do not require a live session).
     - **Prompt templates** via `workspace_cache.load_prompts(&prompt_options)` -> mapped with `source: "prompt"` and `sourceInfo`.
     - **Skills** via `workspace_cache.load_skills(&skill_options)` -> mapped as `skill:<name>` with `source: "skill"` and `sourceInfo` (matching `pi_rpc::rpc` `GetCommands` exact format).
  3. Sort identically to `GetCommands` (`extension` -> `prompt` -> `skill`, stable alphabetical within each bucket).
- **Response:**
  ```json
  {
    "commands": [
      {
        "name": "skill:brainstorming",
        "description": "...",
        "source": "skill",
        "sourceInfo": {
          "path": "/path/to/SKILL.md",
          "source": "local",
          "scope": "user",
          "origin": "top-level",
          "baseDir": "/path/to/skills"
        }
      }
    ],
    "complete": false,
    "includesExtensions": false,
    "diagnostics": []
  }
  ```
  - `includesExtensions: false` signals to clients that JS extension commands were not loaded offline and will be merged if/when a live session attaches (`session/getCommands` or `commands/list` with `sessionId` returns `includesExtensions: true`).
  - `session/getCommands` remains supported as a live-session method (requiring `sessionId`) for full backward compatibility.

#### 3. `config/read` (New Top-Level Sessionless Method)
- **Request:** `{ "cwd"?: string, "includeLayers"?: boolean }` (default `includeLayers: false`).
- **Behavior:** Loads effective settings for `cwd` through `pool.workspace_cache` + evaluates `project_trust`. **Strictly redacts/omits all credentials, tokens, API keys, and raw env vars.**
- **Response:**
  ```json
  {
    "cwd": "/canonical/project/path",
    "projectTrusted": true,
    "effective": {
      "defaultProvider": "acme",
      "defaultModel": "demo/model-fast",
      "defaultThinkingLevel": "high",
      "permissionMode": "default",
      "permissionRules": {
        "deny": [],
        "ask": [],
        "allow": []
      },
      "autoCompaction": true,
      "autoRetry": true,
      "steeringMode": "one-at-a-time",
      "followUpMode": "one-at-a-time",
      "scopedModels": []
    },
    "layers": [
      { "scope": "global", "path": "/Users/.../.pi/agent/settings.json", "exists": true },
      { "scope": "project", "path": "/path/to/repo/.pi/settings.json", "exists": false, "trusted": true }
    ]
  }
  ```
  (`layers` is omitted unless `includeLayers == true`.)

#### 4. Sessionless `permission/getRules`, `permission/addRule`, `permission/removeRule`
- **Shared Store Extraction:** Move `SettingsPermissionRuleStore` from `apps/pi-cli/src/lib.rs` into `domains/coding/src/host/settings.rs` (pub(crate) / pub) and attach `.with_rule_store(Arc::new(SettingsPermissionRuleStore(self.settings.clone())))` inside `CodingSessionPool::build_permission_controller`.
- **`permission/getRules` without `sessionId`:** Accepts `{ "cwd"?: string }`, reads effective `permissions.{default_mode, deny, ask, allow}` via `pool.workspace_cache` and returns:
  ```json
  {
    "mode": "default",
    "rules": { "deny": [], "ask": [], "allow": [] }
  }
  ```
- **`permission/addRule` / `permission/removeRule` without `sessionId`:**
  - **Trust gate (our call):** Requires `self.trust.is_local_trusted()`; returns `-32003 PermissionDenied` on `RemoteConstrained` connections so remote scoped clients cannot mutate host-global `~/.pi/agent/settings.json`.
  - Requires `persist: true` (default `true`); if `persist: false` with no `sessionId`, returns JSON-RPC `-32602 InvalidParams` (`"ephemeral permission rule requires an active sessionId"`).
  - Mutates global `settings.json` via `SettingsManager::add_global_permission_rule` / `remove_global_permission_rule`.
  - Invalidates `workspace_cache.invalidate_settings(None)`, parks idle live sessions via `park_idle_sessions_for_catalog_change(None)` (consistent with Decision 1-B), and emits `catalog/changed` (`kinds: ["config"]`).
  - Returns `{ "added": bool, "rules": { ... } }` (or `{ "removed": bool, "rules": { ... } }`), matching the live response format.
- **Write-through notification for live sessions too:** When `permission/addRule` or `permission/removeRule` runs **with** `sessionId` and `persist: true`, after success `CodingMuxDispatcher` invalidates `workspace_cache.invalidate_settings(None)` and emits `catalog/changed` (`kinds: ["config"]`) (excluding the calling session from idle-park since it already updated its own in-memory `InteractivePermissionController`!).

---

### 5.3 Sticky Per-Turn Overrides on `turn/prompt`

#### Wire Schema (`crates/pi-rpc/src/schema.rs` & `rpc.rs`)
Extend `RpcCommand::Prompt` (both schema and internal `rpc.rs` enum) with three optional camelCase fields:
```json
{
  "jsonrpc": "2.0",
  "id": "req-1",
  "method": "turn/prompt",
  "params": {
    "sessionId": "019...",
    "message": "Refactor this module",
    "images": [],
    "blobIds": [],
    "streamingBehavior": "steer",
    "model": "anthropic/claude-sonnet-4-5",
    "thinkingLevel": "high",
    "permissionMode": "acceptEdits"
  }
}
```
All three override fields (`model`, `thinkingLevel`, `permissionMode`) are optional and omitted when unchanged (`skip_serializing_if = "Option::is_none"`), keeping 100% wire compatibility with existing clients and legacy v1 `prompt`.

#### Server Execution Rules (`crates/pi-rpc/src/rpc.rs`)
Before calling `start_prompt(...)`:
1. **Validate all requested overrides up front (fail-closed, zero partial mutation):**
   - If `permissionMode` is present: ensure `permissions` controller is enabled (otherwise return error).
   - If `model` is present: resolve against `session.catalog().available_models()` accepting either `"provider/modelId"` or unique raw `"modelId"` (matching how `session/create` resolves `model`). If not found, fail immediately with `"Model not found: <raw>"`.
   - If `thinkingLevel` is present: parse as `ThinkingLevel` (invalid string fails deserialization / returns `-32602`).
2. **Apply in dependency order (Sticky):**
   - `permissionMode`: call `ctrl.set_mode(mode)` and emit `session/permissionModeChanged` if changed.
   - `model`: if different from current `(provider_id, model_id)`, call `session.config().set_model_with_hooks(provider, model_id).await?`.
   - `thinkingLevel`: call `session.config().set_thinking_level(level).await?` (runs *after* `model` so clamping uses the newly selected model's supported thinking levels).
3. **Busy-turn behavior:**
   - When the session is **idle**, overrides take effect immediately for this new turn and persist for subsequent turns.
   - When a turn is **already running** (`streamingBehavior: "steer" | "followUp"`), `set_model_with_hooks` / `set_thinking_level` update session state without aborting the active turn (taking effect on subsequent turns), while `permissionMode` takes effect immediately for subsequent tool checks.
4. **Remote gateway scope guard (`domains/daemon/src/remote/ws.rs`):**
   - Update `required_scope_for_rpc_command` / `turn/prompt` dispatch in `ws.rs` so that whenever `turn/prompt` includes a non-null `permissionMode`, the connection must hold both `RemoteScope::SessionWrite` and `RemoteScope::PermissionMode` (otherwise reject with `-32003 PermissionDenied`).
5. **Emit prompt receipt & execute `start_prompt(...)`** as today.

#### Pie Client Behavior (`Packages/PieCore`)
1. Add optional `model: String?`, `thinkingLevel: String?`, `permissionMode: PiPermissionMode?` to `RPCCommand.prompt(...)` and serialize them in `JsonRpcCodec.mapRPCCommand`.
2. Add three pending-override fields on `PiSessionController` (for **parked/cold history** sessions where `connection == .coldHydrated && client == nil && localMuxSupervisor != nil && !isUnsentLazyLocalMux`):
   - `pendingColdModelOverride: PiModel?`
   - `pendingColdThinkingOverride: String?`
   - `pendingColdPermissionOverride: PiPermissionMode?`
3. Introduce helper `var isColdLocalMux: Bool { connection == .coldHydrated && client == nil && localMuxSupervisor != nil }`:
   - In `setModel(_:)`, `setThinkingLevel(_:)`, `setPermissionMode(_:)`:
     - If `isUnsentLazyLocalMux`: update local state + preferences as today (passed to `session/create`).
     - Else if `isColdLocalMux` (parked history session): update local `state` / `thinkingLevels` / `permissionMode` + persist preferences, store into `pendingCold*Override`, and **return without calling `ensureLiveSubscribed()`**.
     - Else (live session): send `model/set` / `model/setThinkingLevel` / `permission/setMode` as today.
4. In `send(...)`:
   - Capture `(pendingColdModelOverride, pendingColdThinkingOverride, pendingColdPermissionOverride)` before `ensureLiveSubscribed()`.
   - When `ensureLiveSubscribed()` applies the server's `session/subscribe` snapshot, preserve any pending cold overrides in UI state so the composer does not flicker back to the old model for one frame before `turn/prompt` lands.
   - Pass those overrides on `RPCCommand.prompt(...)`.
   - On success: clear `pendingCold*Override` and refresh state/stats if overrides were sent.
   - On failure: roll back optimistic UI state or keep pending overrides intact and report the error cleanly.

---

### 5.4 Native OS File Watcher (`notify`) & `catalog/changed` Push (Option 2)

#### Architecture & Placement
- Add `notify = "8"` (standard cross-platform `RecommendedWatcher` using macOS FSEvents / Linux inotify / Windows ReadDirectoryChangesW) to `domains/coding/Cargo.toml` (only compiled into `pi-coding`, never into `pi-core` / `pi-agent`).
- Create `domains/coding/src/mux/watcher.rs` defining `CatalogWatcher`.
- **Lazy activation (Defeats Codex Pitfall #4):** `CodingSessionPool` holds `catalog_watcher: OnceLock<Arc<CatalogWatcher>>` and `catalog_events: broadcast::Sender<CatalogChangedEvent>`. `CatalogWatcher` is **not** constructed in `CodingSessionPool::open()`. It is lazily started ONLY when `CodingMuxDispatcher::serve_stdio_mux` calls `pool.subscribe_catalog_changes()`. Short-lived CLI invocations (`pi -p`, `pi --version`, `pi doctor`) never instantiate an OS watcher.

#### Explicit Mitigations for All 4 Codex `notify` Pitfalls

| Codex Pitfall | Mitigation in `CatalogWatcher` |
| :--- | :--- |
| **1. macOS FSEvents stream restart storms** | Single long-lived `RecommendedWatcher` per `CodingSessionPool` owned by a dedicated background actor task. Path registration is **async fire-and-forget** over an `mpsc` channel (never blocks `model/list`, `commands/list`, `session/create`, or `session/subscribe`). Registered directories are deduplicated by canonical path and capped at a bounded LRU of **32** recent workspaces; evicting the oldest workspace cleanly calls `unwatch`. |
| **2. Symlink recursion traps (e.g., `skillshare`, Nix)** | **Never call `RecursiveMode::Recursive` on arbitrary user directories.** Always watch exact **non-recursive** directories (`RecursiveMode::NonRecursive`): `<agent_dir>`, `<agent_dir>/skills`, `<agent_dir>/prompts`, `<cwd>/.pi`, `<cwd>/.pi/skills`, `<cwd>/.pi/prompts`, `<cwd>/.agents/skills`, plus immediate child skill directories discovered by `SkillCatalog::load_with_watched_paths` (canonicalized, cycle-checked via `(dev, ino)`, capped at e.g. 256 watched dirs per pool). If a skill directory is a symlink to another folder (e.g., `skillshare` source dir), watching the resolved directory non-recursively catches edits to its `SKILL.md` without traversing unrelated subtrees. |
| **3. Windows / atomic-rename lock conflicts** | Watch **parent directories** (never individual files like `models.json` directly), so atomic write-to-temp-and-rename (`models.json.tmp` -> `models.json`) is reliably observed and never locks target files. Handle transient `ENOENT` gracefully during atomic replacement. |
| **4. SQLite WAL event storm & false positives** | `<agent_dir>` contains `sessions.db-wal` and `sessions.db-shm` which mutate continuously during streaming! The event handler **strictly allowlists relevant filenames/subtrees** before scheduling debounce: only `models.json`, `models-store.json`, `auth.json` -> `models`; `settings.json`, `workspaces.json` -> `config` (+ `models` since `defaultModel`/`enabledModels` live in `settings.json`); `skills/**`, `prompts/**`, `SKILL.md`, `*.md` under watched skill/prompt dirs -> `commands`. After the **150 ms debounce window**, confirm at least one relevant `FileStamp` actually changed (or a watched skill/prompt directory mtime changed) before invalidating `WorkspaceGenerationCache` and emitting `catalog/changed`. |

#### Debounce, Invalidation & Wire Notification
1. **Event classification:**
   ```rust
   #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
   #[serde(rename_all = "camelCase")]
   pub enum CatalogKind {
       Models,
       Commands,
       Config,
   }

   #[derive(Debug, Clone)]
   pub struct CatalogChangedEvent {
       pub kinds: Vec<CatalogKind>, // deduplicated, stable order: models, commands, config
       pub cwd: Option<PathBuf>,    // None = global (<agent_dir>); Some(dir) = project-scoped
       pub revision: u64,           // monotonically increasing per pool
   }
   ```
2. **Debounce:** Coalesce raw OS events for **150 ms** (resetting up to a 500 ms max-wait ceiling so continuous bulk syncs like `skillshare sync` still deliver promptly).
3. **Cache invalidation + Idle-session parking BEFORE broadcast (Decision 1-B):**
   - Invalidate affected `WorkspaceGenerationCache` buckets:
     - `Models` -> `workspace_cache.invalidate_models()`
     - `Commands` -> `workspace_cache.invalidate_commands(cwd.as_deref())` (and refresh watched skill/prompt dirs for any newly added top-level skill subdirectory)
     - `Config` -> `workspace_cache.invalidate_settings(cwd.as_deref())`
   - Run `pool.park_idle_sessions_for_catalog_change(cwd.as_deref(), exclude_session_id)`:
     - Matching live sessions (`cwd == None` matches all; `Some(dir)` matches sessions with same canonical `cwd`) that are **idle** (`entry.is_idle() && !entry.has_pending_interactions()`) are released immediately, emitting `SessionHubEvent::SessionParked` (`session/parked` on the wire).
     - Matching live sessions that are **busy/streaming** or awaiting an approval dialog are **not** interrupted; instead they are tagged with an atomic `catalog_stale = true` flag (`our call`) so the pool's idle sweeper parks them promptly once they become idle (without waiting for the full 15s idle window).
4. **Broadcast & Security Filter:**
   - `CodingMuxDispatcher::serve_stdio_mux` spawns a lightweight forwarding task subscribed to `pool.subscribe_catalog_changes()` (and aborts it cleanly on EOF/disconnect).
   - Because `session/parked` is enqueued before `catalog/changed` is broadcast, Pie transitions any affected idle controller to `.coldHydrated` (`client == nil`) before handling `catalog/changed`, ensuring subsequent `refreshModels()` / `refreshCommands()` / `refreshPermissionRules()` hit the fresh sessionless RPCs rather than a stale live session.
   - For remote constrained transports (`!self.trust.allowed_roots().is_empty()`), drop any project-scoped `CatalogChangedEvent` whose `cwd` falls outside `allowed_roots`.
   - Emit JSON-RPC 2.0 Notification (**Invalidate-then-Pull** — zero bulky catalog payloads on the wire):
     ```json
     {
       "jsonrpc": "2.0",
       "method": "catalog/changed",
       "params": {
         "kinds": ["models", "commands"],
         "cwd": "/Users/dev/Documents/project",
         "revision": 7
       }
     }
     ```
     (`cwd` is `null` or omitted for global `<agent_dir>` changes.)

---

### 5.5 Pie Client Wiring (`PieCore` + `PiCode`)

1. **`JsonRpcConnectionSupervisor` (`PieCore/Runtime/JsonRpcConnectionSupervisor.swift`)**:
   - Add typed payloads & methods:
     - `MuxCommandsCatalogPayload` + `listCommands(cwd: String?)` -> calls `commands/list`
     - `MuxConfigReadPayload` + `readConfig(cwd: String?, includeLayers: Bool)` -> calls `config/read`
     - `MuxPermissionRulesPayload` + `getPermissionRules(cwd: String?)` -> calls `permission/getRules`
     - `addPersistentPermissionRule(bucket:rule:cwd:)` / `removePersistentPermissionRule(bucket:rule:cwd:)` -> calls `permission/addRule` / `permission/removeRule` without `sessionId`
   - Handle inbound `"catalog/changed"` notification in `handleInboundLine`:
     - Parse `kinds: Set<CatalogChangeKind>`, `cwd: String?`, `revision: UInt64` and invoke `onCatalogChanged?(CatalogChangeNotification)`.
2. **`PiSessionController` (`PieCore/Session/`)**:
   - In `configureForLazyLocalMux` and `openColdHistory`:
     - Fire background `refreshModels()`, `refreshCommands()`, and `refreshPermissionRules()` in parallel (all 3 hit sessionless RPCs when `client == nil && localMuxSupervisor != nil` -> 0 sessions booted!).
   - In `refreshCommands()`: when `client == nil && localMuxSupervisor != nil`, call `mux.listCommands(cwd: projectPath)`, populate `commands` and `Self.warmCommandsByHarness[harness.id]`. When a live session later connects (`ensureLiveSubscribed`), `refreshCommands()` calls `session/getCommands` and merges any JS extension commands seamlessly.
   - In `refreshPermissionRules()` / `addPermissionRule` / `removePermissionRule`: when `client == nil && localMuxSupervisor != nil`, route reads to `mux.getPermissionRules(cwd: projectPath)` and persistent writes (`persist == true`) to sessionless `permission/addRule` / `permission/removeRule`.
   - Cold-history pending overrides (`setModel`, `setThinkingLevel`, `setPermissionMode` on parked history sessions) as specified in Section 5.3.
3. **`AppState` (`PiCode/App/AppState.swift`)**:
   - When `ensureLocalMuxStarted()` initializes `localMux`, install `localMux.onCatalogChanged`:
     - Filter by `cwd` (global `cwd == nil` affects all `.pi` controllers; project-scoped `cwd` affects controllers whose `CanonicalPath.of(projectPath) == CanonicalPath.of(cwd)`).
     - Dispatch on `@MainActor`:
       - Clear stale `warmModelsByHarness[.pi]` / `warmCommandsByHarness[.pi]` / `warmPermissionModeByHarness[.pi]` for the affected kinds.
       - On matching **cold** (`.coldHydrated`, including newly parked) `.pi` controllers:
         - `.models` -> call `refreshModels()`
         - `.commands` -> call `refreshCommands()`
         - `.config` -> call `refreshPermissionRules()` (and refresh cold defaults if unsent)
       - Matching **busy/streaming** live controllers are left uninterrupted on their current turn and will automatically refresh once parked on turn completion (or on next `refreshModels()`).
   - Update `AppState.providersDidChange()`:
     - For local `.pi` controllers backed by `localMuxSupervisor`: do **not** tear down or restart controllers; `synchronizeProviders()` writes `models.json`, which triggers `CatalogWatcher` -> idle live sessions park gracefully and `catalog/changed(kinds: ["models"])` refreshes all cold/parked controllers (and `providersDidChange()` also triggers an immediate `refreshModels()` on already-cold `.pi` controllers so UI updates with zero wait).
     - Legacy non-mux `.pi` subprocess controllers (if any) keep the existing explicit `restart()` path.

---

## 6. Verification Strategy

1. **Rust unit & integration tests (`cargo test -p pi-rpc` & `cargo test -p pi-coding --lib`)**:
   - Pool-level `WorkspaceGenerationCache` hit/invalidation across multiple `cwd`s.
   - `commands/list` returns built-in + skills + prompts without creating/booting a session; respects `allowed_roots` confinement; `session/getCommands` remains working on live sessions.
   - `config/read` returns effective settings + optional layers and never leaks API keys/secrets.
   - Sessionless `permission/getRules`, `permission/addRule(persist: true)`, `permission/removeRule(persist: true)` persist to `settings.json`, reject `persist: false` without `sessionId`, and live mux `permission/addRule(persist: true)` persists via `SettingsPermissionRuleStore`.
   - `turn/prompt` with sticky `model` + `thinkingLevel` + `permissionMode`: applies atomically before turn start, persists to subsequent turns, rejects invalid model without starting turn or mutating state, and does not abort an in-flight turn when queued.
   - `CatalogWatcher`: creating/editing `models.json`, `settings.json`, and a symlinked `skills/<name>/SKILL.md` emits debounced `catalog/changed` with exact `kinds` and `cwd` and parks matching idle live sessions (while leaving busy live sessions uninterrupted and marking them `catalog_stale`); writing `sessions.db-wal` inside `<agent_dir>` emits **zero** notifications; short-lived `CodingSessionPool::open` without `subscribe_catalog_changes()` starts **zero** watchers.
   - `domains/daemon` scope guard test (`cargo test -p pi-daemon` targeted filter): `turn/prompt` carrying `permissionMode` is rejected with `-32003 PermissionDenied` if the remote token lacks `RemoteScope::PermissionMode`.
2. **Swift unit & integration tests (`swift test` on `PieCore` + targeted `xcodebuild test` on `PiCodeTests`)**:
   - `JsonRpcMuxTests`: decode/encode `commands/list`, `config/read`, sessionless `permission/*`, `turn/prompt` overrides, and inbound `catalog/changed` notifications.
   - `ColdHistoryLazySubscribeTests`:
     - New lazy chat hydrates models, `/` commands, and permission rules with zero `session/create` calls.
     - Cold history chat switches model, thinking level, and permission mode with zero `session/subscribe` calls, then sends them on `turn/prompt` when the user hits Send.
     - Inbound `session/parked` + `catalog/changed` refreshes `availableModels` / `commands` / `permissionRules` on cold & newly parked controllers without losing transcript/draft, while busy live sessions stay uninterrupted.
3. **Live smoke test**:
   - Rebuild, sign, and install `pi-napi.darwin-arm64.node`; run `~/.local/bin/pi --mode jsonrpc-mux` and verify `commands/list`, `config/read`, `permission/getRules`, and live `catalog/changed` notification when touching a temp file in a test agent dir.

---

## 7. What's Left to the Builder

- Exact `notify` crate minor version and platform feature flags in `Cargo.toml` (ensuring macOS arm64 + Linux CI build cleanly).
- Exact internal data structures for the 150ms debounce / 500ms max-wait coalescer inside `domains/coding/src/mux/watcher.rs`.
- Whether `builtin_offline_commands()` inspects static `CommandSpec` metadata via a small trait/helper in `domains/coding` or reuses existing `FeaturesCommand` / plugin descriptor helpers.
- Exact test fixture helper scaffolding in `domains/coding/src/mux/mod.rs` and `ColdHistoryLazySubscribeTests.swift`.
