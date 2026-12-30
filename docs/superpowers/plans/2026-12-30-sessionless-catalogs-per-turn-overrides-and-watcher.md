# Sessionless Catalogs, Per-Turn Sticky Overrides, and Native Catalog Watcher Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement Option B top-level sessionless catalogs (`commands/list`, `config/read`, sessionless `permission/*`, pool-cached `model/list`), sticky per-turn overrides on `turn/prompt`, and a lazy native OS `notify` `CatalogWatcher` emitting `session/parked` + `catalog/changed` across `pi-rs-coding-mux` and `Pie`.

**Architecture:** Hoist `WorkspaceGenerationCache` into `CodingSessionPool` with bounded multi-`cwd` LRU entries and wire it into `ProductSessionFactory`, move `SettingsPermissionRuleStore` into `domains/coding`, extend `CodingMuxDispatcher` and `pi-rpc` with sessionless resource RPCs and atomic sticky `turn/prompt` overrides (plus a `RemoteScope::PermissionMode` guard in `domains/daemon/src/remote/ws.rs`), add a lazy non-recursive `notify::RecommendedWatcher` actor that parks matching idle sessions before broadcasting `catalog/changed`, and wire `PieCore` / `PiCode` to hydrate cold sessions and refresh cleanly on `catalog/changed`.

**Tech Stack:** Rust (`tokio`, `serde_json`, `notify = "8"`, `pi-rpc`, `pi-coding`, `pi-daemon`), macOS Swift (`PieCore`, `PiCode`, `Swift Testing`, `XCTest`).

**Spec:** `/path/to/workspace/pi-rs-coding-mux/docs/superpowers/specs/2026-12-29-sessionless-catalogs-per-turn-overrides-and-watcher-design.md`

## Global Constraints

- **Scope boundary:** Local `pi --mode jsonrpc-mux` + `Pie` only; do NOT wire `domains/daemon` (`daemon.sock` or `WSS /v1/ws`) for sessionless catalog RPCs or `catalog/changed`, EXCEPT the mandatory `RemoteScope::PermissionMode` guard on `turn/prompt` in `domains/daemon/src/remote/ws.rs`.
- **Zero short-lived CLI overhead:** `CatalogWatcher` must never be created during `CodingSessionPool::open()` or short-lived CLI commands (`pi -p`, `pi --version`, `pi doctor`); instantiate lazily only inside `CodingSessionPool::subscribe_catalog_changes()`.
- **No blind recursive OS watch:** Always watch exact parent directories with `RecursiveMode::NonRecursive`; canonicalize and cycle-check symlink targets via `(dev, ino)` with caps (32 workspaces, 256 watched dirs).
- **No secrets in `config/read`:** Never expose API keys, OAuth tokens, credentials, or raw environment variables.
- **macOS `pi-napi` install hygiene:** Always `rm -f` existing `.node` files before copying `libpi_napi.dylib` and run `codesign --force --sign -` to avoid arm64 SIGKILL (`exit=137`).
- **Verification scope:** Run crate-scoped tests only (`cargo test -p <crate>`), `swift test --package-path Pie/Packages/PieCore`, and targeted `xcodebuild test` suites; never run full `cargo test --workspace` on this feature branch.
- **Preserve unrelated working tree edits:** Never revert or overwrite the user's pre-existing edits in `Pie` (`SessionView.swift`, `SidecarChatView.swift`, `Stage4Tests.swift`) or concurrent work in `/path/to/workspace/pi-rs`.

## Review Focus

1. **SQLite WAL noise in `<agent_dir>`:** Frequent writes to `<agent_dir>/sessions.db-wal` and `sessions.db-shm` during active streaming must produce zero `catalog/changed` notifications and must not park idle sessions (pinned in Task 4).
2. **Symlinked skills & symlink cycles (`skillshare`):** A skill directory symlinked outside `<agent_dir>/skills` must emit `catalog/changed(kinds: ["commands"])` when its target `SKILL.md` is edited, and a cyclic symlink back to an ancestor must not panic, hang, or exceed the directory watch cap (pinned in Task 4).
3. **Zero partial mutation on invalid `turn/prompt` overrides:** Sending `turn/prompt` with a valid `permissionMode` + an unknown `model` (or invalid `thinkingLevel`) must fail before mutating `permissionMode`, `model`, or starting a turn (pinned in Task 3).
4. **Cold-history pending override stability across `session/subscribe`:** Changing model/thinking/permission on a parked cold history session and hitting Send must keep the user's chosen values intact when `session/subscribe` applies the server's older snapshot, and restore/roll back cleanly if `turn/prompt` fails (pinned in Task 7).
5. **Remote security boundaries (`allowed_roots` with omitted `cwd` & `ws.rs` `permissionMode` escalation):** Calling sessionless `model/list` / `commands/list` / `config/read` / `permission/getRules` without `cwd` when `base_config.cwd` is outside `allowed_roots` must return `-32003 PermissionDenied` (pinned in Task 2), and a remote WS client with `SessionWrite` but without `PermissionMode` calling `turn/prompt` with `permissionMode` must return `-32003 PermissionDenied` (pinned in Task 3).

---

### Task 1: Pool-Level `WorkspaceGenerationCache` LRU & `SettingsPermissionRuleStore` in `pi-coding`

**Files:**
- Modify: `pi-rs-coding-mux/domains/coding/src/cache.rs`
- Modify: `pi-rs-coding-mux/domains/coding/src/generation/mod.rs:120-230`
- Modify: `pi-rs-coding-mux/domains/coding/src/host/settings.rs`
- Modify: `pi-rs-coding-mux/domains/coding/src/mux/mod.rs:955-1080, 3680-3755`
- Modify: `pi-rs-coding-mux/apps/pi-cli/src/lib.rs:585-620`

**Interfaces:**
- Produces:
  - `WorkspaceGenerationCache`: bounded 8-entry LRU slots for `settings`, `skills`, and `prompts` (keyed by existing cache keys/options) plus `pub(crate) fn invalidate_models(&self)`, `pub(crate) fn invalidate_commands(&self, cwd: Option<&Path>)`, `pub(crate) fn invalidate_settings(&self, cwd: Option<&Path>)`, and `pub(crate) fn watched_command_roots_for(&self, cwd: &Path) -> Vec<PathBuf>` (returns unique watched skill & prompt dirs for watcher registration).
  - `ProductSessionFactory::with_workspace_cache(self, cache: Arc<WorkspaceGenerationCache>) -> Self`
  - `pi_coding::host::settings::SettingsPermissionRuleStore(pub SettingsManager)` implementing `pi_agent::permissions::InteractiveRuleStore`
  - `CodingSessionPool::workspace_cache(&self) -> &Arc<WorkspaceGenerationCache>`

- [ ] **Step 1: Write failing unit tests for multi-`cwd` cache LRU, explicit invalidation, and live mux permission rule persistence**

Add tests in `domains/coding/src/cache.rs` (`multi_cwd_lru_preserves_distinct_projects_and_invalidates_selectively`) and `domains/coding/src/mux/mod.rs` (`live_mux_permission_add_rule_persists_to_settings_json`):
- Cache test: load settings/skills/prompts for two distinct `cwd` directories `proj_a` and `proj_b`, assert both stay cached without evicting each other, call `invalidate_commands(Some(&proj_a))` and verify only `proj_a` reloads while `proj_b` hits cache, then call `invalidate_models()` and verify provider cache clears.
- Mux test: create a session in `CodingSessionPool::open_local`, send `add_permission_rule(allow, "Bash(git status)", persist: true)`, and assert `<agent_dir>/settings.json` now contains `"Bash(git status)"` under `permissions.allow`.

- [ ] **Step 2: Run targeted tests to verify RED failure**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib multi_cwd_lru_preserves_distinct_projects_and_invalidates_selectively`  
Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib live_mux_permission_add_rule_persists_to_settings_json`  
Expected: FAIL (missing `invalidate_*` methods and `settings.json` missing persisted rule).

- [ ] **Step 3: Upgrade `WorkspaceGenerationCache` to bounded 8-entry per-`cwd` LRU with invalidation helpers**

In `domains/coding/src/cache.rs`:
- Replace single `Mutex<Option<CachedSettings>>`, `Mutex<Option<CachedSkills>>`, `Mutex<Option<CachedPrompts>>` fields with `Mutex<Vec<Cached*>>` capped at 8 entries (move hit to back, evict index 0 on overflow).
- Add `invalidate_models(&self)` (clears `builtin_providers` & `codex_credentials`), `invalidate_commands(&self, cwd: Option<&Path>)` (clears matching `cwd` or all entries from `skills` & `prompts`), and `invalidate_settings(&self, cwd: Option<&Path>)` (clears matching `cwd` or all entries from `settings`).
- Add `watched_command_roots_for(&self, cwd: &Path) -> Vec<PathBuf>` returning unique directories from cached `skills` and `prompts` entries matching `cwd`.

- [ ] **Step 4: Wire `workspace_cache` into `CodingSessionPool` & `ProductSessionFactory`, and move `SettingsPermissionRuleStore` into `domains/coding`**

- Add `pub struct SettingsPermissionRuleStore(pub SettingsManager)` + `impl InteractiveRuleStore for SettingsPermissionRuleStore` in `domains/coding/src/host/settings.rs` (re-export from `domains/coding/src/lib.rs` so `apps/pi-cli/src/lib.rs` imports and reuses it instead of defining a private duplicate).
- In `domains/coding/src/generation/mod.rs`, add `pub(crate) fn with_workspace_cache(mut self, cache: Arc<WorkspaceGenerationCache>) -> Self`.
- In `domains/coding/src/mux/mod.rs`, store `workspace_cache: Arc<WorkspaceGenerationCache>` on `CodingSessionPool`, attach `.with_rule_store(Arc::new(SettingsPermissionRuleStore(self.settings.clone())))` in `build_permission_controller`, and pass `.with_workspace_cache(Arc::clone(&self.workspace_cache))` in `build_session_manager`.

- [ ] **Step 5: Run tests to verify GREEN**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib && cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-cli --lib`  
Expected: PASS (0 failures, 0 warnings).

- [ ] **Step 6: Commit Task 1**

```bash
git -C /path/to/workspace/pi-rs-coding-mux add domains/coding/src/cache.rs domains/coding/src/generation/mod.rs domains/coding/src/host/settings.rs domains/coding/src/lib.rs domains/coding/src/mux/mod.rs apps/pi-cli/src/lib.rs
git -C /path/to/workspace/pi-rs-coding-mux commit -m "feat(coding): share pool WorkspaceGenerationCache and persist mux permission rules"
```

---

### Task 2: Top-Level Sessionless `commands/list`, `config/read`, and `permission/*` RPCs (Option B)

**Files:**
- Modify: `pi-rs-coding-mux/domains/coding/src/mux/mod.rs`
- Modify: `pi-rs-coding-mux/domains/coding/src/mux/jsonrpc_router.rs:115-210, 640-685`
- Modify: `pi-rs-coding-mux/domains/coding/src/host/disk_bridge.rs` (reuse shared `workspace_cache` in `load_offline_model_catalog_specs_cached`)

**Interfaces:**
- Consumes: Task 1's `CodingSessionPool::workspace_cache()`, `SettingsPermissionRuleStore`, `WorkspaceGenerationCache::invalidate_settings`.
- Produces:
  - `CodingSessionPool::list_offline_commands(&self, cwd: Option<PathBuf>) -> Result<Value, MuxError>`
  - `CodingSessionPool::read_offline_config(&self, cwd: Option<PathBuf>, include_layers: bool) -> Result<Value, MuxError>`
  - `CodingSessionPool::get_offline_permission_rules(&self, cwd: Option<PathBuf>) -> Result<Value, MuxError>`
  - `CodingSessionPool::mutate_offline_permission_rule(&self, bucket: PermissionRuleBucket, rule: &str, add: bool) -> Result<Value, MuxError>`
  - JSON-RPC routes on `CodingMuxDispatcher`:
    - `commands/list` (sessionless when `sessionId` omitted; delegates to live `get_commands` when `sessionId` provided)
    - `config/read` (sessionless; optional `cwd`, `includeLayers`)
    - `permission/getRules`, `permission/addRule`, `permission/removeRule` (sessionless when `sessionId` omitted; writes require `trust.is_local_trusted()` and `persist != false`)
    - `model/list` (effective `cwd` confinement fixed when `cwd` is omitted)
    - `initialize` capabilities: `"sessionlessCatalogs": true`, `"perTurnOverrides": true`, `"catalogChangeNotifications": true`.

- [ ] **Step 1: Write failing tests covering all sessionless methods and Review Focus #5**

Add tests in `domains/coding/src/mux/mod.rs`:
- `sessionless_commands_list_returns_builtin_skills_and_prompts_without_booting_session`: creates `<agent_dir>/skills/demo-skill/SKILL.md` and `<cwd>/.pi/prompts/review.md`, calls `CodingMuxDispatcher::dispatch_interactive_request("commands/list", &json!({ "cwd": cwd }))`, asserts `live_session_count() == 0`, `includesExtensions == false`, `complete == false`, commands contain `features` (`source: "extension"`), `review` (`source: "prompt"`), and `skill:demo-skill` (`source: "skill"`) in exact sort order (`extension` -> `prompt` -> `skill`).
- `sessionless_config_read_returns_effective_settings_and_layers_without_leaking_secrets`: writes API keys in `auth.json`/`models.json` and settings in global + project `settings.json`, calls `config/read` with `includeLayers: true`, asserts `effective.{defaultProvider,defaultModel,defaultThinkingLevel,permissionMode,permissionRules,autoCompaction,autoRetry,steeringMode,followUpMode,scopedModels}` and `layers` match, and serialized JSON contains zero secret substrings.
- `sessionless_permission_rules_read_and_persist_mutations_enforcing_trust_and_persist_flag`: tests `permission/getRules`, `permission/addRule(persist: true)`, `permission/removeRule(persist: true)` without `sessionId`; asserts `persist: false` without `sessionId` returns `-32602 InvalidParams`; asserts `RemoteConfined` calling sessionless `permission/addRule` returns `-32003 PermissionDenied`.
- `sessionless_methods_reject_omitted_cwd_outside_allowed_roots` (**Review Focus #5**): constructs `CodingMuxDispatcher` with `TransportTrust::RemoteConfined { allowed_roots: vec![other_dir] }` where `pool.base_config().cwd` is outside `other_dir`; calls `model/list`, `commands/list`, `config/read`, and `permission/getRules` with `{}` (no `cwd`); asserts all 4 return `-32003 PermissionDenied`.

- [ ] **Step 2: Run targeted tests to verify RED failure**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib sessionless_`  
Expected: FAIL (unimplemented methods / missing confinement).

- [ ] **Step 3: Implement offline catalog/config/permission methods on `CodingSessionPool`**

- Add helper `resolve_effective_cwd(&self, cwd: Option<PathBuf>) -> PathBuf` and `ensure_effective_cwd_allowed(cwd: Option<PathBuf>, base_cwd: &Path, trust: &TransportTrust) -> Result<PathBuf, JsonRpcError>`.
- Implement `list_offline_commands`: loads `SettingsSnapshot` & `GenerationSettings` via `self.workspace_cache`, builds `SkillLoaderOptions` (`crate::skills::runtime_skill_options`) and `PromptTemplateLoaderOptions` (`crate::generation::composition::runtime_prompt_template_options` — make `pub(crate)`), loads via `workspace_cache.load_skills` + `workspace_cache.load_prompts`, adds static built-in command specs (`FeaturesCommand::new(...)` spec), sorts by `(CommandSource::Extension, Prompt, Skill)` then name, returns `{ commands, complete: false, includesExtensions: false, diagnostics }`.
- Implement `read_offline_config`: loads `SettingsSnapshot` via `self.workspace_cache`, evaluates `project_trust`, projects non-secret `effective` fields and optional `layers` (`global`, `workspace` if present, `project`).
- Implement `get_offline_permission_rules` and `mutate_offline_permission_rule` (using `SettingsManager::add_global_permission_rule` / `remove_global_permission_rule`, calling `workspace_cache.invalidate_settings(None)`, and returning `{ added|removed, rules }`).
- Update `list_offline_models` to reuse `self.workspace_cache.load_settings(...)`.

- [ ] **Step 4: Wire routes & capabilities in `domains/coding/src/mux/jsonrpc_router.rs`**

- Add dispatch arms in `dispatch_interactive_request`:
  - `"commands/list"` (sessionless if `sessionId` absent/empty; otherwise delegate to live `get_commands` and attach `includesExtensions: true, complete: true`)
  - `"config/read"`
  - `"permission/getRules"`, `"permission/addRule"`, `"permission/removeRule"` when `sessionId` absent/empty
  - Fix `"model/list"` handler to always validate `effective_cwd` via `ensure_effective_cwd_allowed`.
- Advertise `"sessionlessCatalogs": true`, `"perTurnOverrides": true`, `"catalogChangeNotifications": true` in `build_initialize_result()`.

- [ ] **Step 5: Run tests to verify GREEN**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib`  
Expected: PASS (all existing + 4 new sessionless tests pass, 0 warnings).

- [ ] **Step 6: Commit Task 2**

```bash
git -C /path/to/workspace/pi-rs-coding-mux add domains/coding/src/generation/composition.rs domains/coding/src/host/disk_bridge.rs domains/coding/src/mux/mod.rs domains/coding/src/mux/jsonrpc_router.rs
git -C /path/to/workspace/pi-rs-coding-mux commit -m "feat(mux): add sessionless commands/list, config/read, and permission rules RPCs"
```

---

### Task 3: Sticky Per-Turn Overrides on `turn/prompt` (`pi-rpc`) + `ws.rs` Scope Guard (`pi-daemon`)

**Files:**
- Modify: `pi-rs-coding-mux/crates/pi-rpc/src/schema.rs:310-325`
- Modify: `pi-rs-coding-mux/crates/pi-rpc/src/rpc.rs:50-80, 690-715, 1215-1240, 1510-1545`
- Modify: `pi-rs-coding-mux/domains/daemon/src/remote/ws.rs:828-850, 1925-1955`

**Interfaces:**
- Produces:
  - Extended `pi_rpc::schema::RpcCommand::Prompt` with optional `#[serde(default, skip_serializing_if = "Option::is_none")]`:
    - `model: Option<String>` (`"provider/modelId"` or unique raw `"modelId"`)
    - `thinking_level: Option<RpcThinkingLevel>` (wire camelCase `thinkingLevel`)
    - `permission_mode: Option<RpcPermissionMode>` (wire camelCase `permissionMode`)
  - Atomic validation + sticky application in `pi_rpc::rpc::handle_command` before `start_prompt`: order `permissionMode` -> `model` -> `thinkingLevel`.
  - Remote WS guard: `turn/prompt` carrying non-null `permissionMode` requires both `RemoteScope::SessionWrite` and `RemoteScope::PermissionMode`.

- [ ] **Step 1: Write failing tests for sticky overrides, zero partial mutation (Review Focus #3), and `ws.rs` scope guard (Review Focus #5)**

- In `crates/pi-rpc/src/rpc.rs` (or `crates/pi-rpc/src/ui/connection_tests.rs`):
  - `prompt_sticky_overrides_apply_permission_model_thinking_and_persist`: sends `prompt` with `model`, `thinkingLevel`, and `permissionMode`, verifies all 3 update session state and persist into the next `prompt` that omits them.
  - `prompt_invalid_model_override_fails_without_mutating_permission_mode_or_starting_turn` (**Review Focus #3**): sends `prompt` with valid `permissionMode: "acceptEdits"` and unknown `model: "nonexistent/foo"`, asserts command returns error, `permissions.mode()` remains `Default` (unmutated), and message count remains 0.
- In `domains/daemon/src/remote/ws.rs` unit tests:
  - `prompt_with_permission_mode_requires_permission_mode_scope` (**Review Focus #5**): asserts a helper `required_scopes_for_rpc_command(&json!({"type":"prompt","message":"hi","permissionMode":"bypass"}))` requires both `RemoteScope::SessionWrite` and `RemoteScope::PermissionMode`, while plain `prompt` without `permissionMode` requires only `RemoteScope::SessionWrite`.

- [ ] **Step 2: Run targeted tests to verify RED failure**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-rpc --lib prompt_invalid_model_override`  
Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-daemon --lib prompt_with_permission_mode_requires_permission_mode_scope`  
Expected: FAIL.

- [ ] **Step 3: Implement sticky overrides in `crates/pi-rpc/src/schema.rs` & `crates/pi-rpc/src/rpc.rs`**

- Add `model`, `thinking_level`, `permission_mode` optional fields to `schema::RpcCommand::Prompt` and internal `rpc::RpcCommand::Prompt` (preserving v1/v2 conversion in `rpc.rs`).
- Add helper `apply_prompt_sticky_overrides(session, permissions, event_output, ui_bridge, model, thinking_level, permission_mode)` called in `handle_command(RpcCommand::Prompt { .. })` BEFORE `start_prompt`:
  1. **Validate first (no side effects):** if `permission_mode.is_some()` check `permissions.is_some()`; if `model.is_some()` resolve `(provider, model_id)` against `session.catalog().available_models()` (exact `provider/id` split on first `/`, falling back to unique `id` match; error on missing/ambiguous).
  2. **Apply in dependency order:** `permission_mode` (calling `ctrl.set_mode` + emitting `session/permissionModeChanged` / `permission_mode_changed` if changed) -> `model` (if changed, `session.config().set_model_with_hooks(provider, model_id).await?`) -> `thinking_level` (`session.config().set_thinking_level(level).await?`).
- Note on `PromptReceipt` ordering: move receipt invocation strictly inside `start_prompt` (already true) so validation failure returns an error response instead of sending a premature `"started"` receipt.

- [ ] **Step 4: Add `RemoteScope::PermissionMode` guard in `domains/daemon/src/remote/ws.rs`**

- Add `required_scopes_for_rpc_command(command: &Value) -> Vec<RemoteScope>` (keeping `required_scope_for_rpc_command` delegating if any tests call it directly) so `type == "prompt"` with non-null `permissionMode` requires both `RemoteScope::SessionWrite` and `RemoteScope::PermissionMode`, and check every required scope in the WS dispatch handler before spawning execution.

- [ ] **Step 5: Run tests to verify GREEN**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-rpc --lib && cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-daemon --lib prompt_with_permission_mode_requires_permission_mode_scope`  
Expected: PASS (0 failures, 0 warnings).

- [ ] **Step 6: Commit Task 3**

```bash
git -C /path/to/workspace/pi-rs-coding-mux add crates/pi-rpc/src/schema.rs crates/pi-rpc/src/rpc.rs domains/daemon/src/remote/ws.rs
git -C /path/to/workspace/pi-rs-coding-mux commit -m "feat(rpc): support sticky per-turn overrides on turn/prompt with daemon scope guard"
```

---

### Task 4: Native `notify` `CatalogWatcher`, Idle-Session Parking, and `catalog/changed` Forwarding

**Files:**
- Modify: `pi-rs-coding-mux/domains/coding/Cargo.toml` (add `notify = "8"`)
- Create: `pi-rs-coding-mux/domains/coding/src/mux/watcher.rs`
- Modify: `pi-rs-coding-mux/domains/coding/src/mux/mod.rs` (lazy `catalog_watcher`, `catalog_stale` on `InteractiveSessionEntry`, `park_idle_sessions_for_catalog_change`, sweeper stale check, `subscribe_catalog_changes`, emit on permission writes)
- Modify: `pi-rs-coding-mux/domains/coding/src/mux/jsonrpc_router.rs` (forward `catalog/changed` in `serve_stdio_mux`, enforce `allowed_roots` on remote events, write-through notify on live `permission/addRule` & `permission/removeRule` with `persist: true`)

**Interfaces:**
- Consumes: Task 1's `WorkspaceGenerationCache` (`invalidate_*`, `watched_command_roots_for`, `FileStamp`), Task 2's sessionless handlers.
- Produces:
  - `CatalogKind` (`Models`, `Commands`, `Config`, `#[serde(rename_all = "camelCase")]`)
  - `CatalogChangedEvent { pub kinds: Vec<CatalogKind>, pub cwd: Option<PathBuf>, pub revision: u64 }`
  - `CodingSessionPool::subscribe_catalog_changes(&self) -> broadcast::Receiver<CatalogChangedEvent>` (lazily starts `CatalogWatcher` on first call)
  - `CodingSessionPool::register_watched_workspace(&self, cwd: &Path)` (fire-and-forget async send to watcher if active)
  - `CodingSessionPool::park_idle_sessions_for_catalog_change(&self, cwd: Option<&Path>, exclude_session_id: Option<&str>) -> usize`
  - `CodingSessionPool::notify_catalog_changed(&self, kinds: Vec<CatalogKind>, cwd: Option<PathBuf>, exclude_session_id: Option<&str>)` (invalidates cache, parks matching idle sessions, broadcasts `CatalogChangedEvent`)
  - Outbound JSON-RPC 2.0 notification on stdio mux: `{"jsonrpc":"2.0","method":"catalog/changed","params":{"kinds":[...],"cwd":...,"revision":N}}`.

- [ ] **Step 1: Write failing tests covering watcher behavior and Review Focus #1 & #2**

Create tests in `domains/coding/src/mux/watcher.rs` and `domains/coding/src/mux/mod.rs`:
- `pool_open_does_not_start_catalog_watcher_until_subscribed`: asserts `pool.is_catalog_watcher_started() == false` after `CodingSessionPool::open_local`, and `true` only after `subscribe_catalog_changes()`.
- `watcher_emits_catalog_changed_for_models_settings_and_ignores_sqlite_wal` (**Review Focus #1**): subscribes to `pool.subscribe_catalog_changes()`, writes `<agent_dir>/sessions.db-wal` 5 times rapidly, asserts NO event arrives within 350 ms; then atomically replaces `<agent_dir>/models.json` (temp + rename) and asserts `CatalogChangedEvent` arrives with `kinds == [CatalogKind::Models]` and `cwd == None`.
- `watcher_handles_symlinked_skill_and_cyclic_symlink_without_error` (**Review Focus #2**): creates an external dir `/tmp/.../ext-skill/SKILL.md`, symlinks `<agent_dir>/skills/linked-skill -> ext-skill`, plus creates a cyclic symlink `<agent_dir>/skills/loop -> <agent_dir>/skills`; calls `list_offline_commands(Some(cwd))` to register watched roots; edits `ext-skill/SKILL.md`; asserts `CatalogChangedEvent` arrives with `CatalogKind::Commands` and watcher directory count stays strictly bounded (`<= 256`).
- `catalog_change_parks_idle_live_session_before_broadcast_and_marks_busy_session_stale`: creates a live idle session on `cwd`, subscribes to both session hub and `subscribe_catalog_changes()`, triggers `notify_catalog_changed([Models], None, None)`, asserts `SessionHubEvent::SessionParked` is received before `CatalogChangedEvent`, and asserts a session marked `catalog_stale` is immediately swept once idle by `evict_idle_sessions()`.

- [ ] **Step 2: Add `notify = "8"` to `domains/coding/Cargo.toml` and run targeted tests to verify RED failure**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib watcher`  
Expected: FAIL (`watcher.rs` / `subscribe_catalog_changes` not implemented yet).

- [ ] **Step 3: Implement `CatalogWatcher` in `domains/coding/src/mux/watcher.rs`**

Key algorithm details pinned by spec:
- Single `notify::RecommendedWatcher` owned by a background Tokio task driven by an `mpsc::UnboundedReceiver<WatcherCmd>` (`RegisterWorkspace { cwd, extra_dirs }`, `Shutdown`) and an `mpsc::UnboundedReceiver<notify::Result<notify::Event>>`.
- Watch ONLY non-recursive parent directories (`RecursiveMode::NonRecursive`):
  - Global roots: `<agent_dir>`, `<agent_dir>/skills`, `<agent_dir>/prompts`, plus canonicalized immediate child dirs of skills/prompts (resolved symlink targets included, deduplicated by `(dev, ino)` to defeat cycles, capped at 256 total watched dirs across a 32-workspace LRU; evicting oldest workspace unwatches its exclusive dirs).
- Filename/path allowlist classifier BEFORE debounce:
  - In `<agent_dir>`: ONLY `models.json`, `models-store.json`, `auth.json` -> `Models`; `settings.json`, `workspaces.json` -> `[Config, Models]`; entries under `skills/` or `prompts/` -> `Commands`. Everything else (including `sessions.db`, `sessions.db-wal`, `sessions.db-shm`, `sessions/**`) is **dropped immediately**.
  - In workspace `<cwd>/.pi`: `settings.json` -> `[Config, Models]` (scoped to `Some(cwd)`); `skills/**`, `prompts/**`, `<cwd>/.agents/skills/**` -> `Commands` (scoped to `Some(cwd)`).
- Coalescing debounce: 150 ms quiet window with 500 ms max-wait ceiling.
- Before emitting: confirm via `FileStamp` snapshot (for known config files or dir mtimes) that something actually changed; if `Commands` changed, re-scan top-level `skills/` & `prompts/` subdirs to register any newly added skill directory; call `pool_callback` to invalidate cache, park matching idle sessions, and broadcast `CatalogChangedEvent` with monotonically incremented `revision`.

- [ ] **Step 4: Wire `CatalogWatcher`, `catalog_stale`, and `serve_stdio_mux` forwarding in `mux/mod.rs` & `mux/jsonrpc_router.rs`**

- Add `catalog_stale: AtomicBool` + `mark_catalog_stale()` / `is_catalog_stale()` on `InteractiveSessionEntry`; update `sweep_idle_sessions_once` to park stale idle entries immediately (without waiting for `focused_idle` / `unfocused_idle`).
- Implement `park_idle_sessions_for_catalog_change` and `notify_catalog_changed` on `CodingSessionPool` (holding `open_lock` consistently with `sweep_idle_sessions_once`, calling `entry.park()` before sending `CatalogChangedEvent`).
- In `CodingSessionPool::list_offline_models`, `list_offline_commands`, `read_offline_config`, `get_offline_permission_rules`: call `self.register_watched_workspace(&effective_cwd)`.
- In `CodingSessionPool::mutate_offline_permission_rule` and in `jsonrpc_router.rs` after live `permission/addRule` / `permission/removeRule` with `persist: true`: invoke `notify_catalog_changed(vec![CatalogKind::Config], None, caller_session_id)`.
- In `CodingMuxDispatcher::serve_stdio_mux`: spawn a forwarding task reading `dispatcher.pool.subscribe_catalog_changes()`, filtering project-scoped `cwd` against `self.trust.allowed_roots()`, and enqueueing `catalog/changed` notifications; abort cleanly on EOF/shutdown.
- On `CodingSessionPool::drop()` and `shutdown_all()`: send `WatcherCmd::Shutdown`.

- [ ] **Step 5: Run tests to verify GREEN**

Run: `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib`  
Expected: PASS (all existing + 4 watcher/parking tests pass, 0 warnings).

- [ ] **Step 6: Commit Task 4**

```bash
git -C /path/to/workspace/pi-rs-coding-mux add Cargo.lock domains/coding/Cargo.toml domains/coding/src/mux/watcher.rs domains/coding/src/mux/mod.rs domains/coding/src/mux/jsonrpc_router.rs
git -C /path/to/workspace/pi-rs-coding-mux commit -m "feat(mux): add lazy native notify CatalogWatcher with idle-session parking and catalog/changed push"
```

---

### Task 5: Rebuild, Sign, Install `pi-napi`, and Live Smoke-Test `pi --mode jsonrpc-mux`

**Files:**
- Binary targets: `~/.local/lib/pi/pi-napi.darwin-arm64.node`, `pi-rs-coding-mux/packages/pi/pi-napi.darwin-arm64.node`, `pi-rs/packages/pi/pi-napi.darwin-arm64.node`

- [ ] **Step 1: Build release `pi-napi` and install with unlink + ad-hoc sign**

```bash
cargo build --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml --release -p pi-napi
SRC=/path/to/workspace/pi-rs-coding-mux/target/release/libpi_napi.dylib
for DEST in \
  "$HOME/.local/lib/pi/pi-napi.darwin-arm64.node" \
  "/path/to/workspace/pi-rs-coding-mux/packages/pi/pi-napi.darwin-arm64.node" \
  "/path/to/workspace/pi-rs/packages/pi/pi-napi.darwin-arm64.node"; do
  rm -f "$DEST" && cp "$SRC" "$DEST" && codesign --force --sign - "$DEST"
done
```

- [ ] **Step 2: Smoke-test live `~/.local/bin/pi --mode jsonrpc-mux`**

Run a short Python/node stdio smoke script against `~/.local/bin/pi --mode jsonrpc-mux` (using a temp `PI_CODING_AGENT_DIR` so `~/.pi/agent` is untouched):
1. `initialize` -> assert `capabilities.sessionlessCatalogs == true`, `perTurnOverrides == true`, `catalogChangeNotifications == true`.
2. `commands/list` -> assert `includesExtensions == false` and skills/prompts returned in <50 ms.
3. `config/read` with `includeLayers: true` -> assert `effective` and `layers` returned.
4. `permission/getRules` -> assert `mode` and `rules` returned.
5. Atomically update temp `models.json` -> assert inbound `catalog/changed` notification with `kinds: ["models"]` arrives within 1 s.
6. Verify `~/.local/bin/pi --version` exits 0 cleanly.

Expected: All 6 checks pass with exit code 0.

---

### Task 6: `PieCore` Protocol & `JsonRpcConnectionSupervisor` Sessionless APIs + `catalog/changed`

**Files:**
- Modify: `Pie/Packages/PieCore/Sources/PieCore/Models/RPCModels.swift` (`RPCCommand.prompt` optional `model`, `thinkingLevel`, `permissionMode`)
- Modify: `Pie/Packages/PieCore/Sources/PieCore/Runtime/JsonRpcTransport.swift` (`JsonRpcCodec.mapRPCCommand` serializing prompt overrides)
- Modify: `Pie/Packages/PieCore/Sources/PieCore/Runtime/JsonRpcConnectionSupervisor.swift` (`CatalogChangeKind`, `CatalogChangeNotification`, `MuxCommandsCatalogPayload`, `MuxConfigReadPayload`, `MuxPermissionRulesPayload`, `listCommands`, `readConfig`, `getPermissionRules`, `addPersistentPermissionRule`, `removePersistentPermissionRule`, `onCatalogChanged`)
- Test: `Pie/Packages/PieCore/Tests/PieCoreTests/JsonRpcMuxTests.swift`

**Interfaces:**
- Consumes: Task 2–4 JSON-RPC wire contracts.
- Produces:
  - `RPCCommand.prompt(message: String, images: [RPCImage] = [], blobIds: [String] = [], behavior: StreamingBehavior? = nil, model: String? = nil, thinkingLevel: String? = nil, permissionMode: PiPermissionMode? = nil)`
  - `public enum CatalogChangeKind: String, Hashable, Sendable { case models, commands, config }`
  - `public struct CatalogChangeNotification: Equatable, Sendable { public let kinds: Set<CatalogChangeKind>; public let cwd: String?; public let revision: UInt64 }`
  - `JsonRpcConnectionSupervisor`:
    - `public var onCatalogChanged: (@Sendable (CatalogChangeNotification) -> Void)?`
    - `public func listCommands(cwd: String? = nil) async throws -> MuxCommandsCatalogPayload`
    - `public func readConfig(cwd: String? = nil, includeLayers: Bool = false) async throws -> MuxConfigReadPayload`
    - `public func getPermissionRules(cwd: String? = nil) async throws -> MuxPermissionRulesPayload`
    - `public func addPersistentPermissionRule(bucket: PiPermissionRuleBucket, rule: String) async throws -> PiPermissionRuleSet`
    - `public func removePersistentPermissionRule(bucket: PiPermissionRuleBucket, rule: String) async throws -> PiPermissionRuleSet`

- [ ] **Step 1: Write failing tests in `Pie/Packages/PieCore/Tests/PieCoreTests/JsonRpcMuxTests.swift`**

Add tests:
- `testPromptCommandEncodesOptionalStickyOverridesOnlyWhenPresent`: asserts `JsonRpcCodec.mapRPCCommand` omits `model`/`thinkingLevel`/`permissionMode` when nil, and serializes them accurately when provided.
- `testSessionlessCommandsConfigPermissionRPCsAndCatalogChangedNotification`: drives `JsonRpcConnectionSupervisor` with stub transport answering `commands/list`, `config/read`, `permission/getRules`, `permission/addRule`, and injecting inbound `{"jsonrpc":"2.0","method":"catalog/changed","params":{"kinds":["models","commands"],"cwd":"/tmp/proj","revision":5}}`; asserts decoded payloads and `onCatalogChanged` invocation.

- [ ] **Step 2: Run `PieCore` tests to verify RED failure**

Run: `swift test --package-path /path/to/workspace/Pie/Packages/PieCore`  
Expected: FAIL (compile error on missing types/methods).

- [ ] **Step 3: Implement `RPCModels.swift`, `JsonRpcTransport.swift`, and `JsonRpcConnectionSupervisor.swift` additions**

- Extend `RPCCommand.prompt` with defaulted optional `model`, `thinkingLevel`, `permissionMode` (so all existing call sites remain source-compatible).
- Encode those optional fields in `JsonRpcCodec.mapRPCCommand` (and `RPCCommand.jsonPayload` if used by non-mux clients).
- Add the typed payload structs, sessionless supervisor methods, and `"catalog/changed"` handling in `JsonRpcConnectionSupervisor.handleInboundLine` (dispatching `onCatalogChanged`).

- [ ] **Step 4: Run `PieCore` tests to verify GREEN**

Run: `swift test --package-path /path/to/workspace/Pie/Packages/PieCore`  
Expected: PASS (52/52+ tests pass, 0 failures).

- [ ] **Step 5: Commit Task 6**

```bash
git -C /path/to/workspace/Pie add Packages/PieCore/Sources/PieCore/Models/RPCModels.swift Packages/PieCore/Sources/PieCore/Runtime/JsonRpcTransport.swift Packages/PieCore/Sources/PieCore/Runtime/JsonRpcConnectionSupervisor.swift Packages/PieCore/Tests/PieCoreTests/JsonRpcMuxTests.swift
git -C /path/to/workspace/Pie commit -m "feat(PieCore): add sessionless catalog RPCs, prompt sticky overrides, and catalog/changed handler"
```

---

### Task 7: `PiSessionController` Cold Hydration & Cold-History Sticky Overrides

**Files:**
- Modify: `Pie/Packages/PieCore/Sources/PieCore/Session/PiSessionController.swift`
- Modify: `Pie/Packages/PieCore/Sources/PieCore/Session/PiSessionController+Workspace.swift`
- Modify: `Pie/Packages/PieCore/Sources/PieCore/Session/PiSessionController+Commands.swift`
- Modify: `Pie/Packages/PieCore/Sources/PieCore/Session/PiSessionController+Streaming.swift` (preserve pending cold overrides inside `applyMuxSnapshot`)

**Interfaces:**
- Consumes: Task 6's `JsonRpcConnectionSupervisor` sessionless APIs and `RPCCommand.prompt` sticky override parameters.
- Produces:
  - `PiSessionController`:
    - `var isColdLocalMux: Bool`
    - Pending cold-history overrides (`pendingColdModelOverride`, `pendingColdThinkingOverride`, `pendingColdPermissionOverride`) flushed on `send(...)` via `RPCCommand.prompt(...)`
    - Sessionless `refreshCommands()`, `refreshPermissionRules()`, `addPermissionRule(persist: true)`, `removePermissionRule(persist: true)` when `isColdLocalMux`
    - Parallel cold hydration (`refreshModels()`, `refreshCommands()`, `refreshPermissionRules()`) on `configureForLazyLocalMux` and `openColdHistory`
    - `public func applyCatalogChange(_ change: CatalogChangeNotification)` helper for `AppState` to refresh cold/parked controllers cleanly.

- [ ] **Step 1: Write failing tests in `Pie/PiCodeTests/ColdHistoryLazySubscribeTests.swift` (including Review Focus #4)**

Add/extend tests:
- `testNewLazyLocalMuxSessionHydratesCommandsAndPermissionRulesWithoutCreatingSession`: asserts `configureForLazyLocalMux` populates `availableModels`, `commands` (including `/skill:` items), and `permissionRules` while `session/create` count stays 0.
- `testColdHistorySessionOverridesModelThinkingPermissionWithoutSubscribingAndFlushesOnPrompt` (**Review Focus #4**): opens cold history (`openColdHistory`), calls `setModel`, `setThinkingLevel`, `setPermissionMode`; asserts `session/subscribe` count stays **0**; then calls `send(text: "hello")` where stub `session/subscribe` returns an *older* snapshot model/thinking/permission; asserts UI never loses the pending selection and `turn/prompt` carries `model`, `thinkingLevel`, and `permissionMode` (and clears pending overrides after success; also test a second case where `turn/prompt` throws and pending overrides are preserved / rolled back cleanly).

- [ ] **Step 2: Run targeted `ColdHistoryLazySubscribeTests` to verify RED failure**

Run: `xcodebuild -project /path/to/workspace/Pie/PiCode.xcodeproj -scheme PiCode -destination 'platform=macOS' -only-testing:PiCodeTests/ColdHistoryLazySubscribeTests test`  
Expected: FAIL (`session/subscribe` fired prematurely on `setModel` and `commands`/`permissionRules` remained empty).

- [ ] **Step 3: Implement cold hydration, sessionless commands/permissions, and cold-history pending overrides in `PieCore`**

- In `PiSessionController.swift`:
  - Add `var isColdLocalMux: Bool { connection == .coldHydrated && client == nil && localMuxSupervisor != nil }`.
  - Add `pendingColdModelOverride: PiModel?`, `pendingColdThinkingOverride: String?`, `pendingColdPermissionOverride: PiPermissionMode?`.
  - In `configureForLazyLocalMux` and `openColdHistory`: launch background `refreshModels()`, `refreshCommands()`, and `refreshPermissionRules()` (and ensure `supportsPermissions = true` for local `.pi` cold history sessions as well).
  - Add `public func applyCatalogChange(_ change: CatalogChangeNotification) async` which skips busy live sessions (`connection == .connected && hasPendingWork`) and, when `.coldHydrated`, refreshes the subset of `refreshModels()` / `refreshCommands()` / `refreshPermissionRules()` requested in `change.kinds`.
- In `PiSessionController+Workspace.swift`:
  - Update `refreshCommands()` to call `mux.listCommands(cwd: projectPath)` when `client == nil && localMuxSupervisor != nil` (caching into `warmCommandsByHarness[harness.id]`).
- In `PiSessionController+Commands.swift`:
  - Update `refreshPermissionRules()` to call `mux.getPermissionRules(cwd: projectPath)` when `client == nil && localMuxSupervisor != nil` (updating `permissionRules`, and `permissionMode` if `pendingColdPermissionOverride == nil && state?.permissionMode == nil`).
  - Update `addPermissionRule` / `removePermissionRule`: when `isColdLocalMux` and `persist == true`, call `mux.addPersistentPermissionRule` / `removePersistentPermissionRule` directly without booting a session.
  - Update `setModel`, `setThinkingLevel`, `setPermissionMode`: for `isColdLocalMux && !isUnsentLazyLocalMux` (parked cold history), update local UI state + preferences and record `pendingCold*Override` without calling `ensureLiveSubscribed()`.
  - Update `send(...)`: capture pending cold overrides, pass `model`, `thinkingLevel`, `permissionMode` on `RPCCommand.prompt(...)`, clear them on success, and restore them cleanly on failure.
- In `PiSessionController+Streaming.swift`:
  - Inside `applyMuxSnapshot(_:)`, if `pendingColdModelOverride` / `pendingColdThinkingOverride` / `pendingColdPermissionOverride` are non-nil, keep them overlaid on `state` / `permissionMode` so the incoming `session/subscribe` snapshot does not flicker back before `turn/prompt` commits.

- [ ] **Step 4: Run `PieCore` & `ColdHistoryLazySubscribeTests` to verify GREEN**

Run: `swift test --package-path /path/to/workspace/Pie/Packages/PieCore`  
Run: `xcodebuild -project /path/to/workspace/Pie/PiCode.xcodeproj -scheme PiCode -destination 'platform=macOS' -only-testing:PiCodeTests/ColdHistoryLazySubscribeTests test`  
Expected: PASS (0 failures).

- [ ] **Step 5: Commit Task 7**

```bash
git -C /path/to/workspace/Pie add Packages/PieCore/Sources/PieCore/Session/PiSessionController.swift Packages/PieCore/Sources/PieCore/Session/PiSessionController+Workspace.swift Packages/PieCore/Sources/PieCore/Session/PiSessionController+Commands.swift Packages/PieCore/Sources/PieCore/Session/PiSessionController+Streaming.swift PiCodeTests/ColdHistoryLazySubscribeTests.swift
git -C /path/to/workspace/Pie commit -m "feat(PieCore): hydrate cold commands/permissions and defer cold-history overrides to turn/prompt"
```

---

### Task 8: `AppState` `catalog/changed` Wiring, Non-Disruptive `providersDidChange()`, and Final Verification

**Files:**
- Modify: `Pie/PiCode/App/AppState.swift:915-960`
- Modify: `Pie/PiCode/App/AppState+Sessions.swift` (attach `onCatalogChanged` when starting `localMux`)
- Modify: `Pie/PiCodeTests/ColdHistoryLazySubscribeTests.swift` (end-to-end `session/parked` + `catalog/changed` test)

**Interfaces:**
- Consumes: Task 6's `localMux.onCatalogChanged`, Task 7's `PiSessionController.applyCatalogChange(_:)`.

- [ ] **Step 1: Write failing test for `session/parked` + `catalog/changed` refresh in `ColdHistoryLazySubscribeTests.swift`**

Add test `testCatalogChangedRefreshesParkedAndColdControllersWhileLeavingBusyControllerUninterrupted`:
- Mounts an `AppState` wired to a stub `localMux` supervisor with:
  1. A cold controller for `/tmp/proj-a`
  2. A previously live idle controller for `/tmp/proj-a` that receives `session/parked` right before `catalog/changed(kinds: [.models, .commands, .config], cwd: "/tmp/proj-a")`
  3. A busy streaming controller (`isStreaming == true`) for `/tmp/proj-a`
  4. A cold controller for `/tmp/proj-b` (different cwd)
- Emits `session/parked` + `catalog/changed` for `/tmp/proj-a`; asserts (1) and (2) refresh models/commands/permissionRules without losing transcript/draft, (3) remains streaming uninterrupted, and (4) for `/tmp/proj-b` is not unnecessarily refreshed.

- [ ] **Step 2: Run targeted test to verify RED failure**

Run: `xcodebuild -project /path/to/workspace/Pie/PiCode.xcodeproj -scheme PiCode -destination 'platform=macOS' -only-testing:PiCodeTests/ColdHistoryLazySubscribeTests/testCatalogChangedRefreshesParkedAndColdControllersWhileLeavingBusyControllerUninterrupted test`  
Expected: FAIL (`onCatalogChanged` not wired in `AppState`).

- [ ] **Step 3: Wire `localMux.onCatalogChanged` and non-disruptive `providersDidChange()` in `AppState`**

- In `AppState+Sessions.swift` (`ensureLocalMuxStarted()`), attach `supervisor.onCatalogChanged`:
  - Dispatch to `@MainActor` -> `handleLocalMuxCatalogChanged(change)`:
    - Invalidate `PiSessionController.warmModelsByHarness[.pi]` / `warmCommandsByHarness[.pi]` / `warmPermissionModeByHarness[.pi]` as indicated by `change.kinds`.
    - For each `.pi` controller in `controllers.values` (and open Sidecar controllers) whose `CanonicalPath.of(projectPath)` matches `change.cwd` (or all `.pi` controllers when `change.cwd == nil`): if `controller.connection == .coldHydrated` (not busy streaming), invoke `await controller.applyCatalogChange(change)`.
- In `AppState.swift` (`providersDidChange()`):
  - After `synchronizeProviders()`:
    - For local `.pi` controllers with `localMuxSupervisor != nil`: do NOT call `restart()`; trigger immediate `refreshModels()` on already-cold `.pi` controllers (idle live ones will auto-park & refresh via `CatalogWatcher` -> `session/parked` + `catalog/changed`).
    - Only restart legacy non-mux `.pi` subprocess controllers if any exist.

- [ ] **Step 4: Run full targeted verification across both repos**

Run in parallel:
- `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-rpc --lib`
- `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-coding --lib`
- `cargo test --manifest-path /path/to/workspace/pi-rs-coding-mux/Cargo.toml -p pi-daemon --lib prompt_with_permission_mode_requires_permission_mode_scope`
- `swift test --package-path /path/to/workspace/Pie/Packages/PieCore`
- `xcodebuild -project /path/to/workspace/Pie/PiCode.xcodeproj -scheme PiCode -destination 'platform=macOS' -only-testing:PiCodeTests/ColdHistoryLazySubscribeTests -only-testing:PiCodeTests/MuxSessionIndexTests -only-testing:PiCodeTests/NewSessionSidebarVisibilityTests -only-testing:PiCodeTests/Stage4Tests test`

Expected: All 5 suites PASS with 0 failures and 0 new warnings.

- [ ] **Step 5: Commit Task 8**

```bash
git -C /path/to/workspace/Pie add PiCode/App/AppState.swift PiCode/App/AppState+Sessions.swift PiCodeTests/ColdHistoryLazySubscribeTests.swift
git -C /path/to/workspace/Pie commit -m "feat(PiCode): wire localMux catalog/changed hot refresh and non-disruptive provider updates"
```
