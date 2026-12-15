# Built-in `pi-plugin-tidy` & `pi-plugin-starline` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Re-integrate `pi-plugin-tidy` and `pi-plugin-starline` into the `pi-rs` workspace under `plugins/tui/` as built-in, opt-in Ratatui TUI plugins wired behind `pi-coding`'s `ratatui` feature with standalone `{tidy,starline}.json` file persistence.

**Architecture:** Both plugins live as standalone domain-neutral workspace crates (`crate-type = ["rlib"]`, `#[pi_plugin::plugin]`, zero `pi-coding` dependency) that also ship optional `[[example]]` `cdylib` wrappers (`required-features = ["native"]`) following `plugins/features/pi-plugin-budget`. `domains/coding` conditionally compiles and registers them exclusively under `#[cfg(feature = "ratatui")]` using `FileTidySettingsStore` / `FileStarlineSettingsStore` (`<agent_dir>/{tidy,starline}.json` and trusted `<cwd>/.pi/{tidy,starline}.json`), yielding to external native plugins with matching IDs and to JS extensions claiming `/tidy` or `/starline` when built-in config is disabled.

**Tech Stack:** Rust (edition 2024, MSRV 1.98), `pi-core`, `pi-plugin` (`ratatui` / `native` features), `ratatui-core`, `serde`, `serde_json`, `tokio`, `unicode-width`, `chrono`.

**Spec:** [docs/superpowers/specs/2026-12-15-builtin-tidy-starline-design.md](../specs/2026-12-15-builtin-tidy-starline-design.md)

## Global Constraints

- Workspace packages inherit `version.workspace = true`, `edition.workspace = true`, `rust-version.workspace = true`, `license.workspace = true`, and `publish = false`.
- Zero new third-party crates added to `apps/pi-cli` (only `async-trait`, `chrono`, `pi-core`, `pi-plugin`, `serde`, `serde_json`, `tokio`, `unicode-width`, and dev-dep `tempfile`).
- `crates/pi/tests/dependency_graph.rs` must continue to pass; `crates/pi`, `apps/pi-eval`, `domains/daemon`, and default (non-`ratatui`) `pi-coding` must not depend on `pi-plugin-tidy`, `pi-plugin-starline`, or `ratatui-core`.
- Default feature set on both new crates is `default = []` (`ratatui = ["pi-plugin/ratatui"]`, `native = ["pi-plugin/native", "ratatui"]`), keeping default builds of both crates `ratatui-core`-free.
- Static linking into `apps/pi-cli` and `bindings/pi-napi` must emit zero duplicate `#[no_mangle]` native plugin descriptor symbols.
- Project-local `.pi/{tidy,starline}.json` reads and writes are strictly gated on `project_trusted`.
- Both plugins default to `enabled: false` when built-in (stock Pi TUI unchanged until opted in).

## Review Focus

- **Untrusted project contains malformed `.pi/tidy.json` or `.pi/starline.json`**: When `project_trusted` is `false`, `File{Tidy,Starline}SettingsStore::get_effective()` must never read the project file, so malformed untrusted JSON cannot break startup or `/reload` (pinned in Task 1 Step 1, Task 2 Step 1, Task 3 Step 1).
- **Existing `<agent_dir>/starline.json` omitting `"enabled"`**: Built-in `StarlinePlugin::from_store` must keep `enabled: false` until explicitly enabled (preserving stock Pi TUI), while preserving all other parsed settings (`icons.mode`, `pill.segments`, `colors`, `probes`) once enabled; standalone `cdylib` example `prepare()` still defaults `enabled: true` when omitted (pinned in Task 2 Step 1 & Step 5).
- **External native plugin with ID `"tidy"` or `"starline"` loaded alongside built-in**: Built-in registration must skip before constructing the generation so `PiRuntime` never fails with duplicate `PluginId` (pinned in Task 3 Step 1).
- **JS extension registering `/tidy` or `/starline`**: When built-in config is disabled (`enabled: false`), built-in `prepare_tui_plugin_with` returns `Ok(None)` so the JS extension owns the command without collision (pinned in Task 3 Step 1).
- **Static linking of both crates into `apps/pi-cli` and `bindings/pi-napi`**: Both `pi-cli` and `pi-napi` (`cdylib`) must link cleanly without duplicate `pi_plugin_descriptor` symbols, while `cargo check --features native --example {tidy,starline}-cdylib` still exports valid native descriptors (pinned in Task 1 Step 6, Task 2 Step 6, Task 4 Step 2).

---

### Task 1: Add `plugins/tui/pi-plugin-tidy` workspace crate

**Files:**
- Create: `plugins/tui/pi-plugin-tidy/Cargo.toml`
- Create: `plugins/tui/pi-plugin-tidy/src/**` (imported from `f2b450a6:plugins/community/tidy/src`, byte-identical to `../tidy/src`)
- Create: `plugins/tui/pi-plugin-tidy/examples/tidy_cdylib.rs`
- Modify: `Cargo.toml` (add member `"plugins/tui/pi-plugin-tidy"` and `[workspace.dependencies]` entry `pi-plugin-tidy`)

**Interfaces:**
- Produces:
  - `pub const TIDY_PLUGIN_ID: &str = "tidy";` in `pi_plugin_tidy`
  - `FileTidySettingsStore::new(global_path: Option<PathBuf>, project_path: Option<PathBuf>, project_trusted: bool) -> Self`
  - `TidyPlugin::from_store(store: Arc<dyn TidySettingsStore>) -> Result<Self, String>`
  - `TidyPlugin::config(&self) -> &TidyConfig`
  - `impl Plugin for TidyPlugin` (via `#[pi_plugin::plugin]`, `id() -> PluginId::new(TIDY_PLUGIN_ID)`)
  - `#[cfg(feature = "ratatui")] impl TuiPlugin for TidyPlugin`

- [ ] **Step 1: Import source tree and scaffold `plugins/tui/pi-plugin-tidy/Cargo.toml` + root `Cargo.toml`**

Extract `f2b450a6:plugins/community/tidy/src` into `plugins/tui/pi-plugin-tidy/src/`.
Create `plugins/tui/pi-plugin-tidy/Cargo.toml`:
- `name = "pi-plugin-tidy"`, workspace-inherited `version`, `edition`, `rust-version`, `license`, `publish = false`
- `[lib] crate-type = ["rlib"]`
- `[[example]] name = "tidy-cdylib"`, `path = "examples/tidy_cdylib.rs"`, `crate-type = ["cdylib"]`, `required-features = ["native"]`
- `[features]` `default = []`, `ratatui = ["pi-plugin/ratatui"]`, `native = ["pi-plugin/native", "ratatui"]`
- `[dependencies]` using workspace deps (`async-trait`, `pi-core`, `pi-plugin`, `serde`, `serde_json`, `tokio`) plus `chrono = "0.4.42"` and `unicode-width = "0.2"`
- `[dev-dependencies]` `tempfile = "3.21.0"`, `tokio.workspace = true`

Register `"plugins/tui/pi-plugin-tidy"` in root `Cargo.toml` `[workspace.members]` and `pi-plugin-tidy = { path = "plugins/tui/pi-plugin-tidy" }` in `[workspace.dependencies]`.

- [ ] **Step 2: Write failing unit tests for `FileTidySettingsStore::new` and `tidy.json` labels**

In `plugins/tui/pi-plugin-tidy/src/store.rs` (`mod tests`), add tests:
- `file_tidy_store_skips_untrusted_malformed_project_file_and_merges_when_trusted`:
  - Creates a tempdir with `agent/tidy.json` (`{"enabled": true, "style": "frame"}`) and `repo/.pi/tidy.json` containing invalid JSON `"{not-json"`.
  - Constructs `FileTidySettingsStore::new(Some(agent_file), Some(project_file), false)`: asserts `get_effective()` succeeds with `{"enabled": true, "style": "frame"}`, `patch_in_scope("project", ...)` returns `Err` mentioning `"project trust"`, and `scopes()` marks project `writable == false`.
  - Replaces `repo/.pi/tidy.json` with `{"icons": false}` and constructs with `project_trusted = true`: asserts `get_effective()` returns `{"enabled": true, "style": "frame", "icons": false}` and `scopes()` returns concise locations ending in `tidy.json`.
- `file_tidy_store_defaults_plugin_disabled_when_missing`:
  - Constructs `FileTidySettingsStore::new(Some(missing_global), Some(missing_project), true)` and `TidyPlugin::from_store(Arc::new(store))`: asserts `!plugin.config().enabled`.

- [ ] **Step 3: Run tests to verify failure before edits**

Run: `cargo test -p pi-plugin-tidy --lib store::tests`
Expected: FAIL (`FileTidySettingsStore::new` not found, and `#[pi_plugin::native_plugin]` fails without `native` feature).

- [ ] **Step 4: Implement static plugin switch, `FileTidySettingsStore::new`, `tidy.json` copy updates, and `examples/tidy_cdylib.rs`**

1. In `plugins/tui/pi-plugin-tidy/src/lib.rs`:
   - Export `pub const TIDY_PLUGIN_ID: &str = "tidy";`.
   - Replace `#[pi_plugin::native_plugin(factory, ratatui, id = "tidy")]` with `#[pi_plugin::plugin]`.
   - Implement `fn id(&self) -> pi_plugin::PluginId { pi_plugin::PluginId::new(TIDY_PLUGIN_ID) }` inside `impl Plugin for TidyPlugin`.
2. In `plugins/tui/pi-plugin-tidy/src/store.rs`:
   - Add `pub fn new(global_path: Option<PathBuf>, project_path: Option<PathBuf>, project_trusted: bool) -> Self`.
   - Add concise location formatting helper for `scopes()` (`~/` when global path is under `HOME`/`USERPROFILE`, and `.pi/tidy.json` when project path ends with `.pi/tidy.json`).
   - Update test fixture strings in `store.rs` where appropriate.
3. Update stale `settings.json` help/fallback strings to `tidy.json`:
   - `plugins/tui/pi-plugin-tidy/src/command.rs`: lines ~205-220 (`~/.pi/agent/tidy.json`, `.pi/tidy.json`) and lines ~722, ~772 (`edit tidy.json`).
   - `plugins/tui/pi-plugin-tidy/src/tui/settings_overlay.rs`: fallback label `~/.pi/agent/tidy.json`.
4. Create `plugins/tui/pi-plugin-tidy/examples/tidy_cdylib.rs`:
   - Wraps `struct NativeTidyPlugin(TidyPlugin);` with `#[pi_plugin::native_plugin(factory, ratatui, id = "tidy")]` delegating `prepare` and `register` to `<TidyPlugin as Plugin>` and implementing `TuiPlugin::register_tui` by delegating to `self.0.register_tui(ctx)`.

- [ ] **Step 5: Run unit tests across headless, ratatui, and cdylib configurations**

Run:
- `cargo test -p pi-plugin-tidy`
- `cargo test -p pi-plugin-tidy --features ratatui`
- `cargo check -p pi-plugin-tidy --features native --example tidy-cdylib`
Expected: All PASS with zero warnings.

- [ ] **Step 6: Commit Task 1**

```bash
git add Cargo.toml Cargo.lock plugins/tui/pi-plugin-tidy
git commit -m "feat(tidy): re-integrate pi-plugin-tidy as workspace rlib with cdylib example"
```

---

### Task 2: Add `plugins/tui/pi-plugin-starline` workspace crate

**Files:**
- Create: `plugins/tui/pi-plugin-starline/Cargo.toml`
- Create: `plugins/tui/pi-plugin-starline/src/**` (imported from `f2b450a6:plugins/community/starline/src`, byte-identical to `../starline/src`)
- Create: `plugins/tui/pi-plugin-starline/examples/starline_cdylib.rs`
- Modify: `Cargo.toml` (add member `"plugins/tui/pi-plugin-starline"` and `[workspace.dependencies]` entry `pi-plugin-starline`)

**Interfaces:**
- Produces:
  - `pub const STARLINE_PLUGIN_ID: &str = "starline";` in `pi_plugin_starline`
  - `FileStarlineSettingsStore::new(global_path: Option<PathBuf>, project_path: Option<PathBuf>, project_trusted: bool) -> Self`
  - `StarlinePlugin::from_store(store: Arc<dyn StarlineSettingsStore>) -> Result<Self, String>`
  - `StarlinePlugin::config(&self) -> &StarlineConfig`
  - `impl Plugin for StarlinePlugin` (via `#[pi_plugin::plugin]`, `id() -> PluginId::new(STARLINE_PLUGIN_ID)`)
  - `#[cfg(feature = "ratatui")] impl TuiPlugin for StarlinePlugin`

- [ ] **Step 1: Import source tree and scaffold `plugins/tui/pi-plugin-starline/Cargo.toml` + root `Cargo.toml`**

Extract `f2b450a6:plugins/community/starline/src` into `plugins/tui/pi-plugin-starline/src/`.
Create `plugins/tui/pi-plugin-starline/Cargo.toml`:
- `name = "pi-plugin-starline"`, workspace-inherited `version`, `edition`, `rust-version`, `license`, `publish = false`
- `[lib] crate-type = ["rlib"]`
- `[[example]] name = "starline-cdylib"`, `path = "examples/starline_cdylib.rs"`, `crate-type = ["cdylib"]`, `required-features = ["native"]`
- `[features]` `default = []`, `ratatui = ["pi-plugin/ratatui"]`, `native = ["pi-plugin/native", "ratatui"]`
- `[dependencies]` using workspace deps (`async-trait`, `pi-core`, `pi-plugin`, `serde`, `serde_json`, `tokio`) plus `unicode-width = "0.2"`
- `[dev-dependencies]` `tempfile = "3.21.0"`, `tokio.workspace = true`

Register `"plugins/tui/pi-plugin-starline"` in root `Cargo.toml` `[workspace.members]` and `pi-plugin-starline = { path = "plugins/tui/pi-plugin-starline" }` in `[workspace.dependencies]`.

- [ ] **Step 2: Write failing unit tests for `FileStarlineSettingsStore::new` and opt-in semantics**

In `plugins/tui/pi-plugin-starline/src/store.rs`, add `#[cfg(test)] mod tests`:
- `file_starline_store_skips_untrusted_malformed_project_file_and_merges_when_trusted`:
  - Writes `agent/starline.json` (`{"enabled": true, "icons": {"mode": "ascii"}}`) and untrusted `repo/.pi/starline.json` (`"{broken"`).
  - Asserts `FileStarlineSettingsStore::new(Some(agent_file), Some(project_file), false)` returns global config cleanly, rejects project writes with `"project trust"`, and marks project read-only in `scopes()`.
  - With `project_trusted = true` and valid `repo/.pi/starline.json` (`{"showEditorHint": true}`), asserts merged effective JSON contains both and `scopes()` locations end in `starline.json`.
- `file_starline_store_omitted_enabled_stays_disabled_for_builtin_but_preserves_other_fields`:
  - Writes `agent/starline.json` (`{"icons": {"mode": "ascii"}, "pill": {"segments": ["model", "git"]}}` without `"enabled"`).
  - Constructs `StarlinePlugin::from_store(Arc::new(store))`: asserts `!plugin.config().enabled`, `plugin.config().icon_mode == StarlineIconMode::Ascii`, and `plugin.config().segments == vec![StarlineSegment::Model, StarlineSegment::Git]`.

- [ ] **Step 3: Run tests to verify failure before edits**

Run: `cargo test -p pi-plugin-starline --lib store::tests`
Expected: FAIL (`FileStarlineSettingsStore::new` not found, and `#[pi_plugin::native_plugin]` fails without `native` feature).

- [ ] **Step 4: Implement static plugin switch, `FileStarlineSettingsStore::new`, `starline.json` copy updates, and `examples/starline_cdylib.rs`**

1. In `plugins/tui/pi-plugin-starline/src/lib.rs`:
   - Export `pub const STARLINE_PLUGIN_ID: &str = "starline";`.
   - Replace `#[pi_plugin::native_plugin(factory, ratatui, id = "starline")]` with `#[pi_plugin::plugin]`.
   - Implement `fn id(&self) -> pi_plugin::PluginId { pi_plugin::PluginId::new(STARLINE_PLUGIN_ID) }` inside `impl Plugin for StarlinePlugin`.
2. In `plugins/tui/pi-plugin-starline/src/store.rs`:
   - Add `pub fn new(global_path: Option<PathBuf>, project_path: Option<PathBuf>, project_trusted: bool) -> Self`.
   - Format `scopes()` locations concisely (`~/` when global path is under `HOME`/`USERPROFILE`, `.pi/starline.json` when project path ends with `.pi/starline.json`).
3. Update stale `settings.json` help strings in `plugins/tui/pi-plugin-starline/src/command.rs` (~lines 56-61) to `~/.pi/agent/starline.json` and `.pi/starline.json`.
4. Create `plugins/tui/pi-plugin-starline/examples/starline_cdylib.rs`:
   - Wraps `struct NativeStarlinePlugin(StarlinePlugin);` with `#[pi_plugin::native_plugin(factory, ratatui, id = "starline")]` forwarding `prepare`, `register`, and all 13 session/agent lifecycle hooks (`session_start`, `session_info_changed`, `model_select`, `thinking_level_select`, `session_before_compact`, `session_compact`, `session_compact_failed`, `session_tree`, `session_shutdown`, `agent_start`, `message_end`, `tool_execution_end`, `agent_settled`) to `self.0`, plus `impl TuiPlugin` forwarding `register_tui`.

- [ ] **Step 5: Run unit tests across headless, ratatui, and cdylib configurations**

Run:
- `cargo test -p pi-plugin-starline`
- `cargo test -p pi-plugin-starline --features ratatui`
- `cargo check -p pi-plugin-starline --features native --example starline-cdylib`
Expected: All PASS with zero warnings.

- [ ] **Step 6: Commit Task 2**

```bash
git add Cargo.toml Cargo.lock plugins/tui/pi-plugin-starline
git commit -m "feat(starline): re-integrate pi-plugin-starline as workspace rlib with cdylib example"
```

---

### Task 3: Wire `pi-plugin-tidy` and `pi-plugin-starline` into `domains/coding` behind `ratatui` feature

**Files:**
- Modify: `domains/coding/Cargo.toml:9-50`
- Modify: `domains/coding/src/generation/composition.rs:480-548`
- Test: `domains/coding/src/generation/tests/composition.rs`
- Test: `crates/pi/tests/dependency_graph.rs`

**Interfaces:**
- Consumes:
  - `pi_plugin_tidy::{FileTidySettingsStore, TIDY_PLUGIN_ID, TidyPlugin}`
  - `pi_plugin_starline::{FileStarlineSettingsStore, STARLINE_PLUGIN_ID, StarlinePlugin}`
- Produces:
  - `pi-coding` feature `ratatui` enables optional built-in `pi-plugin-tidy` and `pi-plugin-starline` in `GenerationComponents::build_runtime`.

- [ ] **Step 1: Write failing tests in `domains/coding/src/generation/tests/composition.rs` and `crates/pi/tests/dependency_graph.rs`**

1. In `domains/coding/src/generation/tests/composition.rs`, add `#[cfg(feature = "ratatui")]` tests:
   - `ratatui_runtime_registers_builtin_tidy_and_starline_opt_in_with_file_stores`:
     - Builds a runtime with clean `agent_dir` and `cwd`. Asserts `/tidy` and `/starline` commands are registered, `runtime.registries().tui_registry()` is non-empty, and stock behavior remains default-off (no `tidy.json` or `starline.json` created on startup).
     - Writes `<agent_dir>/tidy.json` (`{"enabled": true, "style": "frame"}`), `<agent_dir>/starline.json` (`{"enabled": true, "icons": {"mode": "ascii"}}`), and untrusted `<cwd>/.pi/tidy.json` (`"{broken"`). Rebuilds with `project_trusted = false` and verifies build succeeds (untrusted project file ignored).
   - `ratatui_builtin_tidy_and_starline_yield_to_js_commands_when_disabled`:
     - Uses a JS generation claiming commands `"tidy"` and `"starline"` while no `{tidy,starline}.json` enables them. Builds runtime and verifies zero command-collision failure and JS owns `/tidy` and `/starline`.
   - `ratatui_builtin_tidy_and_starline_yield_to_external_native_descriptors`:
     - Exercises the helper/predicate checking `self.native.descriptors()` against `TIDY_PLUGIN_ID` / `STARLINE_PLUGIN_ID` (matching `BudgetPlugin`) so external native plugins with ID `"tidy"` or `"starline"` suppress built-in registration.
2. In `domains/coding/src/generation/tests/composition.rs`, add a `#[cfg(not(feature = "ratatui"))]` test:
   - `headless_runtime_omits_builtin_tidy_and_starline`:
     - Builds a runtime without `ratatui` feature and asserts `/tidy` and `/starline` commands are NOT registered.
3. In `crates/pi/tests/dependency_graph.rs`, add a test `headless_products_exclude_tui_plugins`:
   - Walks resolved normal/build dependencies for `pi-coding` (default features), `pi-eval`, `pi-daemon`, and `pi` (`--no-default-features` and `--all-features`) and asserts none depend on `pi-plugin-tidy` or `pi-plugin-starline`.

- [ ] **Step 2: Run tests to verify failure before wiring**

Run: `cargo test -p pi-coding --features ratatui ratatui_runtime_registers_builtin_tidy_and_starline`
Expected: FAIL (`/tidy` and `/starline` not registered).

- [ ] **Step 3: Wire optional dependencies in `domains/coding/Cargo.toml` and `composition.rs`**

1. In `domains/coding/Cargo.toml`:
   - Under `[features]`, extend `ratatui`:
     ```toml
     ratatui = [
       "pi-plugin/ratatui",
       "pi-plugin-manager/ratatui",
       "pi-runtime/ratatui",
       "dep:pi-plugin-tidy",
       "dep:pi-plugin-starline",
       "pi-plugin-tidy?/ratatui",
       "pi-plugin-starline?/ratatui",
     ]
     ```
   - Under `[dependencies]`, add:
     ```toml
     pi-plugin-starline = { workspace = true, optional = true }
     pi-plugin-tidy = { workspace = true, optional = true }
     ```
2. In `domains/coding/src/generation/composition.rs`:
   - Compute `workspace` before plugin registration (or extract `execution_dir` from `config.workspace` / `config.cwd`), then under `#[cfg(feature = "ratatui")]` after `self.native.apply_runtime(inner)`:
     - Extract pure helper `should_register_builtin_tui_plugin(native: &NativePlugins, plugin_id: &str) -> bool` returning `!native.descriptors().iter().any(|descriptor| descriptor.id == plugin_id)`.
     - For `tidy`: if `should_register_builtin_tui_plugin(self.native, pi_plugin_tidy::TIDY_PLUGIN_ID)`, register via `builder = builder.map_runtime_builder(...)` calling `inner.prepare_tui_plugin_with(...)` constructing `FileTidySettingsStore::new(Some(agent_dir.join("tidy.json")), Some(execution_dir.join(".pi").join("tidy.json")), project_trusted)`, loading `TidyPlugin::from_store(Arc::new(store))`, returning `Ok(None)` if `js_claims_tidy && !plugin.config().enabled`, else `Ok(Some((core, tui)))`.
     - For `starline`: mirror the exact same pattern with `STARLINE_PLUGIN_ID`, `FileStarlineSettingsStore`, `StarlinePlugin::from_store`, and `js_claims_starline`.

- [ ] **Step 4: Run tests to verify both `ratatui` and headless modes pass**

Run:
- `cargo test -p pi-coding --features ratatui --lib generation::tests::composition::ratatui_`
- `cargo test -p pi-coding --lib generation::tests::composition::headless_runtime_omits_builtin_tidy_and_starline`
- `cargo test -p pi --test dependency_graph`
Expected: All PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add domains/coding/Cargo.toml domains/coding/src/generation/composition.rs domains/coding/src/generation/tests/composition.rs crates/pi/tests/dependency_graph.rs
git commit -m "feat(coding): wire built-in opt-in tidy and starline plugins under ratatui feature"
```

---

### Task 4: Update architecture docs and run full verification gates

**Files:**
- Modify: `docs/architecture.md:4964-5086`
- Modify: `AGENTS.md` (confirm Ratatui plugin note accurately mentions `pi-plugin-tidy` / `pi-plugin-starline`)

**Interfaces:**
- Consumes: Workspace crates and `pi-coding` wiring from Tasks 1–3.

- [ ] **Step 1: Update `docs/architecture.md` and check `AGENTS.md`**

Update the Ratatui TUI Plugin SDK, `pi-plugin-tidy`, and `pi-plugin-starline` bullets in `docs/architecture.md` (around lines 4964–5086) so paths reflect `plugins/tui/pi-plugin-{tidy,starline}`, wiring reflects `pi-coding` `ratatui` feature gating + external native/JS yielding, and persistence reflects standalone `<agent_dir>/{tidy,starline}.json` + trusted `<cwd>/.pi/{tidy,starline}.json` file stores (no `settings.json` namespace adapter).
Update `AGENTS.md` line 53 if needed so both first-party (`pi-plugin-tidy`, `pi-plugin-starline`) plugins are accurately described.

- [ ] **Step 2: Verify `apps/pi-cli` and `bindings/pi-napi` compilation and CLI tests**

Run:
- `cargo check -p pi-cli -p pi-napi`
- `cargo test -p pi-cli --lib`
Expected: Clean compile & link with zero duplicate native symbol errors; all `pi-cli` unit tests PASS.

- [ ] **Step 3: Run full workspace validation gates (required for root `Cargo.toml` workspace member changes)**

Run:
- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`
- `git diff --check`
- `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Expected: All PASS cleanly.

- [ ] **Step 4: Commit docs (and any final formatting fixes)**

```bash
git add docs/architecture.md AGENTS.md docs/superpowers/specs/2026-12-15-builtin-tidy-starline-design.md docs/superpowers/plans/2026-12-15-builtin-tidy-starline.md
git commit -m "docs: document built-in tidy/starline plugins and approved plan"
```
