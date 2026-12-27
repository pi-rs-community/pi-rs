# Built-in `pi-plugin-tidy` & `pi-plugin-starline` (Standalone File Stores)

**Date:** 2026-12-15  
**Status:** Approved  
**Size:** Small change

## Intent & Why

Re-integrate `tidy` and `starline` into the `pi-rs` workspace as built-in, opt-in Ratatui TUI plugins compiled statically into `apps/pi-cli` and `bindings/pi-napi` (`@pi-rs/cli`).

Keeping them as external `cdylib` repos under `PI_PLUGIN_BUILD_FINGERPRINT` causes `BuildMismatch` whenever `Cargo.toml`, `Cargo.lock`, `pi-core`, `pi-plugin`, or `pi-plugin-macros` changes (31 breaking commits in 5 days despite 0 Ratatui ABI breaks), forces 12-target lockstep CI releases alongside `@pi-rs/cli`, and leaves `pi-rs` CI without real-world `TuiPlugin` coverage.

## Goals, Non-goals, and Anti-goals

### Goals
- Import `tidy` and `starline` (byte-identical to `f2b450a6` and sibling `../tidy`, `../starline` repos) as workspace crates under `plugins/tui/pi-plugin-tidy` and `plugins/tui/pi-plugin-starline`.
- Export each crate as `crate-type = ["rlib"]` using `#[pi_plugin::plugin]` with explicit IDs (`"tidy"`, `"starline"`), and retain an optional `[[example]]` (`tidy-cdylib` / `starline-cdylib`, `crate-type = ["cdylib"]`, `required-features = ["native"]`) following `plugins/features/pi-plugin-budget`.
- Wire both into `domains/coding` (`domains/coding/src/generation/composition.rs`) strictly behind `#[cfg(feature = "ratatui")]` so `apps/pi-cli` and `bindings/pi-napi` (`@pi-rs/cli`) ship them while `crates/pi`, `apps/pi-eval`, `domains/daemon`, and default headless `pi-coding` remain untouched.
- Persist preferences exclusively via `FileTidySettingsStore` / `FileStarlineSettingsStore`: `<agent_dir>/{tidy,starline}.json` (global) and trusted `<cwd>/.pi/{tidy,starline}.json` (project). Update stale `settings.json` command descriptions and overlay fallback labels to reference `tidy.json` / `starline.json`.
- Keep both **disabled by default** (`enabled: false`, opt-in via `/tidy`, `/starline`, or editing the JSON file), and yield cleanly to external native plugins with matching IDs or JS extensions claiming `/tidy` / `/starline` when built-in is disabled.
- Update `docs/architecture.md` and `AGENTS.md` (where appropriate) and add focused composition/coexistence tests.

### Non-goals
- No `settings.json` `"tidy"` / `"starline"` namespace adapter and no `workspaces.json` inline preset overlay for `tidy`/`starline`.
- No enabling `tidy` or `starline` by default in stock Pi TUI.
- No moving presentation logic into `apps/pi-cli`; both remain pure `Plugin + TuiPlugin` crates depending only on `pi-core` and `pi-plugin`.
- No changes to `crates/pi` or relaxation of `crates/pi/tests/dependency_graph.rs`.

### Anti-goals
- No duplicate `#[no_mangle]` native plugin symbols when statically linked into `pi-cli` / `pi-napi`.
- No TUI/Ratatui dependency bleed into `crates/pi`, `apps/pi-eval`, or `domains/daemon`.
- No breaking stock Pi conformance or external native/JS `/tidy` and `/starline` overrides.

## Constraints

- `crates/pi/tests/dependency_graph.rs` forbids any `crates/` package from depending on `plugins/`.
- Both crates must add zero new third-party dependencies to `apps/pi-cli` (only workspace-existing crates: `async-trait`, `chrono`, `pi-core`, `pi-plugin`, `serde`, `serde_json`, `tokio`, `unicode-width`).
- Project-scoped `.pi/{tidy,starline}.json` reads and writes remain gated by `project_trusted`.

## Approaches Considered

1. **Built-in static crates with `settings.json` namespace adapters** — Reuses `SettingsManager` (`"tidy"`/`"starline"` namespaces + `workspaces.json` preset inheritance + optional legacy file fallback), but adds `domains/coding` adapter glue and diverges from standalone `cdylib` and `budget.json`/`memory.json` persistence.
2. **Built-in static crates with standalone `{tidy,starline}.json` file stores (Selected)** — Reuses `FileTidySettingsStore` / `FileStarlineSettingsStore` directly (`<agent_dir>/{tidy,starline}.json` + trusted `<cwd>/.pi/{tidy,starline}.json`), keeps zero `pi-settings` coupling, matches `budget.json` / `memory.json` / `channels.json` and `cdylib` mode identically, and requires updating only stale `settings.json` help strings.
3. **External repos or bundled per-plugin `cdylib` artifacts (Rejected)** — Suffers from `PI_PLUGIN_BUILD_FINGERPRINT` breakage on workspace lockfile/SDK edits and duplicates runtime/dependency code across multiple dynamic libraries.

## Decided Design

- **Workspace layout**: Add `plugins/tui/pi-plugin-tidy` (`name = "pi-plugin-tidy"`) and `plugins/tui/pi-plugin-starline` (`name = "pi-plugin-starline"`) to root `Cargo.toml` (`members` and `[workspace.dependencies]`), inheriting `version.workspace = true`, `edition.workspace = true`, `rust-version.workspace = true`, `license.workspace = true`, `publish = false`.
- **Static + optional `cdylib` targets**:
  - `src/lib.rs` switches from `#[pi_plugin::native_plugin(...)]` to `#[pi_plugin::plugin]` with `pub const TIDY_PLUGIN_ID: &str = "tidy"` / `pub const STARLINE_PLUGIN_ID: &str = "starline"` and explicit `fn id(&self) -> PluginId`.
  - Features: `default = ["ratatui"]`, `ratatui = ["pi-plugin/ratatui"]`, `native = ["pi-plugin/native", "ratatui"]`.
  - Optional `[[example]]` targets (`examples/tidy_cdylib.rs`, `examples/starline_cdylib.rs`) with `crate-type = ["cdylib"]` and `required-features = ["native"]` wrap `TidyPlugin` / `StarlinePlugin` with `#[pi_plugin::native_plugin(factory, ratatui, id = "...")]`, preserving standalone `prepare()` default-on behavior for external dynamic loading.
- **File-backed stores**:
  - Expose `FileTidySettingsStore::new(global_path, project_path, project_trusted)` and `FileStarlineSettingsStore::new(global_path, project_path, project_trusted)` alongside `from_env`.
  - Update stale `settings.json` strings in `tidy/src/command.rs`, `tidy/src/tui/settings_overlay.rs`, and `starline/src/command.rs` to reference `tidy.json` / `starline.json`.
- **Wiring in `domains/coding`**:
  - Optional dependencies `pi-plugin-tidy` and `pi-plugin-starline` enabled exclusively by `domains/coding/Cargo.toml`'s `ratatui` feature.
  - In `domains/coding/src/generation/composition.rs` under `#[cfg(feature = "ratatui")]`, register both via `prepare_tui_plugin_with` using `File{Tidy,Starline}SettingsStore::new(Some(config.agent_dir.join("{tidy,starline}.json")), Some(workspace.execution_dir.join(".pi").join("{tidy,starline}.json")), project_trusted)`.
  - Skip built-in registration if `self.native.descriptors()` already contains `"tidy"` / `"starline"`.
  - Inside `prepare_tui_plugin_with`, if a JS extension claims `/tidy` / `/starline` and `!plugin.config().enabled`, return `Ok(None)`.

## Left to the Builder / Implementation Plan

- Exact test cases for `pi-plugin-tidy`, `pi-plugin-starline`, `domains/coding` (both `--features ratatui` and headless default), `crates/pi/tests/dependency_graph.rs`, and `cdylib` example compilation.
- Minor compatibility fixes if any `pi-core` / `pi-plugin` trait signatures evolved between `f2b450a6` and `HEAD`.
- Exact formatting of scope location display strings (`~/.pi/agent/{tidy,starline}.json` vs full path) so overlay footers stay concise.
