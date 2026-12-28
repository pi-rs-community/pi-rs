# Wiki Default Memory Provider Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Switch the default `<agent_dir>/memory.json` provider from `"hermes"` to `"wiki"` across `pi-plugin-memory`, `pi-plugin-memory-hermes`, `domains/coding`, and `apps/pi-cli` while keeping `FeatureSettings::default().memory == false` and gating TUI Coding Auto-Dream on effective `features.memory`.

**Architecture:** Unify the missing/omitted `provider` default in both `pi-plugin-memory` (`RawMemoryConfigDocument::default()`) and `pi-plugin-memory-hermes` (`MemoryConfigDocument::default()`) to `"wiki"`, with symmetric `Ok(None)` skip behavior in `HermesMemoryPlugin::prepare` when `"wiki"` is selected so runtime composition, Desktop skill discovery, and standalone SDK preparation interpret the same `memory.json` identically. Gate TUI Coding Auto-Dream and terminal status reporting (`apps/pi-cli`) on effective `features.memory` so unopted-in terminal sessions (`features.memory == false`) never run background Auto-Dream while manual `/dream` and `pi memory` remain available.

**Tech Stack:** Rust (`pi-plugin-memory`, `pi-plugin-memory-hermes`, `pi-coding`, `pi-settings`, `pi-cli`), `tokio`, `serde_json`.

**Spec:** `docs/superpowers/specs/2026-12-13-wiki-default-memory-provider-design.md`

## Global Constraints

- `<agent_dir>/memory.json` missing or omitting `"provider"` resolves `provider = "wiki"` across both `pi-plugin-memory` and `pi-plugin-memory-hermes`.
- `pi-settings` `FeatureSettings::default().memory` MUST remain `false` (preserving stock `legacy/pi` core-tool parity when `features.memory` is not enabled).
- TUI background Auto-Dream (`auto_dream_tick` / `evaluate_coding_auto_dream_readiness`) MUST NOT trigger when effective `features.memory == false`; manual `/dream` and `pi memory` subcommands remain operable regardless of `features.memory`.
- Explicit `"provider": "hermes"` and `"enabled": false` configurations in `memory.json` MUST preserve 100% of existing behavior.
- Crate dependency boundaries (`cargo test -p pi --test dependency_graph`) MUST remain acyclic (`pi-plugin-memory` has zero dependencies on `pi-coding`, `pi-daemon`, `pi-daemon-kernel`, or `pi-plugin-memory-hermes`).
- Preserve unrelated working-tree edits (specifically `domains/daemon/README.md` if dirty).
- Follow `AGENTS.md` GitNexus rules: run `node .gitnexus/run.cjs impact "<symbol>" --direction upstream --repo .` before editing existing functions/methods (confirming with `git grep` whenever `UNKNOWN` / index behind), and run `node .gitnexus/run.cjs detect-changes --scope all --repo .` before every `git commit`.

## Review Focus

1. **Missing `<agent_dir>/memory.json` across both plugins:** `load_memory_profile_for_terminal` resolves `provider == "wiki"`, `terminal_enabled == true`, and `wiki.is_some()`, while `HermesMemoryPlugin::configured_enabled` returns `Ok(false)` and `HermesMemoryPlugin::prepare` returns `Ok(None)` without creating `<agent_dir>/memory/hermes/` (covered in Task 1).
2. **Partial `<agent_dir>/memory.json` containing `"providers": { "hermes": { ... } }` or `{"enabled": false}` without `"provider"`:** still defaults `provider` to `"wiki"` (never implicitly activates Hermes unless `"provider": "hermes"` is explicit), while unregistered `"provider": "local"` fails with `registered providers: hermes, wiki` in both plugins (covered in Task 1).
3. **Coding generation & `desktop_skill_library` when `features.memory = true` and `memory.json` is absent or `{}`:** mounts `WikiMemoryPlugin` (`wiki_note_save` registered, `memory` / `skill_manage` / Hermes commands absent) and excludes `<agent_dir>/memory/hermes/skills` and `.hermes/skills` unless `"provider": "hermes"` is explicitly configured (covered in Task 2).
4. **TUI idle loop with default `settings.json` (`features.memory = false`) and missing `memory.json`:** `evaluate_coding_auto_dream_readiness` returns `Ok(None)` even when unanalyzed `.jsonl` sessions exceed `minSessions` and `minIdleMs` has elapsed (covered in Task 3).
5. **Status diagnostics (`/dream status` and `pi memory status [--json]`) when `features.memory = false` vs `true` with missing `memory.json`:** reports `terminalProvider: "wiki"`, reflects effective terminal memory activation (`features.memory && memory.json.enabled`), and shows `"manual only"` pointing to `features.memory` rather than falsely reporting `"coding auto-dream enabled"` when `features.memory` is off (covered in Task 3).

---

### Task 1: Unify `memory.json` Default Provider to `"wiki"` in Both Memory Plugins

**Files:**
- Modify: `plugins/features/pi-plugin-memory/src/config.rs:166-176,490-531`
- Modify: `plugins/features/pi-plugin-memory/src/dreaming/scheduler.rs:187-230`
- Modify: `domains/coding/plugins/features/pi-plugin-memory-hermes/src/preparation.rs:21-23,53-75,165-206`
- Modify: `domains/coding/plugins/features/pi-plugin-memory-hermes/src/tests/preparation.rs:17-283`

**Interfaces:**
- Consumes: existing `WIKI_MEMORY_PROVIDER_ID` (`"wiki"`) and `HERMES_MEMORY_PROVIDER_ID` (`"hermes"`).
- Produces:
  - `pi_plugin_memory::load_memory_profile_for_terminal(agent_dir: &Path) -> Result<MemoryProfileSelection, WikiMemoryError>` returning `provider == "wiki"` and `wiki == Some(WikiMemoryConfig)` when `memory.json` is absent or omits `"provider"`.
  - `pi_plugin_memory_hermes::HermesMemoryPlugin::configured_enabled(agent_dir: &Path) -> Result<bool, PrepareError>` returning `Ok(true)` iff `enabled && provider == "hermes"`.
  - `HermesMemoryPlugin::prepare(context: &PrepareContext, options: HermesMemoryOptions) -> Result<Option<HermesMemoryPlugin>, PrepareError>` returning `Ok(None)` when `!enabled || provider == "wiki"`, and `Err(PrepareError::InvalidOptions)` with `"registered providers: hermes, wiki"` for any other non-`"hermes"` provider.

- [ ] **Step 1: Run GitNexus impact analysis on target functions**

Run:
```bash
node .gitnexus/run.cjs impact "load_memory_profile_for_terminal" --direction upstream --repo .
node .gitnexus/run.cjs impact "configured_enabled" --direction upstream --repo .
```
Confirm any `UNKNOWN` result with `git grep -n "load_memory_profile_for_terminal\|configured_enabled"`.

- [ ] **Step 2: Write failing tests in `pi-plugin-memory` and `pi-plugin-memory-hermes`**

In `plugins/features/pi-plugin-memory/src/config.rs` (`mod tests`):
- Update `test_terminal_disabled_does_not_disable_daemon_wiki_and_preserves_legacy_ms_fallback` so `r#"{"version":1,"enabled":false}"#` asserts `assert_eq!(term.provider, "wiki");` and `assert!(term.wiki.is_some());`.
- Add `test_missing_or_partial_memory_json_defaults_terminal_provider_to_wiki`:
  ```rust
  #[test]
  fn test_missing_or_partial_memory_json_defaults_terminal_provider_to_wiki() {
      let dir = tempfile::tempdir().unwrap();
      let missing = load_memory_profile_for_terminal(dir.path()).unwrap();
      assert!(missing.terminal_enabled);
      assert_eq!(missing.provider, "wiki");
      assert!(missing.wiki.is_some());

      std::fs::write(
          dir.path().join("memory.json"),
          r#"{"version":1,"providers":{"hermes":{"memoryCharLimit":99}}}"#,
      )
      .unwrap();
      let partial = load_memory_profile_for_terminal(dir.path()).unwrap();
      assert!(partial.terminal_enabled);
      assert_eq!(partial.provider, "wiki");
      assert!(partial.wiki.is_some());
  }
  ```

In `plugins/features/pi-plugin-memory/src/dreaming/scheduler.rs`:
- Update `test_local_auto_dream_three_gates_respect_opt_in_idle_interval_active_session_and_lock`: verify `{"version":1,"provider":"hermes"}` returns `None`, while missing `memory.json` defaults to `"wiki"` (requiring `min_sessions` default `3` unless overridden).

In `domains/coding/plugins/features/pi-plugin-memory-hermes/src/tests/preparation.rs`:
- Update `profile_selection_is_read_only_and_disabled_preparation_has_no_storage_side_effects` to assert that missing `memory.json`, `{}`, `{"providers":{"hermes":{"memoryCharLimit":99}}}`, and `{"provider":"wiki"}` all yield `!HermesMemoryPlugin::configured_enabled(&agent).unwrap()`, `HermesMemoryPlugin::prepare(...).unwrap().is_none()`, and `!agent.join("memory/hermes").exists()`, while `{"provider":"hermes"}` yields `configured_enabled == true`, and unknown `"local"` / `"remote"` error with `"registered providers: hermes, wiki"`.
- Add `"provider": "hermes"` to the explicit Hermes preparation fixtures in `factory_preserves_profile_defaults_precedence_and_session_roots`, `user_session_roots_are_plugin_owned_and_explicit_options_override_the_profile`, `factory_uses_workspace_cwd_and_explicit_project_trust`, and `ordinary_runtime_factory_reloads_policy_and_retains_the_previous_generation_on_error`.

- [ ] **Step 3: Run tests to verify they fail**

Run:
```bash
cargo test -p pi-plugin-memory --lib config::tests
cargo test -p pi-plugin-memory-hermes --lib tests::preparation
```
Expected: FAIL (`assertion left == right failed: left: "hermes", right: "wiki"` and `configured_enabled` returning `true` when `memory.json` is missing).

- [ ] **Step 4: Implement default `"wiki"` in `pi-plugin-memory` and `pi-plugin-memory-hermes`**

- In `plugins/features/pi-plugin-memory/src/config.rs`: change `RawMemoryConfigDocument::default().provider` from `HERMES_MEMORY_PROVIDER_ID.to_owned()` to `WIKI_MEMORY_PROVIDER_ID.to_owned()`.
- In `domains/coding/plugins/features/pi-plugin-memory-hermes/src/preparation.rs`:
  - Define `const WIKI_PROVIDER_ID: &str = "wiki";`.
  - Change `MemoryConfigDocument::default().provider` to `WIKI_PROVIDER_ID.to_string()`.
  - In `prepare(...)`, after `if !document.enabled { return Ok(None); }`, return `Ok(None)` when `document.provider == WIKI_PROVIDER_ID`, and format unknown-provider errors as `"memory.json selects unknown provider {}; registered providers: {PROVIDER_ID}, {WIKI_PROVIDER_ID}"`.

- [ ] **Step 5: Run tests to verify they pass**

Run:
```bash
cargo test -p pi-plugin-memory
cargo test -p pi-plugin-memory-hermes
```
Expected: PASS (all unit tests in both crates pass).

- [ ] **Step 6: Run graph change analysis and commit Task 1**

Run:
```bash
node .gitnexus/run.cjs detect-changes --scope all --repo .
git add plugins/features/pi-plugin-memory/src/config.rs \
        plugins/features/pi-plugin-memory/src/dreaming/scheduler.rs \
        domains/coding/plugins/features/pi-plugin-memory-hermes/src/preparation.rs \
        domains/coding/plugins/features/pi-plugin-memory-hermes/src/tests/preparation.rs
git commit -m "feat(memory): default memory.json provider to wiki across memory plugins"
```

---

### Task 2: Align `domains/coding` Runtime Composition and Skill Discovery with Default `"wiki"`

**Files:**
- Modify: `domains/coding/src/skills.rs:368-399`
- Modify: `domains/coding/src/generation/tests/composition.rs:410-460,1421-1461`

**Interfaces:**
- Consumes: Task 1's `load_memory_profile_for_terminal` and `HermesMemoryPlugin::configured_enabled`.
- Produces: Verified `pi-coding` generation composition where `features.memory == true` with missing or empty `memory.json` mounts `WikiMemoryPlugin` (`wiki_note_save` active, Hermes tools/commands/skill roots excluded), and explicit `"provider": "hermes"` mounts `HermesMemoryPlugin`.

- [ ] **Step 1: Run GitNexus impact analysis on `prepare_memory` and `desktop_skill_library`**

Run:
```bash
node .gitnexus/run.cjs impact "prepare_memory" --direction upstream --repo .
node .gitnexus/run.cjs impact "desktop_skill_library" --direction upstream --repo .
```

- [ ] **Step 2: Write updated & new regression tests in `domains/coding`**

- In `domains/coding/src/skills.rs` (`disk_view_preserves_memory_profile_selection_without_opening_stores`):
  Update the table to verify missing `memory.json` (before writing any file) yields `false` for Hermes managed skills, and test `[("{}", false), (r#"{"provider":"wiki"}"#, false), (r#"{"provider":"hermes"}"#, true), (r#"{"enabled":false,"provider":"hermes"}"#, false), (r#"{"provider":"local"}"#, false)]`.
- In `domains/coding/src/generation/tests/composition.rs`:
  - In the explicit Hermes command/skill composition test (~line 415), write `r#"{"version": 1, "provider": "hermes"}"#` to `directory.path().join("memory.json")` before building the Hermes runtime.
  - Replace `test_coding_provider_hermes_and_disabled_preserve_existing_behavior` (~line 1422) with `test_coding_memory_defaults_to_wiki_and_supports_explicit_hermes_or_disabled`:
    1. Missing `memory.json` + `features.memory = true`: asserts `wiki_note_save` is in `tool_specs()`, `memory` and `skill_manage` are absent, and Hermes managed skills under `<agent_dir>/memory/hermes/skills` are NOT loaded.
    2. Explicit `r#"{"version":1,"provider":"hermes"}"#`: asserts `memory` is in `tool_specs()` and `wiki_note_save` is absent.
    3. Explicit `r#"{"version":1,"enabled":false}"#`: asserts neither `memory` nor `wiki_note_save` is in `tool_specs()`.

- [ ] **Step 3: Run `pi-coding` tests to verify everything compiles and passes**

Run:
```bash
cargo test -p pi-coding --lib skills::tests
cargo test -p pi-coding --lib generation::tests::composition
cargo test -p pi-coding --test integration
cargo test -p pi-coding-eval
```
Expected: PASS (all unit, integration, and eval harness tests green).

- [ ] **Step 4: Run graph change analysis and commit Task 2**

Run:
```bash
node .gitnexus/run.cjs detect-changes --scope all --repo .
git add domains/coding/src/skills.rs \
        domains/coding/src/generation/tests/composition.rs
git commit -m "test(coding): verify default wiki memory composition and skill root isolation"
```

---

### Task 3: Gate TUI Auto-Dream and Status Diagnostics on `features.memory` & Sync Docs

**Files:**
- Modify: `apps/pi-cli/src/commands/memory.rs:27-47,336-379`
- Modify: `apps/pi-cli/src/tui/dream.rs:257-320,356-410,607-739`
- Modify: `apps/pi-cli/src/tui/mod.rs:916-958`
- Modify: `apps/pi-cli/tests/memory_cli.rs:33-130`
- Modify: `docs/architecture.md`
- Modify: `apps/pi-cli/README.md`
- Modify: `README.md`
- Modify: `README.zh-CN.md`
- Modify: `docs/superpowers/specs/2026-12-12-wiki-memory-and-dynamic-dreaming-design.md`

**Interfaces:**
- Consumes: Task 1's `load_memory_profile_for_terminal`, `pi_plugin_memory::WIKI_MEMORY_PLUGIN_ID`, `pi_coding::{Config, ProjectTrustEvaluation, ProjectTrustService}`, `pi_settings::{DefaultProjectTrust, SettingsManager}`.
- Produces:
  - `pub(crate) fn is_terminal_memory_feature_enabled(config: &CodingConfig) -> bool` in `apps/pi-cli/src/commands/memory.rs`.
  - `pub(in crate::tui) async fn evaluate_coding_auto_dream_readiness(agent_dir: &Path, terminal_memory_feature_enabled: bool, active_session_ids: &BTreeSet<String>, idle_elapsed: Duration, now_ms: i64, daemon_online_override: Option<bool>) -> Result<Option<LocalAutoDreamLease>, String>` in `apps/pi-cli/src/tui/dream.rs`.

- [ ] **Step 1: Run GitNexus impact analysis on `evaluate_coding_auto_dream_readiness` and `run_memory`**

Run:
```bash
node .gitnexus/run.cjs impact "evaluate_coding_auto_dream_readiness" --direction upstream --repo .
node .gitnexus/run.cjs impact "run_memory" --direction upstream --repo .
```

- [ ] **Step 2: Write failing tests for `features.memory == false` Auto-Dream gate and status reporting**

- In `apps/pi-cli/src/tui/dream.rs` (`mod tests`):
  - Add `test_coding_auto_dream_requires_terminal_memory_feature_enabled`:
    With **no `memory.json`** on disk (defaulting to `"wiki"`), write 3 unanalyzed `.jsonl` sessions under `agent_dir.join("sessions/proj")`:
    - Assert `evaluate_coding_auto_dream_readiness(&agent_dir, false, &BTreeSet::new(), Duration::from_secs(600), 1_750_000_000_000, Some(false)).await.unwrap().is_none()`.
    - Assert `evaluate_coding_auto_dream_readiness(&agent_dir, true, &BTreeSet::new(), Duration::from_secs(600), 1_750_000_000_000, Some(false)).await.unwrap().is_some()`.
  - Update `test_execute_dream_slash_action_offline_status_apply_history`:
    - Verify with default `settings.json` (`features.memory == false`) and no `memory.json`, `/dream status` shows ``Terminal provider: `wiki` (disabled — enable `features.memory`)`` and ``manual only (enable `features.memory` in settings.json or `/features` for coding auto-dream)``.
    - After writing `{"features":{"memory":true}}` to `agent_dir.join("settings.json")`, `/dream status` shows ``Terminal provider: `wiki` (enabled)`` and ``coding auto-dream enabled``.
- In `apps/pi-cli/tests/memory_cli.rs`:
  - Add assertions in `test_offline_pi_memory_status_history_apply_discard_rollback_without_daemon` (or a dedicated `test_pi_memory_status_defaults_to_wiki_and_reflects_memory_feature_gate`) checking that without `memory.json` and without `settings.json`, `pi memory status --json` outputs `"terminalProvider": "wiki"`, `"terminalFeatureEnabled": false`, `"terminalEnabled": false`; and once `settings.json` sets `{"features":{"memory":true}}`, `pi memory status --json` outputs `"terminalProvider": "wiki"`, `"terminalFeatureEnabled": true`, `"terminalEnabled": true`.

- [ ] **Step 3: Run tests to verify they fail**

Run:
```bash
cargo test -p pi-cli --lib tui::dream::tests
cargo test -p pi-cli --test memory_cli
```
Expected: FAIL (compile error on `evaluate_coding_auto_dream_readiness` arity and missing `terminalFeatureEnabled` / feature gate).

- [ ] **Step 4: Implement `features.memory` gating in `commands/memory.rs`, `tui/dream.rs`, and `tui/mod.rs`, plus sync documentation**

1. In `apps/pi-cli/src/commands/memory.rs`:
   - Implement `pub(crate) fn is_terminal_memory_feature_enabled(config: &CodingConfig) -> bool`:
     Load `SettingsManager::new(&config.agent_dir)`, evaluate `cwd` trust non-interactively via `ProjectTrustService::new(&config.agent_dir, config.trust_override, false, pi_settings::DefaultProjectTrust::Ask)` (`matches!(trust.evaluate(&config.cwd), Ok(ProjectTrustEvaluation::Known(true)))`), load `settings.load(&config.settings_context(project_trusted))`, and return `config.effective_features(snapshot.effective()).memory`.
   - Pass `cli` to `run_memory_status(cli, &agent_dir, *json)`. Compute `feature_enabled = resolve_app_config(cli).map(|cfg| is_terminal_memory_feature_enabled(&cfg)).unwrap_or(false)` and `effective_enabled = feature_enabled && terminal_profile.terminal_enabled`. Emit `"terminalFeatureEnabled": feature_enabled` and `"terminalEnabled": effective_enabled` in `--json`, and display `"disabled — enable features.memory"` when `!feature_enabled` in human output.
2. In `apps/pi-cli/src/tui/dream.rs`:
   - Add `terminal_memory_feature_enabled: bool` parameter to `evaluate_coding_auto_dream_readiness`; return `Ok(None)` immediately when `!terminal_memory_feature_enabled`.
   - Pass `&config` into `format_status_action(&config, now_ms)`; compute `feature_enabled = is_terminal_memory_feature_enabled(config)` and `effective_enabled = feature_enabled && terminal_profile.terminal_enabled`. When `!daemon_online && !feature_enabled`, render `auto_dream_label` as `"manual only (enable \`features.memory\` in settings.json or \`/features\` for coding auto-dream)"` and provider state as `"disabled — enable \`features.memory\`"`.
3. In `apps/pi-cli/src/tui/mod.rs`:
   - At `auto_dream_tick.tick()`, compute `let wiki_plugin_active = session.catalog().plugin_order().iter().any(|id| id.as_str() == pi_plugin_memory::WIKI_MEMORY_PLUGIN_ID);` and pass `wiki_plugin_active` to `dream::evaluate_coding_auto_dream_readiness(...)` (or skip spawning altogether when `!wiki_plugin_active`).
4. Sync documentation to state `"wiki"` is the default `memory.json` provider (when `features.memory` is enabled) and `"hermes"` is opt-in via `"provider": "hermes"`:
   - `docs/architecture.md` (Memory systems section around lines 3850 & 3896)
   - `apps/pi-cli/README.md` (around line 763)
   - `README.md` (around lines 388, 460, 506) & `README.zh-CN.md` (around lines 276, 344, 387)
   - `docs/superpowers/specs/2026-12-12-wiki-memory-and-dynamic-dreaming-design.md` (add a brief superseding note on lines 36 & 138 referencing `2026-12-13-wiki-default-memory-provider-design.md`)

- [ ] **Step 5: Run validation gates**

Run:
```bash
cargo test -p pi-plugin-memory -p pi-plugin-memory-hermes -p pi-coding -p pi-daemon -p pi-cli
cargo test -p pi --test dependency_graph
cargo clippy -p pi-plugin-memory -p pi-plugin-memory-hermes -p pi-coding -p pi-cli --all-targets -- -D warnings
cargo fmt --all -- --check
git diff --check
```
Expected: All tests, dependency graph check, Clippy (`-D warnings`), formatting, and whitespace checks PASS.

- [ ] **Step 6: Run graph change analysis and commit Task 3**

Run:
```bash
node .gitnexus/run.cjs detect-changes --scope all --repo .
git add apps/pi-cli/src/commands/memory.rs \
        apps/pi-cli/src/tui/dream.rs \
        apps/pi-cli/src/tui/mod.rs \
        apps/pi-cli/tests/memory_cli.rs \
        apps/pi-cli/README.md \
        README.md \
        README.zh-CN.md \
        docs/architecture.md \
        docs/superpowers/specs/2026-12-12-wiki-memory-and-dynamic-dreaming-design.md \
        docs/superpowers/specs/2026-12-13-wiki-default-memory-provider-design.md \
        docs/superpowers/plans/2026-12-13-wiki-default-memory-provider.md
git commit -m "feat(cli,docs): gate coding auto-dream on features.memory and document wiki default"
```
