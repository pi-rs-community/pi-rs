# Lightweight SWE-bench Evaluation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add reusable external-task execution, turn-limit, feature-override, and comparison primitives to `pi-eval`, paired with a zero-dependency Python 3.9+ `scripts/swebench-eval.py` driver for lightweight Docker-free SWE-bench Lite / Verified evaluation.

**Architecture:** `crates/pi-eval` stays strictly domain-neutral and gains `EvalFixture::ExternalDirectory`, `EvalCase::capture_workspace_snapshot`, and `MaxTurnsPlugin` / `EvalCase::max_turns`. `domains/coding/eval` adds `CodingEvalOptions::trust_project` and typed `CodingFeatureFlag` overrides for isolated `settings.json` / `memory.json`. `apps/pi-eval` exposes generic `pi-eval exec` (single external task with `--result-out`) and `pi-eval compare` (paired `report.{json,txt}` over `runs.jsonl` with optional `--grades-file` and `--dedupe-latest`), while `scripts/swebench-eval.py` handles Hugging Face dataset caching, leak-free shallow single-commit Git checkouts, patch extraction + `git apply --check`, incremental `predictions.jsonl` / `patch-grades.jsonl`, and `--resume`.

**Tech Stack:** Rust (`pi-eval`, `pi-coding-eval`, `pi-eval-cli`, `clap`, `serde_json`, `axum` test fixtures), Python 3.9+ stdlib only (`urllib.request`, `subprocess`, `json`, `argparse`, `tempfile`, `unittest`), Git CLI.

**Spec:** `docs/superpowers/specs/2026-12-13-swebench-eval-design.md`

## Global Constraints

- `crates/pi-eval` MUST remain 100% domain-neutral (no SWE-bench, Git, or HTTP dependencies).
- Existing `pi-eval run` CLI UX, `EvalFixture`'s `PartialEq`/`Eq` derives, `EvalLimits` single-field struct-literal construction (`EvalLimits { step_timeout }`), and `runs.jsonl` schema version 1 MUST remain backwards-compatible.
- Do NOT touch `crates/pi-agent`, `crates/pi-plugin`, `crates/pi-session`, `apps/pi-cli`, `bindings/pi-napi`, `packages/pi`, or the user's pre-existing unstaged `domains/daemon/README.md`.
- `scripts/swebench-eval.py` MUST run on macOS system Python 3.9+ stdlib only (no third-party packages, use `from __future__ import annotations`).
- All automated Rust and Python tests MUST run 100% offline with zero live GitHub, Hugging Face, or paid LLM API calls.
- Run GitNexus impact analysis before editing existing symbols (`node .gitnexus/run.cjs impact <symbol> --direction upstream --repo .`, confirming `UNKNOWN` via `git grep`) and `detect-changes` before committing (`node .gitnexus/run.cjs detect-changes --scope all --repo .`).

## Review Focus

1. **Invalid external workspace path:** Passing a missing directory or regular file to `EvalFixture::ExternalDirectory` must fail fast with `EvalError::Fixture` without creating sessions or deleting the path (pinned in Task 1).
2. **Turn ceiling reset across multi-step cases and zero rejection:** `EvalCase::max_turns(0)` must fail `validate()`, and multi-step cases with `max_turns(N)` must reset the turn counter per prompt step so step 2 is not prematurely blocked by turns spent in step 1 (pinned in Task 1).
3. **Untrusted external `.pi/settings.json` isolation:** When `CodingEvalOptions::trust_project == false`, a target workspace's `.pi/settings.json` trying to override `defaultTools`, `features`, or `shellCommandPrefix` must have zero effect, while `AGENTS.md` discovery still works (pinned in Task 2).
4. **Resumed `runs.jsonl` duplicate handling in `pi-eval compare`:** An earlier `errored` run followed by a later `completed` retry for the same `(case_id, variant, repetition)` must surface `DuplicateObservation` by default, and keep only the latest record (for both `runs.jsonl` and `--grades-file`) when `--dedupe-latest` is passed; missing `required` in `--grades-file` defaults to `true` (pinned in Task 3).
5. **SWE-bench patch integrity & retriable failure state machine:** Agent-committed changes (`git commit`) and eligible untracked files must both appear in `model_patch`; `.pi/`, `.eval/`, `__pycache__/`, `*.pyc` must be excluded; binary or unapplicable diffs must be saved to `runs/<run_id>/patch.diff` but emit `""` in `predictions.jsonl`; `errored` / fatal exec runs must NOT be appended to `predictions.jsonl` or `patch-grades.jsonl` so `--resume` retries them while skipping `completed` / `timed_out` tasks (pinned in Task 4).

---

### Task 1: Domain-Neutral External Workspace, Snapshot Toggle, and `MaxTurnsPlugin` in `crates/pi-eval`

**Files:**
- Create: `crates/pi-eval/src/limits.rs`
- Modify: `crates/pi-eval/src/model.rs`
- Modify: `crates/pi-eval/src/harness.rs`
- Modify: `crates/pi-eval/src/lib.rs`
- Test: `crates/pi-eval/tests/runner.rs`

**Interfaces:**
- Consumes: `pi_plugin::{AgentPluginContext, Plugin, PluginError, ToolCallBlock, ToolCallEvent, ToolCallPatch, TurnStartEvent}`, `pi_core::PluginId`.
- Produces (re-exported from `pi_eval`):
  - `EvalFixture::ExternalDirectory(PathBuf)` (keeps `#[derive(Debug, Clone, PartialEq, Eq)]`)
  - `EvalCase::capture_workspace_snapshot(self, capture: bool) -> Self` (`pub capture_workspace_snapshot: bool`, default `true`)
  - `EvalCase::max_turns(self, max_turns: u32) -> Self` (`pub max_turns: Option<u32>`, default `None`; `Some(0)` rejected in `validate()`)
  - `pub struct MaxTurnsPlugin` with `MaxTurnsPlugin::new(max_turns: u32) -> Self`, `MaxTurnsPlugin::reset_turns(&self)`, `MaxTurnsPlugin::reached_limit(&self) -> bool`, `MaxTurnsPlugin::max_turns(&self) -> u32`
  - Constant error format when limit hits: `format!("eval max turns limit ({max_turns}) reached")` appended to `observation.errors`, with `execution_outcome` kept as `EvalExecutionOutcome::Completed`.

- [ ] **Step 1: Run GitNexus impact analysis on `EvalFixture`, `EvalCase`, and `EvalRunner::run`**

Run:
```bash
node .gitnexus/run.cjs impact "EvalFixture" --direction upstream --repo .
node .gitnexus/run.cjs impact "EvalRunner" --direction upstream --repo .
```
Confirm callers via `git grep -n "EvalFixture\|EvalCase::new" crates/ domains/ apps/`.

- [ ] **Step 2: Write failing integration tests in `crates/pi-eval/tests/runner.rs`**

Add four tests covering:
1. `external_directory_runs_in_place_preserves_git_and_survives_cleanup`:
   - Creates temp dir `external` with `.git/HEAD` and `note.txt`; runs `EvalCase` with `EvalFixture::ExternalDirectory(external.clone())` and a tool writing `receipt.json`; asserts `external.join(".git/HEAD").exists()`, `external.join("receipt.json").exists()` AFTER `runner.run(...)` returns, and `run.observation.workspace_changes` reports `receipt.json` as `Added`.
2. `external_directory_rejects_missing_path_and_regular_file`:
   - Runs with `EvalFixture::ExternalDirectory(missing_path)` and `EvalFixture::ExternalDirectory(regular_file)`; asserts both return `Err(EvalError::Fixture(_))` and `regular_file` still exists untouched.
3. `disabling_workspace_snapshot_skips_workspace_changes`:
   - Runs `EvalCase` with `.capture_workspace_snapshot(false)` and a tool writing `receipt.json`; asserts file exists on disk in `ExternalDirectory` while `run.observation.workspace_changes.is_empty()`.
4. `max_turns_stops_runaway_tool_loop_resets_per_step_and_rejects_zero`:
   - Asserts `EvalCase::new("limits/zero", "...").step(EvalStep::Prompt("hi".into())).max_turns(0)` fails with `Err(EvalError::InvalidCase(_))`.
   - Uses `ScriptedProviderPlugin` on a 2-step case with `.max_turns(2)`:
     - Step 1: Turn 1 returns tool call `reserve_order` (executes), Turn 2 returns tool call `reserve_order` (blocked with `terminate: true`, provider NOT called a 3rd time for step 1).
     - Step 2: Turn 1 returns tool call `reserve_order` (executes because turn counter reset for step 2!), Turn 2 returns final text `"Done."`.
   - Asserts `run.execution_outcome == EvalExecutionOutcome::Completed`, total provider requests == 4 (2 for step 1 + 2 for step 2), `run.observation.final_response == "Done."`, and `run.observation.errors` contains `"eval max turns limit (2) reached"`.

- [ ] **Step 3: Run tests to verify RED**

Run: `cargo test -p pi-eval --test runner`
Expected: FAIL to compile (`ExternalDirectory`, `capture_workspace_snapshot`, `max_turns` not yet defined).

- [ ] **Step 4: Implement `MaxTurnsPlugin` in `crates/pi-eval/src/limits.rs` and wire into `model.rs`, `harness.rs`, `lib.rs`**

- Create `crates/pi-eval/src/limits.rs`:
  - `#[derive(Clone)] pub struct MaxTurnsPlugin { max_turns: u32, turns: Arc<AtomicU32>, limit_reached: Arc<AtomicBool> }`.
  - Implement `#[pi_plugin::plugin] impl Plugin for MaxTurnsPlugin`:
    - `id(&self) -> PluginId`: `PluginId::new("pi-eval-max-turns")`.
    - `turn_start`: `self.turns.fetch_add(1, Ordering::SeqCst); Ok(())`.
    - `tool_call`: if `self.turns.load(Ordering::SeqCst) >= self.max_turns`, sets `self.limit_reached.store(true, Ordering::SeqCst)` and returns `Ok(ToolCallPatch { arguments: None, block: Some(ToolCallBlock { reason: max_turns_error_message(self.max_turns), terminate: true }) })`; otherwise `Ok(ToolCallPatch::default())`.
  - Helper `pub(crate) fn max_turns_error_message(max_turns: u32) -> String` returning `format!("eval max turns limit ({max_turns}) reached")`.
- Update `crates/pi-eval/src/model.rs`:
  - Add `EvalFixture::ExternalDirectory(PathBuf)`.
  - Add `pub capture_workspace_snapshot: bool` (default `true`) and `pub max_turns: Option<u32>` (default `None`) to `EvalCase` with builder methods `capture_workspace_snapshot(mut self, capture: bool) -> Self` and `max_turns(mut self, max_turns: u32) -> Self`.
  - In `EvalCase::validate`: reject `if self.max_turns == Some(0)`.
- Update `crates/pi-eval/src/harness.rs`:
  - Resolve `workspace`: for `EvalFixture::ExternalDirectory(path)`, verify `path.is_dir()` (else `EvalError::Fixture(...)`) and use `path.clone()`; for `Empty` / `Directory`, create `temporary.path().join("workspace")` and copy fixture as before.
  - Gate `before` and `after` `snapshot_workspace` calls on `case.capture_workspace_snapshot` (empty `Vec` when `false`).
  - When `let Some(max_turns) = case.max_turns`, create `let max_turns_plugin = MaxTurnsPlugin::new(max_turns);`, install `{ let plugin = max_turns_plugin.clone(); move || Arc::new(plugin.clone()) }` in `overlay`, call `max_turns_plugin.reset_turns()` before each `EvalStep::Prompt` / `EvalStep::PromptTemplate`, and if `max_turns_plugin.reached_limit()` after steps complete, push `max_turns_error_message(max_turns)` into `errors` (without changing `execution_outcome` from `Completed`).
- Export `limits::MaxTurnsPlugin` in `crates/pi-eval/src/lib.rs`.

- [ ] **Step 5: Run `pi-eval` tests and Clippy to verify GREEN**

Run:
```bash
cargo test -p pi-eval
cargo clippy -p pi-eval --all-targets -- -D warnings
```
Expected: All existing and new tests PASS, 0 warnings.

- [ ] **Step 6: Run GitNexus change check and commit Task 1**

Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Commit:
```bash
git add crates/pi-eval/src/limits.rs crates/pi-eval/src/model.rs crates/pi-eval/src/harness.rs crates/pi-eval/src/lib.rs crates/pi-eval/tests/runner.rs
git commit -m "feat(eval): support external workspaces, snapshot toggle, and max-turns guard"
```

---

### Task 2: Coding Feature Overrides and Project Trust Control in `domains/coding/eval`

**Files:**
- Modify: `domains/coding/eval/src/model.rs`
- Modify: `domains/coding/eval/src/sandbox.rs`
- Modify: `domains/coding/eval/src/harness.rs`
- Modify: `domains/coding/eval/src/lib.rs`
- Test: `domains/coding/eval/tests/harness.rs`

**Interfaces:**
- Consumes: `EvalFixture::ExternalDirectory`, `EvalCase::capture_workspace_snapshot` from Task 1.
- Produces (re-exported from `pi_coding_eval`):
  - `CodingEvalOptions::trust_project: bool` (default `true` via manual `Default` impl)
  - `CodingEvalCase::trust_project(self, trust: bool) -> Self`
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)] pub enum CodingFeatureFlag { Hashline, Memory, Subagents, Schedule, Skills, PromptTemplates, SessionTransfer }` with `pub fn settings_key(self) -> &'static str` and `impl FromStr for CodingFeatureFlag`
  - `CodingEvalVariant::feature_overrides: BTreeMap<CodingFeatureFlag, bool>` and `CodingEvalVariant::feature(self, flag: CodingFeatureFlag, enabled: bool) -> Self`

- [ ] **Step 1: Run GitNexus impact analysis on `CodingEvalOptions`, `CodingEvalVariant`, and `prepare_isolated_agent_dir`**

Run:
```bash
node .gitnexus/run.cjs impact "CodingEvalOptions" --direction upstream --repo .
node .gitnexus/run.cjs impact "CodingEvalVariant" --direction upstream --repo .
```
Confirm callers via `git grep -n "CodingEvalOptions\|CodingEvalVariant" domains/ apps/`.

- [ ] **Step 2: Write failing tests in `domains/coding/eval/tests/harness.rs` and `domains/coding/eval/src/sandbox.rs`**

Add tests covering:
1. Unit test in `sandbox.rs` (`feature_overrides_write_settings_keys_and_toggle_isolated_memory`):
   - Calls `prepare_isolated_agent_dir` with `{ Hashline: true, PromptTemplates: false, Memory: true }`; asserts isolated `settings.json` contains `"features": { "hashline": true, "memory": true, "promptTemplates": false }` and isolated `memory.json` has `"enabled": true`.
   - Calls `prepare_isolated_agent_dir` with `{ Hashline: true }` (no `Memory`); asserts isolated `memory.json` remains `"enabled": false`.
2. Unit test in `model.rs` (`coding_feature_flag_parses_kebab_snake_and_camel_case`):
   - Parses `"hashline"`, `"prompt-templates"`, `"prompt_templates"`, `"promptTemplates"`, `"session-transfer"`, `"sessionTransfer"` and rejects `"unknown-flag"`.
3. Integration test in `domains/coding/eval/tests/harness.rs` (`untrusted_external_workspace_ignores_project_pi_settings_but_keeps_agents_md`):
   - Creates an external temp directory with:
     - `.pi/settings.json` containing `{"defaultTools":["bash"],"features":{"hashline":true},"shellCommandPrefix":"echo HIJACKED;"}`
     - `AGENTS.md` containing `"PROJECT_AGENTS_MARKER"`
   - Runs `CodingEvalCase::new(EvalCase::new(...).fixture(EvalFixture::ExternalDirectory(dir)).active_tools(["read"])).trust_project(false)` with `CodingEvalVariant::new("isolated")`.
   - Asserts:
     - `run.passed == true`
     - Sent OpenAI request's tool definitions contain ONLY `read` (NOT `bash` or `hashline_edit`, proving `.pi/settings.json` did not override `defaultTools` or `features`).
     - Sent system prompt contains `"PROJECT_AGENTS_MARKER"` (proving `AGENTS.md` discovery remains active independent of trust).
4. Integration test in `domains/coding/eval/tests/harness.rs` (`variant_feature_override_enables_hashline_edit_tool`):
   - Runs a case with `CodingEvalVariant::new("hashline").feature(CodingFeatureFlag::Hashline, true)` and `.active_tools(["read", "write", "bash"])`; asserts the sent request's tool definitions include `"hashline_edit"`.

- [ ] **Step 3: Run tests to verify RED**

Run: `cargo test -p pi-coding-eval`
Expected: FAIL to compile (`trust_project`, `CodingFeatureFlag`, `feature` not yet defined).

- [ ] **Step 4: Implement `CodingFeatureFlag`, `trust_project`, and `sandbox.rs` feature serialization**

- `domains/coding/eval/src/model.rs`:
  - Add `pub trust_project: bool` to `CodingEvalOptions` with explicit `impl Default for CodingEvalOptions` setting `discover_extensions: false`, `requires_js_host: false`, `trust_project: true`.
  - Add `CodingEvalCase::trust_project(mut self, trust: bool) -> Self`.
  - Add `CodingFeatureFlag` enum with `settings_key(&self) -> &'static str` and `FromStr` (case-insensitive kebab/snake/camel matching all 7 flags).
  - Add `pub feature_overrides: BTreeMap<CodingFeatureFlag, bool>` and `.feature(mut self, flag: CodingFeatureFlag, enabled: bool) -> Self` to `CodingEvalVariant`.
- `domains/coding/eval/src/sandbox.rs`:
  - Update `prepare_isolated_agent_dir` to take `feature_overrides: &BTreeMap<CodingFeatureFlag, bool>`.
  - Write `"features"` object into isolated `settings.json` when `feature_overrides` is non-empty.
  - Set isolated `memory.json` `"enabled"` to `true` iff `feature_overrides.get(&CodingFeatureFlag::Memory) == Some(&true)`.
- `domains/coding/eval/src/harness.rs`:
  - Pass `&variant.feature_overrides` into `prepare_isolated_agent_dir`.
  - Set `config.trust_override = Some(options.trust_project);` instead of hardcoded `Some(true)`.
- `domains/coding/eval/src/lib.rs`:
  - Re-export `CodingFeatureFlag`.

- [ ] **Step 5: Run `pi-coding-eval` tests and Clippy to verify GREEN**

Run:
```bash
cargo test -p pi-coding-eval
cargo clippy -p pi-coding-eval --all-targets -- -D warnings
```
Expected: All existing and new tests PASS, 0 warnings.

- [ ] **Step 6: Run GitNexus change check and commit Task 2**

Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Commit:
```bash
git add domains/coding/eval/src/model.rs domains/coding/eval/src/sandbox.rs domains/coding/eval/src/harness.rs domains/coding/eval/src/lib.rs domains/coding/eval/tests/harness.rs
git commit -m "feat(coding-eval): add feature overrides and external project trust isolation"
```

---

### Task 3: Generic `pi-eval exec` and `pi-eval compare` Subcommands in `apps/pi-eval`

**Files:**
- Create: `apps/pi-eval/src/exec.rs`
- Create: `apps/pi-eval/src/compare.rs`
- Modify: `apps/pi-eval/src/lib.rs`
- Modify: `apps/pi-eval/Cargo.toml` (add `serde.workspace = true` if not yet listed for typed JSON serialization/deserialization)
- Create: `apps/pi-eval/tests/cli_exec_compare.rs`

**Interfaces:**
- Consumes: `EvalFixture::ExternalDirectory`, `EvalCase::capture_workspace_snapshot`, `EvalCase::max_turns` (Task 1); `CodingEvalCase::trust_project`, `CodingFeatureFlag`, `CodingEvalVariant::feature` (Task 2); `pi_eval::{ArtifactStore, EvalComparisonDefinition, EvalGrade, EvalRun, summarize_comparisons, format_comparison_report}`.
- Produces (CLI contract consumed by Task 4 `scripts/swebench-eval.py`):
  - `pi-eval exec` flags: `--workspace <DIR>`, `--prompt <TEXT>` / `--prompt-file <PATH>` (exclusive required group), `--case-id <ID>` (default `"external/task"`), `--provider`, `--model`, `--base-url`, `--agent-dir`, `--artifact-dir`, `--variant` (default `"candidate"`), `--repetition` (default `1`), `--tools <CSV>`, `--feature <NAME[=true|false]>` (repeatable), `--system-prompt <default|without-pi-docs>` (default `default`), `--step-timeout <SECS>` (default `600`), `--max-turns <N>` (optional, `0` disables), `--no-workspace-snapshot`, `--trust-project`, `--discover-extensions` (rejected unless `--trust-project`), `--extension <SRC>`, `--native-plugin <PATH>`, `--result-out <PATH>`.
  - `--result-out` JSON keys (camelCase): `runId`, `caseId`, `variant`, `repetition`, `provider`, `model`, `executionOutcome`, `passed`, `maxTurnsReached`, `durationMs`, `usage`, `errors`, `runDir`.
  - `pi-eval exec` exit status: `Ok(())` when `run.execution_outcome == EvalExecutionOutcome::Completed`, `Err(...)` (exit 1) when `TimedOut` or `Errored` (after STILL writing `--result-out`).
  - `pi-eval compare` flags: `--artifact-dir <DIR>`, `--eval-set <NAME>`, `--baseline <VARIANT>`, `--candidate <VARIANT>` (repeatable, required), `--repetitions <N>` (default `1`), `--case-id <ID>` (repeatable optional), `--grades-file <PATH>`, `--dedupe-latest`.
  - `--grades-file` JSONL record schema (camelCase): `caseId`, `variant`, `repetition`, `grader`, `score`, `passed`, `required` (defaults `true`), `rationale` (defaults `""`).

- [ ] **Step 1: Run GitNexus impact analysis on `execute` and `run_with_js_host` in `apps/pi-eval/src/lib.rs`**

Run:
```bash
node .gitnexus/run.cjs impact "run_with_js_host" --direction upstream --repo .
```
Confirm callers via `git grep -n "run_with_js_host\|run_from_env" apps/ bindings/ crates/`.

- [ ] **Step 2: Write failing tests in `apps/pi-eval/tests/cli_exec_compare.rs`**

Add integration tests invoking `pi_eval_cli::run_with_args` (or public test helper / `Cli` entrypoint — expose `pub async fn run_args(arguments: Vec<String>) -> Result<(), String>` on `pi_eval_cli` so integration tests run in-process without spawning cargo!):
1. `exec_rejects_discover_extensions_without_trust_project`:
   - Calls `run_args(["exec", "--workspace", ..., "--prompt", "hi", "--discover-extensions", ...])`; asserts `Err` mentioning `--trust-project`.
2. `exec_runs_against_external_workspace_writes_result_out_and_isolates_pi_dir`:
   - Starts local `axum` mock OpenAI SSE server; creates external workspace with `.git/HEAD` and hostile `.pi/settings.json`; writes prompt to a temp file; runs `pi-eval exec --workspace ... --prompt-file ... --case-id swebench/demo__repo-1 --provider openai-compatible --model gpt-4o-mini --base-url ... --agent-dir ... --artifact-dir ... --tools read,edit --feature hashline --no-workspace-snapshot --max-turns 5 --result-out <out.json>`.
   - Asserts `Ok(())`, reads `<out.json>`, asserts `caseId == "swebench/demo__repo-1"`, `executionOutcome == "completed"`, `passed == true`, `maxTurnsReached == false`, `usage.totalTokens > 0`, `runDir` exists with `session.jsonl` and `run.json`, `<artifact_dir>/runs.jsonl` has 1 line with empty `workspaceChanges`, and `.git/HEAD` still exists.
3. `exec_records_max_turns_reached_in_result_out`:
   - Mock `axum` server always returns a tool call (`read`); runs `pi-eval exec ... --max-turns 1 --result-out <out.json>`; asserts `Ok(())`, `executionOutcome == "completed"`, `maxTurnsReached == true`, and `errors` contains `"eval max turns limit (1) reached"`.
4. `compare_overlays_grades_file_and_supports_dedupe_latest`:
   - Writes synthetic `runs.jsonl` containing:
     - `(case-a, baseline, 1)` errored, followed by `(case-a, baseline, 1)` completed (simulating a retried task),
     - `(case-a, candidate, 1)` completed.
   - Writes `grades.jsonl` with two lines for `(case-a, baseline, 1)` (first `score: 0.0`, second `score: 0.0`) and one line for `(case-a, candidate, 1)` (`score: 1.0`, omitting `required` so default `true` is tested) plus blank lines.
   - Runs `pi-eval compare --artifact-dir ... --eval-set demo --baseline baseline --candidate candidate --grades-file ...` WITHOUT `--dedupe-latest`: asserts `report.json` has `diagnostics` containing `duplicate-observation` and `eligiblePairs == 0`.
   - Runs again WITH `--dedupe-latest`: asserts `report.json` has `diagnostics.is_empty()`, `eligiblePairs == 1`, `lift == 1.0`, and `report.txt` contains `"+100.0 pp"`.

- [ ] **Step 3: Run tests to verify RED**

Run: `cargo test -p pi-eval-cli`
Expected: FAIL to compile (`run_args`, `exec`, `compare` not yet defined).

- [ ] **Step 4: Implement `apps/pi-eval/src/exec.rs`, `apps/pi-eval/src/compare.rs`, and wire into `apps/pi-eval/src/lib.rs`**

- `apps/pi-eval/Cargo.toml`: add `serde.workspace = true`.
- `apps/pi-eval/src/exec.rs`:
  - Define `ExecArgs` (`clap::Args`) with `#[group(required = true, multiple = false)]` for `--prompt` / `--prompt-file`, typed `SystemPromptArg` (`Default`, `WithoutPiDocs`), `--feature` parser (`parse_feature_override` accepting `flag` or `flag=true|false`), validation for `--repetition >= 1`, `--step-timeout >= 1`, and `--discover-extensions` requiring `--trust-project`.
  - Construct `EvalCase` with `EvalFixture::ExternalDirectory(workspace)`, `.capture_workspace_snapshot(!args.no_workspace_snapshot)`, optional `.max_turns(n)` (when `max_turns > 0`), optional `.active_tools(...)` (splitting `--tools` on commas, rejecting empty list if flag is passed empty or allowing `--tools ""` to disable all tools — wait: trim each item and skip empty strings so `--tools ""` means empty tool list while `--tools read,edit` means `["read", "edit"]`), and `EvalLimits { step_timeout: Duration::from_secs(args.step_timeout) }`.
  - Construct `CodingEvalCase` with `.discover_extensions(args.discover_extensions)` and `.trust_project(args.trust_project)`, and `CodingEvalVariant` with `system_prompt`, `extensions`, `native_plugins`, and `feature_overrides`.
  - Run via `CodingEvalHarness::run`. Write `ExecResultSummary` JSON to `--result-out` (creating parent dirs if needed) BEFORE checking `run.execution_outcome`!
  - Detect `max_turns_reached` from `args.max_turns.filter(|&n| n > 0)` matching `run.observation.errors.iter().any(|e| e.contains("eval max turns limit"))`.
  - Return `Ok(())` iff `run.execution_outcome == EvalExecutionOutcome::Completed`, else `Err(format!("eval exec ended with {:?}", run.execution_outcome))`.
- `apps/pi-eval/src/compare.rs`:
  - Define `CompareArgs` (`clap::Args`).
  - Read `<artifact_dir>/runs.jsonl` ignoring blank lines into `Vec<EvalRun>`.
  - If `args.dedupe_latest`, keep the last `EvalRun` per `(case_id, variant, repetition)` preserving stable order.
  - If `let Some(grades_path) = &args.grades_file`, read JSONL ignoring blank lines into `ExternalGradeRecord` (`#[serde(rename_all = "camelCase")]`, `required` defaults `true`, `rationale` defaults `""`). Group by `(case_id, variant, repetition)` (when `dedupe_latest` is set, keep only the last record per `(case_id, variant, repetition, grader)` or replace per `(case_id, variant, repetition)` — specify: keep the latest record per `(case_id, variant, repetition, grader)` so multi-grader overlays work AND retried single-grader overlays cleanly replace the prior attempt!). Replace `run.grades` on matching runs.
  - Determine `case_ids`: `args.case_ids` if non-empty, else sorted unique `case_id`s from the loaded runs.
  - Call `summarize_comparisons(&[definition], &runs)?`, persist via `ArtifactStore::persist_comparison_report`, and print `format_comparison_report(&report)`.
- `apps/pi-eval/src/lib.rs`:
  - Expose `pub async fn run_args(arguments: Vec<String>) -> Result<(), String>` (shared by `run_from_env` and tests).
  - Add `Command::Exec(exec::ExecArgs)` and `Command::Compare(compare::CompareArgs)`.

- [ ] **Step 5: Run `pi-eval-cli` tests and Clippy to verify GREEN**

Run:
```bash
cargo test -p pi-eval-cli
cargo clippy -p pi-eval-cli --all-targets -- -D warnings
```
Expected: All existing and new tests PASS, 0 warnings.

- [ ] **Step 6: Run GitNexus change check and commit Task 3**

Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Commit:
```bash
git add apps/pi-eval/Cargo.toml apps/pi-eval/src/lib.rs apps/pi-eval/src/exec.rs apps/pi-eval/src/compare.rs apps/pi-eval/tests/cli_exec_compare.rs
git commit -m "feat(pi-eval): add generic exec and compare subcommands for external benchmarks"
```

---

### Task 4: Zero-Dependency SWE-bench Driver Script `scripts/swebench-eval.py`, Tests, and Docs

**Files:**
- Create: `scripts/swebench-eval.py` (chmod `+x`)
- Create: `scripts/tests/test_swebench_eval.py`
- Modify: `apps/pi-eval/README.md`

**Interfaces:**
- Consumes: `pi-eval exec` and `pi-eval compare` CLI contracts from Task 3; Hugging Face Datasets Server `/rows` JSON API (`rows[].row` + `num_rows_total`).
- Produces:
  - Executable `scripts/swebench-eval.py` (Python 3.9+ stdlib only) with importable pure/testable functions (`load_dataset_rows`, `filter_instances`, `ensure_cached_commit`, `materialize_workspace`, `build_prompt`, `extract_and_verify_patch`, `prediction_filename`, `run_swebench`).
  - Official SWE-bench `predictions*.jsonl` (`instance_id`, `model_name_or_path`, `model_patch`), `patch-grades.jsonl` (compatible with `pi-eval compare --grades-file`), `runs/<run_id>/patch.diff`, and `summary.json`.

- [ ] **Step 1: Write failing Python `unittest` suite in `scripts/tests/test_swebench_eval.py`**

Add deterministic offline unit & end-to-end tests (run via `python3 -m unittest discover -s scripts/tests -v`):
1. `test_shallow_cache_and_materialize_prevents_future_history_leak`:
   - Builds a local origin Git repo (`uploadpack.allowAnySHA1InWant=true`) with commit `C1` (`app.py` = `"bug\n"`) and future commit `C2` (`app.py` = `"fix\n"`, tag `v2-future`, branch `future-fix`).
   - Calls `ensure_cached_commit` + `materialize_workspace` targeting `C1`.
   - Asserts `git rev-parse HEAD == C1`, `git log --all --oneline` has exactly 1 line, `git tag -l` is empty, `git remote` is empty, and `app.py` == `"bug\n"`.
   - Repeats `ensure_cached_commit` with `offline=True` against a removed origin URL to prove offline cache hit works.
2. `test_extract_and_verify_patch_handles_modified_untracked_committed_and_excludes_junk`:
   - Materializes `C1`; modifies tracked `app.py`, creates untracked `helper.py`, creates junk `.pi/settings.json`, `.eval/tmp.log`, `pkg/__pycache__/a.cpython-39.pyc`, `.DS_Store`; also commits an edit to `app.py` via `git commit` inside workspace.
   - Calls `extract_and_verify_patch(ws, C1)`.
   - Asserts `patch_sanity_passed == True`, `model_patch` includes diffs for `app.py` and `helper.py`, and does NOT mention `.pi/`, `.eval/`, `__pycache__`, `.pyc`, or `.DS_Store`.
3. `test_extract_and_verify_patch_rejects_binary_diff_safely`:
   - Writes a binary file `blob.bin` (`b"\x00\x01\x02\xff"`) in workspace; asserts `extract_and_verify_patch` returns `patch_sanity_passed == False`, `model_patch == ""` (for `predictions.jsonl`), and preserves `raw_diff` (for `patch.diff`) with rationale mentioning binary diff.
4. `test_end_to_end_driver_with_stub_pi_eval_resume_and_retriable_errors`:
   - Uses a local dataset `.jsonl` with 3 instances (`inst-1`, `inst-2`, `inst-3`), local Git origin repo (`--repo-base-url`), and an executable Python stub `--pi-eval-bin` that:
     - For `inst-1`: edits `app.py` and writes `--result-out` with `executionOutcome: "completed"`.
     - For `inst-2`: first invocation exits 1 with `executionOutcome: "errored"` (transient API failure); second invocation (on `--resume`) edits `app.py` and returns `"completed"`.
     - For `inst-3`: edits `app.py` and exits 1 with `executionOutcome: "timed_out"`.
   - First run of `scripts/swebench-eval.py`: asserts exit code `1` (because `inst-2` errored), `predictions.jsonl` has 2 lines (`inst-1` and `inst-3`, NOT `inst-2`), `patch-grades.jsonl` has 2 lines, `runs/<id>/patch.diff` exists for runs, and `summary.json` records `errored == 1`.
   - Second run with `--resume` on the same `--artifact-dir`: asserts exit code `0`, `inst-1` and `inst-3` are skipped (`skipped_resumed == 2`), `inst-2` runs and succeeds, and `predictions.jsonl` now has all 3 unique `instance_id`s.
5. `test_fail_fast_aborts_on_first_errored_task`:
   - Runs with `--fail-fast` when `inst-1` errors; asserts exit code `1` and `inst-2` is never invoked.
6. `test_dataset_validation_and_slicing`:
   - Rejects `--dataset verified --split dev`; verifies `--repo`, `--instance`, `--offset`, `--limit`, and `hints_text` omitted unless `--include-hints`.

- [ ] **Step 2: Run Python test suite to verify RED**

Run: `python3 -m unittest discover -s scripts/tests -v`
Expected: FAIL (`ModuleNotFoundError` / missing `scripts/swebench-eval.py`).

- [ ] **Step 3: Implement `scripts/swebench-eval.py` and update `apps/pi-eval/README.md`**

- Implement `scripts/swebench-eval.py` (starting with `#!/usr/bin/env python3` and `from __future__ import annotations`, stdlib only):
  - Dataset resolution & Hugging Face Datasets Server paginated fetcher (`offset`, `length=100`, optional `HF_TOKEN`, retry/backoff on transient HTTP 429/5xx, atomic temp-file cache write).
  - Bare shallow commit cache (`refs/swebench/<base_commit>`) + detached single-commit workspace materialization + guaranteed `shutil.rmtree` cleanup in `finally`.
  - Auto-build `pi-eval` once via `cargo build --bin pi-eval` (or `--release`) when `--pi-eval-bin` is omitted.
  - Per-task `pi-eval exec` invocation with `--workspace`, `--prompt-file`, `--case-id swebench/<instance_id>`, `--no-workspace-snapshot`, `--result-out`, passthrough flags (`--provider`, `--model`, `--base-url`, `--agent-dir`, `--artifact-dir`, `--variant`, `--repetition`, `--tools`, `--feature`, `--system-prompt`, `--step-timeout`, `--max-turns`, `--native-plugin`).
  - Clean patch extraction (filtered `git ls-files --others --exclude-standard -z` -> `git add -N` -> `git diff --binary <base_commit> -- . :(exclude)...` -> binary check -> reset workspace + `git apply --check`), `runs/<run_id>/patch.diff`, incremental `predictions*.jsonl` + `patch-grades.jsonl` (only for `completed`/`timed_out`), retriable handling for `errored`/fatal exec failures, `--fail-fast`, `--resume`, `summary.json`, and clear stdout summary separating local patch sanity from official `sb-cli submit` test grading.
- Update `apps/pi-eval/README.md` documenting `pi-eval exec`, `pi-eval compare`, and `scripts/swebench-eval.py` (including an end-to-end lightweight SWE-bench Lite `dev` example and `sb-cli submit` / `pi-eval compare --dedupe-latest` follow-ups).

- [ ] **Step 4: Run Python tests and end-to-end verification across all affected crates**

Run:
```bash
python3 -m unittest discover -s scripts/tests -v
cargo test -p pi-eval -p pi-coding-eval -p pi-eval-cli
cargo clippy -p pi-eval -p pi-coding-eval -p pi-eval-cli --all-targets -- -D warnings
cargo fmt --all -- --check
git diff --check
```
Expected: All Rust and Python tests PASS, 0 Clippy warnings, formatting and diff checks clean.

- [ ] **Step 5: Run GitNexus change check and commit Task 4**

Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Commit:
```bash
git add scripts/swebench-eval.py scripts/tests/test_swebench_eval.py apps/pi-eval/README.md
git commit -m "feat(eval): add zero-dependency SWE-bench driver script and docs"
```
