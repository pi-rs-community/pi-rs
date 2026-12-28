# Design: Lightweight SWE-bench Evaluation via Generic `pi-eval` Primitives + Driver Script

- **Date:** 2026-12-13
- **Status:** Approved
- **Scope:** `crates/pi-eval`, `domains/coding/eval`, `apps/pi-eval`, `scripts/swebench-eval.py`, and evaluation docs

---

## 1. Intent and Why

`pi-rs` needs a low-cost, local way to benchmark `pi-coding` on **SWE-bench** (`SWE-bench Lite` and `SWE-bench Verified`, including small slices such as `SWE-bench Lite dev`'s 23 tasks) without requiring Docker, heavy container caches, or Python virtual environments.

Rather than hardcoding SWE-bench dataset schemas, Hugging Face HTTP clients, and Git mirror logic into Rust evaluation crates, we split responsibilities cleanly:

1. **Generic foundational primitives in `pi-eval` (Rust):** support running an isolated `CodingEvalHarness` session against a caller-prepared workspace, enforcing a per-run turn ceiling, toggling Coding feature flags per variant, emitting a machine-readable single-run result file, and generating paired comparison reports from `runs.jsonl` + optional external grade overlays. These primitives are reusable across any future external benchmark (Aider Polyglot, Terminal-Bench, Refactor-Bench, etc.).
2. **Lightweight SWE-bench driver script (`scripts/swebench-eval.py`):** pure Python 3.9+ standard library (zero `pip`/`uv`/`datasets`/Docker dependencies) handling Hugging Face dataset fetching & caching, minimal-disk leak-free shallow Git checkouts, `pi-eval exec` invocation, clean unified diff extraction & `git apply --check` verification, incremental official `predictions.jsonl` output (ready for `sb-cli submit` or local Docker evaluation), and `--resume`.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- Keep `crates/pi-eval` 100% domain-neutral (no SWE-bench, Git, or HTTP dependencies).
- Allow `pi-eval exec` to execute one external benchmark task directly against an existing caller-owned workspace directory without copying the directory, stripping `.git`, deleting the workspace on cleanup, or double-hashing thousands of repo files.
- Retain `CodingEvalHarness` isolation for `HOME`, `agent_dir` (copying only `auth.json` and `models.json`), `sessions`, and `ArtifactStore` persistence (`runs.jsonl`, `runs/<run_id>/session.jsonl`, `observation.json`, `run.json`).
- Enforce an optional per-run model turn ceiling (`--max-turns`) cleanly inside the existing `pi-plugin` hook lifecycle so runaway agent loops cannot burn unbounded API tokens.
- Allow toggling first-party Coding feature flags (`--feature <name>[=true|false]`, e.g., `--feature hashline`) per run/variant so SWE-bench slices can compare variants such as standard `edit` vs `hashline_edit`.
- Add `pi-eval compare` to generate `report.json` and `report.txt` from an existing `<artifact_dir>/runs.jsonl`, optionally overlaying external grades (`--grades-file <path.jsonl>`, e.g. local patch-sanity checks or official `sb-cli` verdicts).
- Provide `scripts/swebench-eval.py` supporting `SWE-bench_Lite` (`dev` 23 / `test` 300), `SWE-bench_Verified` (`test` 500), and offline `--dataset-file` JSONL/JSON inputs with flexible slicing (`--limit`, `--offset`, `--repo`, `--instance`) and `--resume`.
- Guarantee zero future-history leakage in the task workspace (`git log --all`, `git tag`, `git branch -a`, `git remote -v` expose only `base_commit` and nothing after it).
- Emit official SWE-bench `predictions.jsonl` (`instance_id`, `model_name_or_path`, `model_patch`) incrementally after each task, along with per-run `patch.diff` and `patch-grades.jsonl`.

### Non-Goals
- Local Docker / OrbStack container execution or in-container `pytest` grading during v1 (deferred cleanly because `predictions.jsonl` is already 100% compatible with `sb-cli` and `swebench.harness.run_evaluation`).
- Concurrent multi-task execution in v1 (sequential execution keeps Git mirror cache access lock-free, disk/memory bounded, and API rate limits predictable).
- Automatic submission to `sb-cli` or interactive Hugging Face login flows (optional `HF_TOKEN` env header is sufficient for public datasets).
- Changes to `crates/pi-agent`, `crates/pi-plugin`, `crates/pi-session`, `apps/pi-cli`, `bindings/pi-napi`, or `packages/pi` (including restoring the removed Node/NAPI `pi-eval` launcher).

### Anti-Goals
- **Future-history leakage:** Never leave branches, tags, remotes, or post-`base_commit` commits reachable inside the agent's workspace `.git`.
- **Disk bloat:** Never full-clone multi-hundred-MB repo histories or leak temporary workspaces on interruption/failure.
- **Misleading score reporting:** Never report local patch-sanity checks (`patch_sanity`) as official SWE-bench unit-test resolution (`Resolved`).
- **Dirty patches:** Never leak `.pi/`, `.eval/`, `__pycache__/`, `*.pyc`, `*.pyo`, `.pytest_cache/`, `.DS_Store`, or `*.egg-info/` into `model_patch`.
- **Breaking existing contracts:** Do not break existing `pi-eval run` CLI arguments, `EvalFixture`'s `PartialEq`/`Eq` derives, `EvalLimits` struct-literal construction, or `runs.jsonl` schema version 1.

---

## 3. Approaches Considered

1. **Rust-only `pi-eval swebench` subcommand:** Embed Hugging Face HTTP client (`reqwest`), SWE-bench row deserialization, Git mirror management, and `predictions.jsonl` export inside `apps/pi-eval` / `domains/coding/eval`.
   - *Trade-off:* Single binary, zero Python, but couples `pi-eval` crates to SWE-bench-specific HTTP/Git/prompt details and requires recompiling Rust whenever tweaking benchmark prompts, diff exclusions, or dataset adapters.
2. **Overload `pi-eval run swebench/...` string case names:** Encode dataset/split/instance selection in case strings and environment variables.
   - *Trade-off:* Minimal CLI enum change, but poor discoverability (`--help`) and awkward slicing UX.
3. **Standalone Python wrapper calling `pi -p` / `--mode json`:** Zero Rust changes, drive the end-user `pi` binary directly.
   - *Trade-off:* Bypasses `CodingEvalHarness` isolation, `runs.jsonl`, normalized `observation.json`, system-prompt capture, `--max-turns`, and `HarnessComparisonReport`.
4. **Hybrid: generic `pi-eval` primitives + zero-dependency Python stdlib driver script (Selected):** Add domain-neutral external-task execution, turn limits, feature overrides, and comparison CLI support to `pi-eval`, paired with `scripts/swebench-eval.py` (Python 3.9+ stdlib only).
   - *Why selected:* Keeps `pi-eval` small, clean, and reusable across future benchmarks; requires zero `pip`/`uv`/Docker setup on macOS; preserves full `pi-eval` telemetry, isolation, and paired comparisons; keeps SWE-bench-specific logic easy to iterate on in a standalone script.

---

## 4. Constraints

- **Target local environment:** macOS Apple Silicon (`arm64`), 36 GiB RAM, ~71 GiB free disk space, system `python3` 3.9.6 (no `pip`/`uv`/`datasets`, no Docker). `scripts/swebench-eval.py` MUST run on Python 3.9+ stdlib only (no PEP 604 `X | Y` runtime type syntax without `from __future__ import annotations`, no third-party imports).
- **Architectural boundaries (`AGENTS.md`):**
  - `crates/pi-eval` remains domain-neutral.
  - `domains/coding/eval` owns Coding product preparation (`Config`, isolated `settings.json`/`memory.json`, feature toggles).
  - `apps/pi-eval` owns CLI parsing, built-in catalog, `exec`, and `compare`.
- **Workspace hygiene:** Never require network access in automated Rust or Python tests. All tests must use deterministic local Git fixtures, scripted/mock providers, and local dataset files.

---

## 5. Detailed Design

### 5.1 `crates/pi-eval` (Domain-Neutral Extensions)

#### 1. `EvalFixture::ExternalDirectory(PathBuf)`
Extend `EvalFixture` in `crates/pi-eval/src/model.rs`:
```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvalFixture {
    Empty,
    Directory(PathBuf),
    /// Run directly inside an existing caller-owned workspace directory.
    /// The runner validates the directory exists, never copies or strips `.git`,
    /// and never deletes the directory during cleanup.
    ExternalDirectory(PathBuf),
}
```
Behavior in `EvalRunner::run` (`crates/pi-eval/src/harness.rs`):
- Still creates `temporary = tempfile::Builder::new().prefix("pi-eval-").tempdir()` and `sessions_dir = temporary.path().join("sessions")`, so `context.root` (used by `CodingEvalHarness` for isolated `home` and `agent_dir`) and `sessions_dir` remain isolated and cleaned up by `RunCleanup`.
- When `case.fixture` is `EvalFixture::ExternalDirectory(path)`:
  - Canonicalize or verify `path.is_dir()`; if missing or not a directory, return `EvalError::Fixture(...)`.
  - Set `workspace = path.clone()` (do NOT call `copy_fixture` and do NOT delete `workspace` on cleanup).
- For `Empty` and `Directory`, behavior is unchanged (`workspace = temporary.path().join("workspace")`).

#### 2. Optional Workspace Snapshot (`EvalCase::capture_workspace_snapshot`)
Add `pub capture_workspace_snapshot: bool` (default `true`) and builder `.capture_workspace_snapshot(bool)` to `EvalCase`:
- When `true` (default): `EvalRunner::run` takes `before` and `after` `snapshot_workspace` snapshots exactly as today.
- When `false`: `EvalRunner::run` skips both `snapshot_workspace` calls and sets `observation.workspace_changes = Vec::new()`. This avoids hashing 6,000+ files twice on large external repositories where Git is the authoritative diff source.

#### 3. Domain-Neutral Turn Ceiling (`MaxTurnsPlugin` & `EvalCase::max_turns`)
Add a public `MaxTurnsPlugin` in `crates/pi-eval/src/limits.rs` (re-exported from `crates/pi-eval/src/lib.rs`) and a builder method `EvalCase::max_turns(max_turns: u32)` (storing `pub max_turns: Option<u32>`, default `None`; `EvalCase::validate` rejects `Some(0)`):
- `MaxTurnsPlugin`:
  - Holds `max_turns: u32`, `turns: Arc<AtomicU32>`, and `limit_reached: Arc<AtomicBool>`.
  - `id()` returns `PluginId::new("pi-eval-max-turns")`.
  - In `turn_start`: increments `turns` (`fetch_add(1, Ordering::SeqCst) + 1`).
  - In `tool_call`: if `turns.load(Ordering::SeqCst) >= self.max_turns`, sets `limit_reached.store(true, Ordering::SeqCst)` and returns:
    ```rust
    ToolCallPatch {
        arguments: None,
        block: Some(ToolCallBlock {
            reason: format!("eval max turns limit ({}) reached", self.max_turns),
            terminate: true,
        }),
    }
    ```
  - Note: Blocking tool calls on turn `max_turns` ensures the agent executes at most `max_turns` provider requests (`max_turns - 1` tool-execution rounds plus the final turn) and terminates cleanly via `AgentLoopStop::TerminatedByTools`.
- Integration in `EvalRunner::run`:
  - When `case.max_turns` is `Some(max_turns)`, `EvalRunner` installs `MaxTurnsPlugin` in `SessionGenerationOverlay` (sharing its `limit_reached` flag with the runner) and resets its counter at the start of each prompt step (or counts across the step — since external tasks have 1 prompt step, per-step reset guarantees consistent behavior even on multi-step cases).
  - If `limit_reached` is `true` after step execution:
    - Keep `execution_outcome` as `EvalExecutionOutcome::Completed` (do not mark as a harness crash so partial work can still be inspected and graded externally, and do not inject a fake `EvalGrade` that would distort `summarize_comparisons`).
    - Append `"eval max turns limit ({max_turns}) reached"` to `observation.errors`.

*(Note: `EvalLimits` keeps its single `pub step_timeout: Duration` field unchanged so existing struct literals remain source-compatible.)*

---

### 5.2 `domains/coding/eval` (Feature Overrides and Project Trust Isolation)

Extend `domains/coding/eval/src/model.rs`, `sandbox.rs`, and `harness.rs`:
- **Project trust option on `CodingEvalOptions` (designer call):**
  - Add `pub trust_project: bool` to `CodingEvalOptions` with `Default` = `true` (preserving exact existing behavior for all built-in `CodingEvalCase`s that author `.pi/` fixtures), plus builder method `CodingEvalCase::trust_project(bool)`.
  - In `domains/coding/eval/src/harness.rs`, replace hardcoded `config.trust_override = Some(true)` with `config.trust_override = Some(options.trust_project)`.
  - Rationale: When `project_trusted == true`, `pi-settings` deep-merges `<workspace>/.pi/settings.json` on top of isolated `agent_dir/settings.json` (allowing an untrusted external repo to override `defaultTools`, `features`, and `shellCommandPrefix` / `HOME` isolation) and loads `<workspace>/.pi/plugins/`. Setting `trust_project = false` for external workspaces isolates `<workspace>/.pi/*` completely while leaving `AGENTS.md`/`CLAUDE.md` discovery unaffected.
- **Strongly typed feature overrides on `CodingEvalVariant`:**
  - Add:
    ```rust
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum CodingFeatureFlag {
        Hashline,
        Memory,
        Subagents,
        Schedule,
        Skills,
        PromptTemplates,
        SessionTransfer,
    }
    ```
    with helper `settings_key(self) -> &'static str` mapping to exact `pi-settings` JSON keys (`"hashline"`, `"memory"`, `"subagents"`, `"schedule"`, `"skills"`, `"promptTemplates"`, `"sessionTransfer"`), and `FromStr` parsing kebab-case / snake_case / camelCase (`"hashline"`, `"memory"`, `"subagents"`, `"schedule"`, `"skills"`, `"prompt-templates"` / `"prompt_templates"` / `"promptTemplates"`, `"session-transfer"` / `"session_transfer"` / `"sessionTransfer"`).
  - Add `pub feature_overrides: BTreeMap<CodingFeatureFlag, bool>` (default empty) and builder `.feature(flag, enabled)` on `CodingEvalVariant`.
  - Update `prepare_isolated_agent_dir` in `domains/coding/eval/src/sandbox.rs`:
    - If `feature_overrides` is non-empty, write `"features": { ... }` into isolated `settings.json`.
    - If `feature_overrides.get(&CodingFeatureFlag::Memory) == Some(&true)`, write `{"version":1,"enabled":true}\n` into isolated `memory.json` (which still lives inside `isolated_home/.pi/agent`, isolated from the user's real `~/.pi/agent`); otherwise keep `{"version":1,"enabled":false}\n`.
- Preserve `CodingEvalHarness::run` signature and all existing defaults unchanged.

---

### 5.3 `apps/pi-eval` (Generic `exec` and `compare` Subcommands)

#### 1. `pi-eval exec`
Executes one external task inside a caller-prepared workspace using `CodingEvalHarness` and `ArtifactStore`:

```text
pi-eval exec
  --workspace <DIR>                    # required; passed as EvalFixture::ExternalDirectory
  --prompt <TEXT> | --prompt-file <PATH>  # exactly one required (clap ArgGroup)
  --case-id <ID>                       # default: "external/task" (validated by EvalCase)
  --provider <PROVIDER>                # or PI_PROVIDER
  --model <MODEL>                      # or PI_MODEL
  --base-url <URL>                     # optional
  --agent-dir <DIR>                    # optional; defaults to pi_coding::default_agent_dir()
  --artifact-dir <DIR>                 # optional; defaults to .eval/<timestamp>-<uuid>
  --variant <NAME>                     # default: "candidate"
  --repetition <N>                     # default: 1 (>= 1)
  --tools <CSV>                        # optional comma-separated active tool list, e.g. read,write,edit,bash,grep,find,ls
  --feature <NAME[=true|false]>        # repeatable; bare <NAME> means =true (e.g. --feature hashline)
  --system-prompt <default|without-pi-docs> # default: default
  --step-timeout <SECS>                # default: 600 (> 0)
  --max-turns <N>                      # optional; 0 or omitted disables turn cap
  --no-workspace-snapshot              # sets capture_workspace_snapshot(false)
  --trust-project                      # default: false (sets trust_override = Some(false) to isolate target repo .pi/*)
  --discover-extensions                # default: false; rejected unless --trust-project is also set
  --extension <SRC>                    # repeatable (parity with `pi-eval run`; requires a JS host embedder)
  --native-plugin <PATH>               # repeatable
  --result-out <PATH>                  # optional; writes machine-readable JSON summary of the EvalRun
```

*(Designer call: `--trust-project` defaults to `false` on `pi-eval exec` so external benchmark repositories cannot override isolated `settings.json` / `HOME` or load untrusted `.pi/plugins/`. Passing `--discover-extensions` without `--trust-project` fails fast with a clear CLI error instead of silently doing nothing. `--extension` is retained on `pi-eval exec` solely for parity with `pi-eval run` / `run_with_js_host`; restoring a standalone Node/NAPI launcher is out of scope.)*

**`--result-out` JSON contract:**
Written atomically (or created/truncated) even when `execution_outcome` is `TimedOut` or `Errored` (whenever `CodingEvalHarness::run` returns `Ok(run)`):
```json
{
  "runId": "<uuid>",
  "caseId": "swebench/sqlfluff__sqlfluff-1625",
  "variant": "candidate",
  "repetition": 1,
  "provider": "openai",
  "model": "gpt-5.4",
  "executionOutcome": "completed",
  "passed": true,
  "maxTurnsReached": false,
  "durationMs": 42150,
  "usage": {
    "inputTokens": 12000,
    "outputTokens": 1800,
    "cacheReadTokens": 0,
    "cacheWriteTokens": 0,
    "totalTokens": 13800,
    "estimatedCostUsd": 0.042,
    "toolCalls": 11
  },
  "errors": [],
  "runDir": "<artifact_dir>/runs/<run_id>"
}
```
- **Exit code:** Exits `0` when `run.execution_outcome == EvalExecutionOutcome::Completed`; exits non-zero (`1`) on `TimedOut`, `Errored`, or fatal harness/CLI error. (Because external tasks have no built-in graders, `run.passed` equals `execution_outcome == Completed`.)
- `pi-eval exec` appends the `EvalRun` to `<artifact_dir>/runs.jsonl` and writes `runs/<run_id>/{run.json, observation.json, workspace-changes.json, session.jsonl}` via `ArtifactStore` identically to `pi-eval run`.

#### 2. `pi-eval compare`
Generates `report.json` and `report.txt` from an existing `<artifact_dir>/runs.jsonl`:

```text
pi-eval compare
  --artifact-dir <DIR>                 # required; reads <DIR>/runs.jsonl, writes <DIR>/report.{json,txt}
  --eval-set <NAME>                    # required; label in the comparison report
  --baseline <VARIANT>                 # required
  --candidate <VARIANT>                # repeatable, at least one required
  --repetitions <N>                    # default: 1
  --case-id <ID>                       # optional repeatable filter; defaults to sorted unique case_ids in runs.jsonl
  --grades-file <PATH>                 # optional JSONL overlay of external grades
  --dedupe-latest                      # optional; keeps the last record per (caseId, variant, repetition) before comparing
```

**`--grades-file` JSONL contract** (one object per line):
```json
{"caseId": "swebench/sqlfluff__sqlfluff-1625", "variant": "default", "repetition": 1, "grader": "swebench_resolved", "score": 1.0, "passed": true, "rationale": "resolved via sb-cli"}
```
- `required` defaults to `true` when omitted.
- When `--grades-file` is provided, matching `(caseId, variant, repetition)` runs have their in-memory `grades` replaced by the overlaid grade(s) before calling `pi_eval::summarize_comparisons` (does not rewrite `runs.jsonl`).
- **Deduplication (designer call):** Because `ArtifactStore::persist_run` is append-only, retried tasks in a resumed `--artifact-dir` leave multiple lines for the same `(case_id, variant, repetition)` in `runs.jsonl`. By default `pi-eval compare` preserves strict `summarize_comparisons` diagnostics (`DuplicateObservation`); passing `--dedupe-latest` deduplicates both `runs.jsonl` (keeping the last `EvalRun` per `(case_id, variant, repetition)`) and `--grades-file` (keeping the last grade set per `(case_id, variant, repetition)`) in memory before calling `summarize_comparisons`.
- Persists `report.json` and `report.txt` via `ArtifactStore::persist_comparison_report` and prints `format_comparison_report(&report)` to stdout.

---

### 5.4 `scripts/swebench-eval.py` (Zero-Dependency SWE-bench Driver)

Implemented in Python 3.9+ standard library only (`argparse`, `json`, `os`, `pathlib`, `shutil`, `subprocess`, `sys`, `tempfile`, `time`, `urllib.parse`, `urllib.request`).

#### CLI Interface
```text
scripts/swebench-eval.py
  --dataset <lite|verified>            # default: lite
  --split <dev|test>                   # default: dev for lite, test for verified; verified rejects dev
  --dataset-file <PATH>                # optional local .jsonl or .json array (bypasses Hugging Face)
  --instance <ID>                      # repeatable filter by exact instance_id
  --repo <OWNER/NAME>                  # repeatable filter by repo (e.g. pytest-dev/pytest)
  --offset <N>                         # default: 0 (applied after --instance/--repo filtering)
  --limit <N>                          # optional cap on number of selected tasks
  --provider <PROVIDER>                # optional if PI_PROVIDER is set
  --model <MODEL>                      # optional if PI_MODEL is set
  --base-url <URL>                     # optional passthrough
  --agent-dir <DIR>                    # optional passthrough
  --artifact-dir <DIR>                 # default: .eval/swebench-<dataset>-<split>-<timestamp>
  --cache-dir <DIR>                    # default: $PI_SWEBENCH_CACHE_DIR or ~/.cache/pi-eval/swebench
  --variant <NAME>                     # default: candidate
  --repetition <N>                     # default: 1
  --model-name-or-path <STR>           # default: pi-rs/<provider>/<model> (or ...@<variant> if variant != candidate)
  --tools <CSV>                        # default: read,write,edit,bash,grep,find,ls
  --feature <NAME[=true|false]>        # repeatable passthrough to pi-eval exec
  --system-prompt <default|without-pi-docs> # passthrough
  --step-timeout <SECS>                # default: 600
  --max-turns <N>                      # default: 40 (0 disables)
  --include-hints                      # default: false (off by default per SWE-bench rules)
  --resume                             # skip (instance_id, variant, repetition) already in predictions file
  --offline                            # forbid HF/GitHub network calls; require local cache hits
  --repo-base-url <URL_OR_PATH>        # default: https://github.com (enables local git fixture tests!)
  --hf-base-url <URL>                  # default: https://datasets-server.huggingface.co
  --pi-eval-bin <PATH>                 # optional explicit binary; otherwise builds/uses target/debug/pi-eval once upfront
  --release                            # when auto-building pi-eval, build/use target/release/pi-eval
  --fail-fast                          # optional; stop immediately on fatal pi-eval exec or provider errors instead of continuing
  --native-plugin <PATH>               # repeatable passthrough
```

*(Designer call: `--extension` is intentionally omitted from `scripts/swebench-eval.py` because the repo's `scripts/pi-eval-dev` is a plain Cargo wrapper without a Node/NAPI JS plugin host.)*

#### Dataset Fetching & Caching
- Dataset mapping:
  - `lite` -> `princeton-nlp/SWE-bench_Lite` (valid splits: `dev`, `test`)
  - `verified` -> `princeton-nlp/SWE-bench_Verified` (valid splits: `test`)
- Cache path: `<cache_dir>/datasets/<dataset>_<split>.jsonl`.
- If `--dataset-file` is given, read directly (supports `.jsonl` line-delimited objects or `.json` array of objects).
- Otherwise, if the cache file exists and is non-empty, read from cache.
- If missing and `--offline` is set, exit with a clear error pointing to the missing cache path.
- Otherwise fetch paginated JSON from `<hf_base_url>/rows?dataset=...&config=default&split=...&offset=<offset>&length=100` (attaching `Authorization: Bearer $HF_TOKEN` when `HF_TOKEN` is set in env) until all `num_rows_total` rows are retrieved, write atomically via temp file + `os.replace` to the cache path.
- Required row fields validated per instance: `instance_id`, `repo`, `base_commit`, `problem_statement` (optional `hints_text`).

#### Minimal-Disk, Leak-Free Git Cache & Workspace Materialization
1. **Per-repo bare cache:** `<cache_dir>/repos/<owner>__<name>.git`.
   - Create lazily with `git init --bare <mirror>` (via temp dir + rename on first creation so partial init is never cached).
   - Check if `refs/swebench/<base_commit>` already resolves in `<mirror>` via `git --git-dir <mirror> rev-parse --verify --quiet refs/swebench/<base_commit>^{commit}`.
   - On cache miss:
     - If `--offline`, fail fast with a clear error.
     - Fetch only the single base commit: `git --git-dir <mirror> fetch --no-tags --depth 1 <remote_url> <base_commit>` where `<remote_url>` is `<repo_base_url>/<repo>.git` (or `<repo_base_url>/<repo>` if `<repo_base_url>` is a local directory path in tests).
     - Verify `FETCH_HEAD` equals `<base_commit>` and pin it: `git --git-dir <mirror> update-ref refs/swebench/<base_commit> FETCH_HEAD`.
2. **Task workspace checkout:** fresh temp directory `ws = tempfile.mkdtemp(prefix="pi-swebench-ws-")` (always cleaned up in a `finally:` block even on failure or `KeyboardInterrupt`):
   - `git init -q <ws>`
   - `git -C <ws> fetch -q --no-tags --depth 1 file://<mirror_abs_path> refs/swebench/<base_commit>`
   - `git -C <ws> checkout -q --detach FETCH_HEAD`
   - Do NOT add any remote (`origin` does not exist).
   - **Invariants verified by tests:** inside `<ws>`, `git rev-parse HEAD == base_commit`, `git log --all` contains only 1 commit (`base_commit`), `git tag -l` is empty, `git remote` is empty.

#### Task Prompt Assembly
The script writes a task prompt file passed via `--prompt-file`:
- States the repository (`repo`), working directory (current workspace), and task objective: diagnose and fix the issue directly in the repository without committing unrelated artifacts or touching external directories.
- Includes `problem_statement` verbatim.
- Only includes `hints_text` when `--include-hints` is explicitly passed and `hints_text` is non-empty.
- Notes that this is a lightweight local checkout without a pre-built container test environment, encouraging careful source reading/grep/minimal targeted edits and running lightweight local syntax/unit checks only if available.

#### Patch Extraction & Local Sanity Verification
After `pi-eval exec` finishes (regardless of whether `executionOutcome` was `completed`, `timed_out`, or `errored`, so partial edits before timeout/turn-cap are never silently lost):
1. Discover untracked files: `git -C <ws> ls-files --others --exclude-standard -z`.
2. Filter out disallowed artifact/junk paths using a deterministic denylist:
   - Any path component equal to `.pi`, `.eval`, `__pycache__`, `.pytest_cache`, `.mypy_cache`, `.ruff_cache`, `.venv`, `venv`, `node_modules`, `.tox`, `.eggs`, or ending in `.egg-info`.
   - Any filename equal to `.DS_Store` or ending in `.pyc` / `.pyo`.
3. For remaining eligible untracked files, run `git -C <ws> add -N -- <paths>` so newly created source files appear in `git diff`.
4. Extract unified diff against explicit `<base_commit>` (capturing unstaged edits, staged edits, **and** any commits the agent may have made during `bash`!):
   - `git -C <ws> diff --binary <base_commit> -- . :(exclude).pi :(exclude).eval :(exclude)__pycache__ :(exclude)*.pyc :(exclude)*.pyo :(exclude).pytest_cache :(exclude).mypy_cache :(exclude).ruff_cache :(exclude).DS_Store :(exclude)*.egg-info`
   - (If binary diff markers appear, record a patch-sanity failure rationale noting binary diff presence.)
5. Verify clean patch applicability when `model_patch.strip()` is non-empty:
   - Reset the disposable `<ws>` back to pristine `<base_commit>`: `git -C <ws> checkout --detach --force <base_commit>` and `git -C <ws> clean -fdx`.
   - Pipe `model_patch` into `git -C <ws> apply --check -`.
   - `patch_sanity_passed = non_empty && !has_binary_diff && apply_check_ok`.
   - If `apply_check_ok` fails, keep `patch.diff` for debugging and set `model_patch = ""` (or record raw diff in `patch.diff` and only emit clean applicable patches in `predictions.jsonl` so `sb-cli` never rejects a malformed diff — wait: recording the invalid diff in `runs/<run_id>/patch.diff` while emitting `""` in `predictions.jsonl` with a clear warning prevents corrupting the whole `sb-cli` batch!).

#### Failure, Output Artifacts, and Resume Semantics (designer call)
Inside `<artifact_dir>`:
- `runs.jsonl` and `runs/<run_id>/{run.json, observation.json, workspace-changes.json, session.jsonl}` (written by `pi-eval exec`)
- `runs/<run_id>/patch.diff` (written by `scripts/swebench-eval.py` whenever a `run_dir` was produced, including timed-out or errored runs for debugging)
- `predictions.jsonl` (single-variant default) — or `predictions-<variant>.jsonl` when `--variant` is not `"candidate"`, and `predictions-<variant>-rep<repetition>.jsonl` when `--repetition > 1` so every predictions file has at most one entry per `instance_id`:
  ```json
  {"instance_id": "sqlfluff__sqlfluff-1625", "model_name_or_path": "pi-rs/openai/gpt-5.4", "model_patch": "diff --git ..."}
  ```
- **Outcome handling & `--resume` state machine:**
  1. **`executionOutcome == "completed"` or `"timed_out"`** (including `maxTurnsReached == true`):
     - Considered terminal for this task. Extract patch, verify `git apply --check`, write `runs/<run_id>/patch.diff`, flush one entry to `predictions*.jsonl` (`model_patch` = clean applicable unified diff, or `""` if empty/invalid), and flush one entry to `patch-grades.jsonl`.
     - On `--resume`, any `instance_id` already present in `predictions*.jsonl` is skipped (`[swebench] skip (resumed): <instance_id>`).
  2. **`executionOutcome == "errored"`** (e.g., transient provider 429/503/network outage) **or fatal `pi-eval exec` failure with no `--result-out`**:
     - Treated as **retriable**, NOT terminal: save `runs/<run_id>/patch.diff` if a `run_dir` exists, record the error in `summary.json`, and **do NOT append** to `predictions*.jsonl` or `patch-grades.jsonl` so a subsequent `--resume` automatically retries the failed task instead of permanently locking in an empty patch.
     - By default, log the failure clearly and continue to the remaining tasks in the slice; if `--fail-fast` is passed, exit non-zero immediately (useful to catch bad credentials early).
     - After a resumed batch that retried errored tasks, run `pi-eval compare --dedupe-latest ...` so duplicate `runs.jsonl` entries from earlier errored attempts do not trigger `DuplicateObservation`.
- `patch-grades.jsonl`: appends one grade line per terminal (`completed` / `timed_out`) task (`caseId: "swebench/<instance_id>"`, `variant`, `repetition`, `grader: "patch_sanity"`, `score: 1.0 | 0.0`, `passed: true | false`, `rationale: "..."`), directly consumable by `pi-eval compare --grades-file <artifact_dir>/patch-grades.jsonl`.
- `summary.json`: summary counts (`selected`, `attempted`, `skipped_resumed`, `completed`, `timed_out`, `errored`, `fatal_exec_errors`, `max_turns_reached`, `non_empty_patches`, `patch_sanity_passed`, aggregate tokens/cost/duration) and paths.
- Script exit code: exits `0` when no fatal exec errors occurred (or when all attempted tasks reached `completed`/`timed_out`), and exits non-zero (`1`) if any task hit `errored` or a fatal `pi-eval exec` failure so callers know `--resume` is needed.
- Final stdout summary explicitly distinguishes:
  - **Local patch sanity** (`patch_sanity_passed / attempted`: non-empty & applies cleanly to `base_commit`)
  - **Official SWE-bench test resolution** (requires `sb-cli` or Docker evaluation), printing the exact next command:
    ```bash
    sb-cli submit swe-bench_lite <split> --predictions_path <predictions_path> --run_id <run_id>
    ```
    (using `swe-bench_verified` when `--dataset verified`).

---

## 6. Testing and Verification Strategy

All automated tests run offline with zero network calls and zero paid API calls:
1. **`crates/pi-eval` unit/integration tests:**
   - `EvalFixture::ExternalDirectory`: runs against a caller-owned temp dir, verifies `.git` is preserved, verifies edits remain after `EvalRunner::run` returns (dir is not deleted), and verifies missing/non-dir path returns `EvalError::Fixture`.
   - `capture_workspace_snapshot(false)`: verifies `observation.workspace_changes` is empty even when workspace files are modified.
   - `MaxTurnsPlugin` / `EvalCase::max_turns`: verifies with `ScriptedProviderPlugin` that an agent trying to make more than `N` turns is halted at turn `N` via `ToolCallBlock { terminate: true }`, records the limit note in `observation.errors`, and keeps `execution_outcome == Completed`.
2. **`domains/coding/eval` tests:**
   - `CodingEvalVariant::feature`: verifies isolated `settings.json` writes exact `pi-settings` `"features"` keys (e.g. `"hashline": true`, `"promptTemplates": false`), and verifies `Memory => true` enables isolated `memory.json` while default keeps it disabled.
   - `CodingEvalOptions::trust_project`: verifies that when `trust_project == false`, `<workspace>/.pi/settings.json` cannot override isolated `defaultTools`, `features`, or `shellCommandPrefix` (preserving `HOME` isolation), while default `trust_project == true` retains existing built-in case behavior.
3. **`apps/pi-eval` tests:**
   - CLI parsing tests for `pi-eval exec` (including rejecting `--discover-extensions` without `--trust-project`) and `pi-eval compare` (including `--dedupe-latest`).
   - End-to-end `exec` test against a mock OpenAI-compatible `axum` fixture server and an external temp workspace verifying `--prompt-file`, `--result-out`, `--no-workspace-snapshot`, `--max-turns`, `.pi/` isolation, and `runs.jsonl` persistence.
   - End-to-end `compare` test reading synthetic `runs.jsonl` + `--grades-file`, verifying both strict `DuplicateObservation` reporting by default and latest-wins deduplication with `--dedupe-latest`.
4. **`scripts/swebench-eval.py` Python `unittest` suite (`scripts/tests/test_swebench_eval.py`):**
   - Local Git fixture repo with commits `C1` (`base_commit`) and `C2` (`future-fix` + `v2-future-tag`): verifies bare shallow cache + detached workspace checkout exposes ONLY `C1` (`git log --all`, `git tag -l`, `git remote` leak checks).
   - Patch extraction tests covering: modified tracked file, newly created untracked file, agent-committed file (`git commit` inside workspace), exclusion of `.pi/` / `.eval/` / `__pycache__/` / `*.pyc`, and `git apply --check` verification.
   - End-to-end dry run using a fake `--pi-eval-bin` stub script + local `--dataset-file` + local `--repo-base-url`, verifying incremental `predictions.jsonl`, `patch.diff`, `patch-grades.jsonl`, retriable `errored` tasks (not committed to `predictions.jsonl` so `--resume` retries them while skipping previously `completed`/`timed_out` tasks), and `--fail-fast`.

---

## 7. What Is Left to the Builder

- Exact internal module decomposition within `crates/pi-eval`, `domains/coding/eval`, and `apps/pi-eval`.
- Exact prompt wording for the SWE-bench issue prompt wrapper (within the constraints of Section 5.4: verbatim `problem_statement`, no `hints_text` unless `--include-hints`, clear instruction to edit the repository directly without leaving scratch files).
- Exact console progress formatting and HTTP retry/backoff details for Hugging Face Datasets Server pagination (e.g., handling transient HTTP 429/503 responses gracefully).
- Choosing between `pi-eval` crate-level integration tests vs binary tests where appropriate.
