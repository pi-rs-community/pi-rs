# Opt-in Safe Replay — Tranche C3 (Codemode Deterministic Sandbox & Replay Journal) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `pi-plugin-codemode` safely resumable across process crashes via a deterministic `rquickjs` runtime (seeded Mulberry32 `Math.random`, monotonic virtual UTC `Date`, sandbox fingerprint) and a self-cleaning per-invocation `.codemode-replay/` journal that replays settled nested calls (including `Promise.all` out-of-order completions) without re-executing side effects.

**Architecture:** Inject deterministic PRNG, monotonic virtual UTC `Date`/`performance.now`, and GC-global removal into `prelude.js` before `lockdown()`. Persist a frozen `Header` (`toolsSnapshot`, `namespacesSnapshot`, `globalsSnapshot`, `storeSnapshot`, `seed`, `startedAtMs`, `fingerprint`), `Admitted(requestId)` records before launching nested calls, and `Settled(deliverySeq, requestId, issuedBeforeDelivery)` records in `<session_dir>/.codemode-replay/<session_id>_<tool_call_id>.jsonl` (`0700`/`0600`), deleting the scratch file on outer `CodemodeTool` settlement or `abandon_interrupted()`.

**Tech Stack:** Rust 2024 (`pi-plugin-codemode`, `pi-coding`), `rquickjs`, SHA-2 (`sha2`), Serde RawValue, Tokio `FuturesUnordered`.

**Spec:** [2026-12-14-opt-in-safe-replay-design.md](../specs/2026-12-14-opt-in-safe-replay-design.md) (§5.3, §7 Tranche C3; requires Tranche C1 merged)

## Global Constraints

- Prerequisite: Tranche C1 (`Tool::replay_policy()`, `ToolInfo.replay`, `AgentSession::resume_interrupted`) must be present; `#![forbid(unsafe_code)]` in `pi-plugin-codemode` MUST remain intact.
- Preserve 100% of existing `domains/coding/plugins/features/pi-plugin-codemode/tests/current_behavior.rs` oracle assertions for normal live runs.
- `.codemode-replay/` directories MUST enforce Unix `0700`, files `0600`, reject symlinks, `sync_data` on append, and delete the per-call scratch file before returning a final `ToolResult` (zero permanent `.jsonl` session bloat).
- During replay, **never** re-execute any nested call that already has a `Settled` record, and **never** re-execute an in-flight (`Admitted`-only) nested call whose stored OR current `ToolReplay` is `Never` (including `write`, `edit`, `bash`, and paid `models.classify` / `models.generateImages`).
- Run GitNexus `impact` before editing existing symbols and `detect-changes` before every commit (`AGENTS.md`).

## Review Focus

1. **Cross-timezone & `Math.random` determinism:** A script branching on `Math.random()`, `Date.now()`, `new Date().getHours()`, and `new Date().getTimezoneOffset()` produces identical call sequences when started under `TZ=Asia/Shanghai` and replayed under `TZ=America/New_York` (pinned in Task 1).
2. **Catalog / MCP drift immunity via frozen `Header` snapshots:** Adding or removing an active MCP/deferred tool or mutating `codemode-store` outside the call between crash and `resume_interrupted()` does not alter `ALL_TOOLS`, `searchTools()`, or `load()` during replay (pinned in Task 2).
3. **`Promise.all` out-of-order completion fidelity:** When `Promise.all([tools.read("slow"), tools.read("fast")])` settles `requestId = 2` before `requestId = 1` on attempt 1, replay delivers `requestId = 2` first (`deliverySeq = 0` gated on `issuedBeforeDelivery == 2`) so microtask ordering and downstream branches match 100% (pinned in Task 2).
4. **Zero double side-effect & zero double billing on mid-flight crash:** In `write` (settled) → `bash` (crashed mid-flight, `Never`) vs `write` (settled) → `grep` (crashed mid-flight, `Safe`), `write` runs once, mid-flight `bash` is NOT re-run (rejects in VM with interrupted error), mid-flight `grep` re-runs once, and `models.classify` usage is counted once (pinned in Task 2).
5. **Fail-closed `ReplayDivergence` & scratch cleanup:** Tampered journal arguments, mismatched `fingerprint`, or early script exit before consuming the journal aborts the VM immediately with zero new host calls and removes the scratch file on settlement (pinned in Task 2 and Task 3).

---

### Task 1: Deterministic `rquickjs` Runtime (`Math.random`, Monotonic Virtual UTC `Date`, GC Lockdown, Fingerprint)

**Files:**
- Modify: `domains/coding/plugins/features/pi-plugin-codemode/src/prelude.js`
- Modify: `domains/coding/plugins/features/pi-plugin-codemode/src/vm.rs`
- Test: `domains/coding/plugins/features/pi-plugin-codemode/src/tests.rs`, `domains/coding/plugins/features/pi-plugin-codemode/tests/current_behavior.rs`

**Interfaces:**
- Produces:
  - `pub(crate) struct DeterministicVmConfig { pub seed: u32, pub started_at_ms: i64 }`
  - `VmInput.deterministic: Option<DeterministicVmConfig>`
  - `Reply.settled_at_ms: Option<i64>` (advancing `prelude.js` `virtualNowMs = Math.max(virtualNowMs, settledAtMs)` on `settle(...)`)
  - `pub(crate) fn sandbox_fingerprint(models_enabled: bool) -> String`

- [ ] **Step 1: Run GitNexus impact analysis on `vm::execute` and `VmInput`**
  - Run: `node .gitnexus/run.cjs impact "VmInput" --direction upstream --repo .`

- [ ] **Step 2: Write failing tests for Mulberry32 `Math.random`, monotonic virtual UTC `Date`, `WeakRef` absence, and `current_behavior` non-regression**
  - In `domains/coding/plugins/features/pi-plugin-codemode/src/tests.rs`: `deterministic_vm_reproduces_random_and_utc_virtual_clock_across_timezones_and_hides_weakref` (Review Focus #1).

- [ ] **Step 3: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-plugin-codemode deterministic_vm`

- [ ] **Step 4: Implement pre-`lockdown()` deterministic setup in `prelude.js` and `sandbox_fingerprint` in `vm.rs`**
  - Delete `WeakRef` / `FinalizationRegistry`; install Mulberry32 `Math.random(seed)`, monotonic `virtualNowMs` `Date` / `Date.now()` / `performance.now()` with UTC-mapped local getters/setters/formatters when `deterministic` config is passed; advance `virtualNowMs` in `settle()`.

- [ ] **Step 5: Verify GREEN including `current_behavior` oracle suite, then commit**
  - Run: `cargo test -p pi-plugin-codemode`
  - Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
  - Commit: `feat(codemode): add deterministic rquickjs PRNG, virtual UTC clock, and sandbox fingerprint`

---

### Task 2: `CodemodeReplayStore` Scratch Journal, Frozen `Start` Snapshots, Dual-Queue `Promise.all` Replay & Divergence Engine

**Files:**
- Create: `domains/coding/plugins/features/pi-plugin-codemode/src/replay.rs`
- Modify: `domains/coding/plugins/features/pi-plugin-codemode/src/catalog.rs`
- Modify: `domains/coding/plugins/features/pi-plugin-codemode/src/lib.rs`
- Test: `domains/coding/plugins/features/pi-plugin-codemode/src/tests.rs`

**Interfaces:**
- Consumes: Task 1 `DeterministicVmConfig` & `sandbox_fingerprint`, Tranche C1 `Tool::replay_policy()` & `ToolInfo.replay`
- Produces:
  - `pub struct CodemodeReplayKey { pub session_id: String, pub run_id: String, pub tool_call_id: String }`
  - `pub trait CodemodeReplayStore: Send + Sync` + `FileCodemodeReplayStore` (`<session_dir>/.codemode-replay/<session_id>_<tool_call_id>.jsonl`, `0700`/`0600`, symlink-rejecting, 7-day / settled-orphan lazy GC)
  - `ConfiguredCodemodePlugin::with_replay_store(options: CodemodeOptions, store: Arc<dyn CodemodeReplayStore>) -> Self`
  - `CodemodeTool::replay_policy(&self) -> ToolReplay` returning `ToolReplay::Safe`

- [ ] **Step 1: Write failing tests for sequential & `Promise.all` replay, frozen catalog/store snapshots, mid-flight `Safe` vs `Never` nested calls, divergence abort, and scratch cleanup**
  - `codemode_replays_settled_writes_and_models_once_reruns_inflight_safe_and_cleans_scratch_file` (Review Focus #2 & #4)
  - `codemode_replays_out_of_order_promise_all_completions_in_exact_delivery_order` (Review Focus #3)
  - `codemode_inflight_unsafe_nested_tool_is_not_reexecuted_on_replay` (Review Focus #4)
  - `codemode_detects_argument_fingerprint_and_early_exit_divergence_without_new_host_calls` (Review Focus #5)

- [ ] **Step 2: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-plugin-codemode codemode_replay`

- [ ] **Step 3: Implement `replay.rs` (`CodemodeReplayStore`, `Header` / `Admitted` / `Settled` JSONL codec) and wire replay state machine in `lib.rs`**
  - Freeze `Catalog` (`toolsSnapshot`, `namespacesSnapshot`, `globalsSnapshot`) and initial `CodemodeStore` (`storeSnapshot`) in `Header` on first run; inject frozen snapshots on rerun.
  - Gate `Settled[delivery_seq]` delivery on `issued_count >= entry.issued_before_delivery`; accumulate recorded `usage` once into final `ToolResult.usage` without re-invoking `context.record_usage`; handle remaining `Admitted`-only calls via dual `ToolReplay::Safe` check (`models.*` inference forced `Never`); remove scratch file on settlement.

- [ ] **Step 4: Verify GREEN across `pi-plugin-codemode`, then commit**
  - Run: `cargo test -p pi-plugin-codemode`
  - Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
  - Commit: `feat(codemode): add self-cleaning replay journal, frozen snapshots, and divergence guard`

---

### Task 3: End-to-End `pi-coding` Session Resume Integration, Architecture Docs Sync & Full Workspace Gates

**Files:**
- Modify: `domains/coding/tests/integration.rs` (or relevant submodule under `domains/coding/tests/`)
- Modify: `docs/architecture.md`
- Modify: `README.md`
- Modify: `README.zh-CN.md`

**Interfaces:**
- Consumes: Tranches C1, C2, and C3 complete surfaces

- [ ] **Step 1: Write end-to-end `pi-coding` integration test exercising C1 + C2 + C3 together**
  - Test scenario: A persisted `pi-coding` session receives a `Deferred` model turn calling `codemode` (which runs `read` + `write` + in-flight `grep`), simulates an abrupt crash, verifies `open_session` does 0 I/O and exposes `pending_recovery()`, then calls `resume_interrupted()` to finish `grep` (with `write` executed only once total), redeems the next `Deferred` final answer, verifies `store()` persistence and `.codemode-replay/` cleanup.

- [ ] **Step 2: Run integration test to verify GREEN**
  - Run: `cargo test -p pi-coding --test integration safe_replay`

- [ ] **Step 3: Update `docs/architecture.md`, `README.md`, and `README.zh-CN.md`**
  - Update `## Session persistence and restore`, `## Codemode execution`, `## Next milestones` in `docs/architecture.md`, and `## Open boundaries` in `README.md` / `README.zh-CN.md` to document Two-Phase `PendingRecovery`, `ToolReplay::Safe`, `DeferredHandle` redemption, and `Codemode` deterministic replay.

- [ ] **Step 4: Run full workspace validation gates (`AGENTS.md` full tier for foundational/session contract updates) and commit**
  - Run:
    ```bash
    cargo fmt --all -- --check
    cargo test --workspace
    cargo clippy --workspace --all-targets -- -D warnings
    git diff --check
    node .gitnexus/run.cjs detect-changes --scope all --repo .
    ```
  - Commit: `docs(architecture): document C1-C3 opt-in safe replay and add end-to-end integration test`
