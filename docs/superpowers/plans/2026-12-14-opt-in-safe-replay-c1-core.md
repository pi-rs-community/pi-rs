# Opt-in Safe Replay — Tranche C1 (Core v4 Recovery & Safe Tool Replay) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver the two-phase Pi v4 `PendingRecovery` state machine, live `StepAttempt` / `ToolStarted` intent journaling, dual-end `ToolReplay::Safe` tool re-execution with `restart_limit` crash-loop breaking, and opt-in resume across TUI (`/continue`), CLI (`--resume-run`), RPC, and `pi-daemon` (`recovered_from_crash`).

**Architecture:** Promote `ToolReplay` into `pi-core` and add a default `Tool::replay_policy() -> ToolReplay::Never` on `pi-plugin::Tool` (opting in only pure read-only `read`, `grep`, `find`, `ls`, `tool_search`). Wire live `StepAttempt` and `ToolStarted` `LaneRecord` writes in `pi-agent`/`pi-session`, keep `open_session` strictly zero-I/O by holding an observable `PendingSessionRecovery` (preserved across `/reload` and `/quit`), auto-run `abandon_interrupted()` before any history-mutating/forking operation, and execute `resume_interrupted(ReplayOptions)` on explicit opt-in or daemon crash recovery.

**Tech Stack:** Rust 2024 (`pi-core`, `pi-plugin`, `pi-agent`, `pi-session-store`, `pi-session`, `pi-rpc`, `pi-daemon`, `pi-cli`), Serde RawValue, Tokio, Ratatui.

**Spec:** [2026-12-14-opt-in-safe-replay-design.md](../specs/2026-12-14-opt-in-safe-replay-design.md) (§1–§5.1, §7 Tranche C1)

## Global Constraints

- Preserve Pi v4 JSONL backward/forward compatibility: zero new `LaneRecordType` variants (encode crash-loop attempt markers via zero-usage `LaneRecordEntry::Usage` with `UsageAttribution::Adjustment`), and never append `SessionEntry::Custom` during recovery tracking (must not overwrite `own_entries.last()`).
- Keep `NATIVE_PLUGIN_ABI_VERSION == 45` and `CHANNEL_PLUGIN_ABI_VERSION == 5`; `crates/pi-session-store` retains zero `std::fs` and zero `tokio` dependencies (`crates/pi/tests/dependency_graph.rs`).
- `open_session`, `/resume`, `pi --continue` (without `--resume-run`), `/reload`, `/quit`, `close`, and `pi doctor` MUST perform zero provider I/O, zero `Tool::execute` calls, and must NOT call `abandon_interrupted()`.
- Re-executing a `Safe` tool MUST require BOTH stored `ToolStarted.replay == ToolReplay::Safe` AND current generation `tool.replay_policy() == ToolReplay::Safe`, reuse `effective_args` and `result_entry_id` without appending a duplicate `ToolStarted`, and re-check `PluginDriver::tool_call` blocking rules (`block` / `terminate`) before `execute()`.
- Run GitNexus `node .gitnexus/run.cjs impact "<Symbol>" --direction upstream --repo .` before editing existing symbols (confirm `UNKNOWN` via text search) and `node .gitnexus/run.cjs detect-changes --scope all --repo .` before every commit (`AGENTS.md`).

## Review Focus

1. **Non-destructive `/reload` and `/quit` on an interrupted session:** Opening a crashed session, running `/reload` (or closing and reopening the `SessionStore`), and then calling `resume_interrupted()` still finds and resumes the open operation instead of prematurely closing it as `Aborted` (pinned in Task 3).
2. **Tightened security rules across restart (`permissions.deny` / budget gate on `Safe` replay):** A `read` tool recorded as `ToolReplay::Safe` before crash is still blocked fail-closed during `resume_interrupted()` if the new generation's `tool_call` hook denies that path (pinned in Task 3).
3. **Crash-loop poison pill (`restart_limit`):** A `Safe` tool or model step that crashes 5 consecutive times at the same `anchor_seq` trips `ResumeOutcome::CircuitBroken` on attempt 6 without calling `Tool::execute` or `Provider::stream`, while advancing to a new persisted entry resets the counter to `0` (pinned in Tasks 2 and 3).
4. **Fork / prompt / branch-switch hygiene over unfinished `toolCall`s:** Calling `prompt("new")`, `fork`, or `navigate_tree` while `pending_recovery().is_some()` first persists `interrupted` `ToolResultMessage`s and `OperationFinished::Aborted`, leaving zero dangling `toolCall`s in parent or forked child branches (pinned in Task 3).
5. **`pi-daemon` crash recovery without duplicate User messages:** When `DaemonSessionRunner::execute_claim` processes a `claim.recovered_from_crash == true` event whose session already has `pending_recovery().is_some()`, it calls `resume_interrupted()` rather than `prompt()`, leaving exactly 1 User message in the transcript (pinned in Task 4).

---

### Task 1: Promote `ToolReplay` to `pi-core`, Expose `Tool::replay_policy()`, and Mark Built-in Read-Only Tools `Safe`

**Files:**
- Modify: `crates/pi-core/src/tool.rs`
- Modify: `crates/pi-core/src/lib.rs`
- Modify: `crates/pi-session-store/src/types.rs`
- Modify: `crates/pi-telemetry/src/lib.rs`
- Modify: `crates/pi-plugin/src/tool.rs`
- Modify: `crates/pi-plugin/src/registry.rs`
- Modify: `crates/pi-plugin/src/lib.rs`
- Modify: `domains/coding/plugins/core/pi-plugin-read/src/lib.rs`
- Modify: `domains/coding/plugins/core/pi-plugin-grep/src/lib.rs`
- Modify: `domains/coding/plugins/core/pi-plugin-find/src/lib.rs`
- Modify: `domains/coding/plugins/core/pi-plugin-ls/src/lib.rs`
- Modify: `plugins/features/pi-plugin-tool-search/src/lib.rs`
- Test: `crates/pi-plugin/src/tool.rs`, `domains/coding/tests/integration.rs`

**Interfaces:**
- Produces:
  - `pi_core::ToolReplay` (`#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)] #[serde(rename_all = "snake_case")] pub enum ToolReplay { #[default] Never, Safe }`), re-exported by `pi_session_store::ToolReplay` and `pi_plugin::ToolReplay`
  - `pi_plugin::Tool::replay_policy(&self) -> ToolReplay` (default `ToolReplay::Never`; `ScopedTool` returns `ToolReplay::Never` when `!self.allowed`)
  - `pi_plugin::ToolInfo.replay: ToolReplay`

- [ ] **Step 1: Run GitNexus impact analysis on `ToolReplay`, `ToolInfo`, and `Tool`**
  - Run: `node .gitnexus/run.cjs impact "ToolInfo" --direction upstream --repo .` (confirm struct-literal call sites with `grep -rn "ToolInfo {" crates/ plugins/ domains/`).

- [ ] **Step 2: Write failing tests for default `Never`, `ScopedTool` gating, and Coding built-in `Safe` classification**
  - In `crates/pi-plugin/src/tool.rs`: `replay_policy_defaults_to_never_and_denied_scope_downgrades_safe_to_never` (asserts default `Tool` -> `ToolReplay::Never`, `Safe` tool wrapped in denied `ScopedTool` -> `ToolReplay::Never`, and `FrozenRegistries::nested_tools` populates `ToolInfo.replay`).
  - In `domains/coding`: test asserting `read`, `grep`, `find`, `ls`, `tool_search` report `ToolReplay::Safe` while `write`, `edit`, `hashline_edit`, `bash`, `powershell`, `codemode` (pre-C3) report `ToolReplay::Never`.

- [ ] **Step 3: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-plugin replay_policy && cargo test -p pi-coding replay_policy`

- [ ] **Step 4: Implement `pi_core::ToolReplay`, `Tool::replay_policy()`, `ToolInfo.replay`, and built-in read-only `Safe` overrides**
  - Move `ToolReplay` to `crates/pi-core/src/tool.rs`, re-export in `pi-session-store` and `pi-plugin`, align `pi-telemetry`, update `ToolInfo` construction in `FrozenRegistries`, and implement `fn replay_policy(&self) -> ToolReplay { ToolReplay::Safe }` on `read`, `grep`, `find`, `ls`, and `tool_search`.

- [ ] **Step 5: Verify GREEN and dependency boundaries, then commit**
  - Run: `cargo test -p pi --test dependency_graph && cargo test -p pi-plugin -p pi-session-store -p pi-coding replay_policy`
  - Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
  - Commit: `feat(core,plugin,coding): promote ToolReplay and declare replay_policy on read-only tools`

---

### Task 2: Crash-Loop Attempt Ledger (`pi-session-store`) and Live `StepAttempt` / `ToolStarted` Recording (`pi-agent` & `pi-session`)

**Files:**
- Modify: `crates/pi-session-store/src/store.rs`
- Modify: `crates/pi-session-store/src/lib.rs`
- Modify: `crates/pi-agent/src/tool_scheduler.rs`
- Modify: `crates/pi-agent/src/agent_loop.rs`
- Modify: `crates/pi-agent/src/lib.rs`
- Modify: `crates/pi-session/src/runtime/activity.rs`
- Modify: `crates/pi-session/src/runtime/run.rs`
- Modify: `crates/pi-session/src/runtime/compaction/mod.rs`
- Modify: `crates/pi-session/src/runtime/navigation.rs`
- Test: `crates/pi-session-store/src/reducer.rs`, `crates/pi-session/src/runtime/tests.rs`

**Interfaces:**
- Consumes: `pi_core::ToolReplay`, `pi_plugin::Tool::replay_policy`
- Produces:
  - `SessionStore::record_recovery_attempt(&self, lane: &str, run_id: &str, anchor_seq: u64, attempt: u32) -> Result<SharedLaneRecord, HistoryError>`
  - `SessionStore::consecutive_recovery_attempts(&self, lane: &str, run_id: &str, anchor_seq: u64) -> Result<u32, HistoryError>`
  - `pi_agent::ToolExecutionIntent { pub tool_index: usize, pub tool_call_id: ToolCallId, pub tool_name: String, pub effective_args: Arc<RawValue>, pub replay: ToolReplay }`
  - `pi_agent::ToolIntentSink: Send + Sync` (`fn record_tool_started(&self, intent: ToolExecutionIntent) -> Result<String, String>`)

- [ ] **Step 1: Run GitNexus impact analysis on `ToolScheduler::execute_batch` and `SessionStore`**
  - Run: `node .gitnexus/run.cjs impact "execute_batch" --direction upstream --repo .`

- [ ] **Step 2: Write failing tests for v4 recovery-attempt markers and live `StepAttempt` / `ToolStarted` journal emission**
  - In `crates/pi-session-store/src/reducer.rs`: `recovery_attempt_adjustment_markers_preserve_v4_stats_and_deferred_newest_own_and_reset_on_new_anchor` (Review Focus #3: verifies 0 token/cost impact, `own_entries.last()` `StopReason::Deferred` stays intact, and advancing `anchor_seq` resets `consecutive_recovery_attempts` to `0`).
  - In `crates/pi-session/src/runtime/tests.rs`: `live_run_records_step_attempts_and_tool_started_intents_with_matching_provisioned_entry_ids` (verifies `StepAttempt` precedes provider stream, `ToolStarted` precedes `Tool::execute` with post-`tool_call`-hook `effective_args` and `ToolReplay`, blocked/invalid `Immediate` calls omit `ToolStarted`, and `validate_record_log` passes at every cut point).

- [ ] **Step 3: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-session-store recovery_attempt_adjustment && cargo test -p pi-session live_run_records_step_attempts`

- [ ] **Step 4: Implement `SessionStore` recovery attempt helpers and live `StepAttempt` / `ToolStarted` wiring**
  - Encode `{"piRs.recoveryAttempt": {"anchorSeq": anchor_seq, "attempt": attempt}}` inside `UsageAttribution::Adjustment` with `SessionUsage::default()`.
  - Thread optional `Arc<dyn ToolIntentSink>` into `ToolScheduler` / `AgentLoop`; record `StepAttempt` before Assistant / Compaction / BranchSummary requests and commit produced entries under their provisioned `result_entry_id`.

- [ ] **Step 5: Verify GREEN across `pi-session-store`, `pi-agent`, and `pi-session`, then commit**
  - Run: `cargo test -p pi-session-store -p pi-agent -p pi-session`
  - Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
  - Commit: `feat(session,agent): record live v4 StepAttempt/ToolStarted intents and crash-loop markers`

---

### Task 3: Two-Phase `PendingRecovery`, `abandon_interrupted()` Gate, and `resume_interrupted()` Safe Replay Orchestrator

**Files:**
- Modify: `crates/pi-session/src/runtime/recovery.rs`
- Modify: `crates/pi-session/src/runtime/events.rs`
- Modify: `crates/pi-session/src/runtime/mod.rs`
- Modify: `crates/pi-session/src/runtime/run.rs`
- Modify: `crates/pi-session/src/runtime/delivery.rs`
- Modify: `crates/pi-session/src/runtime/compaction/mod.rs`
- Modify: `crates/pi-session/src/runtime/navigation.rs`
- Modify: `crates/pi-session/src/management/replacement.rs`
- Modify: `crates/pi-session/src/lib.rs`
- Test: `crates/pi-session/src/runtime/tests.rs`, `crates/pi-session/src/management/tests.rs`

**Interfaces:**
- Consumes: Task 1 & Task 2 interfaces
- Produces:
  - `pub struct ReplayOptions { pub restart_limit: u32 }` (`Default`: `5`)
  - `pub enum PendingRecoveryPhase { ModelStep, DeferredPoll { provider: ProviderId, model_id: ModelId, handle_id: String }, ToolBatch, Compaction, Navigation }`
  - `pub struct PendingToolSummary { pub tool_index: usize, pub tool_call_id: ToolCallId, pub tool_name: String, pub started: bool, pub result_exists: bool, pub can_replay_safely: bool }`
  - `pub struct PendingRecoverySummary { pub run_id: String, pub kind: OperationKind, pub phase: PendingRecoveryPhase, pub unresolved_tools: Vec<PendingToolSummary>, pub consecutive_restarts: u32 }`
  - `pub enum ResumeOutcome { NothingToResume, Completed(Option<AgentLoopOutcome>), CircuitBroken { run_id: String, attempts: u32 } }`
  - `AgentSession::pending_recovery(&self) -> Option<PendingRecoverySummary>`
  - `AgentSession::abandon_interrupted(&self) -> Result<bool, SessionError>`
  - `AgentSession::resume_interrupted(&self, options: ReplayOptions) -> Result<ResumeOutcome, SessionError>`
  - `AgentSessionSnapshot.pending_recovery: Option<PendingRecoverySummary>`

- [ ] **Step 1: Run GitNexus impact analysis on `recover_interrupted_state`, `SessionRecoveryPlan`, and `AgentSessionSnapshot`**
  - Run: `node .gitnexus/run.cjs impact "SessionRecoveryPlan" --direction upstream --repo .`

- [ ] **Step 2: Write failing unit & integration tests covering all 5 C1 recovery invariants**
  - `open_interrupted_session_performs_zero_io_and_preserves_pending_recovery_across_reload_and_reopen` (Review Focus #1)
  - `mutating_operations_prompt_compact_tree_and_fork_auto_abandon_and_persist_interrupted_tool_results` (Review Focus #4)
  - `resume_interrupted_skips_settled_reruns_dual_safe_with_policy_recheck_and_errors_unsafe_before_continuing_llm` (Review Focus #2: parallel + sequential tool batches, tightened `tool_call` deny hook blocks `Safe` rerun)
  - `resume_interrupted_trips_circuit_breaker_at_restart_limit_without_invoking_tools_or_provider` (Review Focus #3)

- [ ] **Step 3: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-session interrupted`

- [ ] **Step 4: Implement two-phase `PendingSessionRecovery`, `abandon_interrupted()`, auto-abandon admission gates, and `resume_interrupted()`**
  - Keep `open_session` applying only `pending_writes` and populating `PendingSessionRecovery` without writing `OperationFinished`.
  - Gate `prompt*`, `deliver_message`, `run_next_queued`, `compact`, `navigate_tree`, and `fork` on `self.abandon_interrupted_if_pending().await?`; leave `/reload`, `close`, and read-only snapshots untouched.
  - Implement `resume_interrupted` for `ModelStep`, `ToolBatch` (skip settled, dual-`Safe` rerun with read-only `tool_call` block/terminate check and reused `effective_args`/`result_entry_id`, `Never` persisted error, unstarted normal launch), `Compaction`, and `Navigation`.

- [ ] **Step 5: Verify GREEN across `pi-session`, then commit**
  - Run: `cargo test -p pi-session`
  - Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
  - Commit: `feat(session): add two-phase PendingRecovery, auto-abandon gate, and Safe tool replay`

---

### Task 4: Wire CLI (`--resume-run`), TUI (`/continue` & Recovery Banner), RPC, and `pi-daemon` Crash Continuation

**Files:**
- Modify: `crates/pi-rpc/src/json_wire.rs`
- Modify: `crates/pi-rpc/src/rpc.rs`
- Modify: `apps/pi-cli/src/cli/args.rs`
- Modify: `apps/pi-cli/src/cli/bootstrap.rs`
- Modify: `apps/pi-cli/src/modes/mod.rs`
- Modify: `apps/pi-cli/src/tui/slash_commands.rs`
- Modify: `apps/pi-cli/src/tui/controller.rs`
- Modify: `apps/pi-cli/src/tui/view.rs`
- Modify: `domains/daemon/src/host/host_impl.rs`
- Test: `crates/pi-rpc/src/rpc.rs`, `apps/pi-cli/src/tui/tests/mod.rs`, `domains/daemon/tests/daemon_signals.rs` (or `domains/daemon/src/host/tests.rs`)

**Interfaces:**
- Consumes: `AgentSession::{pending_recovery, resume_interrupted, abandon_interrupted}`, `AgentSessionSnapshot.pending_recovery`, `ReplayOptions`, `ResumeOutcome`
- Produces:
  - CLI `--resume-run` boolean flag in `apps/pi-cli/src/cli/args.rs`
  - TUI `/continue` slash command + above-editor pending-recovery status banner
  - RPC `get_state` optional `pendingRecovery` field + `{"type": "resume_interrupted"}` and `{"type": "abandon_interrupted"}` commands
  - `DaemonSessionRunner::execute_claim` crash-resume branch when `claim.recovered_from_crash && !has_approval_decision && pending_recovery().is_some()`

- [ ] **Step 1: Run GitNexus impact analysis on `execute_claim` and CLI `Args`**
  - Run: `node .gitnexus/run.cjs impact "execute_claim" --direction upstream --repo .`

- [ ] **Step 2: Write failing tests for RPC, CLI/TUI `/continue`, and `pi-daemon` crash continuation**
  - In `crates/pi-rpc`: test `get_state` reports `pendingRecovery` and `resume_interrupted` streams completion events cleanly while settled sessions omit/null it without breaking v3 RPC conformance.
  - In `apps/pi-cli`: test `--continue --resume-run --print` resumes an interrupted session to completion, whereas `--continue --print` without `--resume-run` does not auto-replay; test TUI renders pending-recovery banner and `/continue` invokes `resume_interrupted`.
  - In `domains/daemon`: `recovered_from_crash_claim_resumes_interrupted_run_without_duplicating_user_message_and_handles_circuit_breaker` (Review Focus #5).

- [ ] **Step 3: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-rpc resume_interrupted && cargo test -p pi-cli resume_run && cargo test -p pi-daemon recovered_from_crash`

- [ ] **Step 4: Implement RPC commands, CLI `--resume-run`, TUI `/continue` + banner, and `pi-daemon` crash-resume routing**
  - In `DaemonSessionRunner::execute_claim`, when `claim.recovered_from_crash && !has_approval_decision && cached.session.current().pending_recovery().is_some()`, call `resume_interrupted(ReplayOptions::default())` instead of `prompt(session_input)` and emit an actionable Outbox failure digest on `ResumeOutcome::CircuitBroken`.

- [ ] **Step 5: Run full C1 verification gates and commit**
  - Run:
    ```bash
    ./scripts/test-core.sh
    cargo test -p pi-rpc -p pi-cli -p pi-daemon
    cargo clippy -p pi-core -p pi-plugin -p pi-agent -p pi-session-store -p pi-session -p pi-rpc -p pi-coding -p pi-daemon -p pi-cli --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check
    node .gitnexus/run.cjs detect-changes --scope all --repo .
    ```
  - Commit: `feat(cli,rpc,daemon): expose opt-in /continue and --resume-run and wire daemon crash continuation`
