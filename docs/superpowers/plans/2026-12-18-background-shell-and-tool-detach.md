# Background Shell Tasks & Cooperative Tool Detachment Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Enable non-blocking background shell tasks (`background: true` + `Ctrl+B` mid-execution detach + `shell_task` + `/tasks` + unified TUI/Starline/Tidy Activities) built on an orthogonal `DetachSignal` primitive alongside the worktree's in-progress `SuspendSignal`.

**Architecture:** Add a third execution-control signal (`DetachHandle` / `DetachSignal`) across `pi-core` → `pi-plugin` → `pi-agent` → `pi-session`, keeping `AbortSignal` (kill/cancel) and `SuspendSignal` (run-level safepoint pause, freeze queues) strictly orthogonal. Refactor `crates/pi-shell` to support zero-kill ownership handoff (`DetachedShell`), layer a generation-surviving `BackgroundShellRuntime` + `shell_task` + `/tasks` over `ConfiguredBashPlugin` / `ConfiguredPowerShellPlugin` for `SessionExecutionOrigin::User` interactive/persistent hosts (`PresentationMode::Tui | PresentationMode::Rpc`), and wire `Ctrl+B`, live shell cards, and Starline's unified interactive Activities popover on top of existing `ActivitySnapshot` and `SessionContext::send_message`.

**Tech Stack:** Rust (edition 2024), Tokio (`tokio::process`, `tokio::sync`, `tokio_util::sync::CancellationToken`), `ratatui-core` / `ratatui-widgets`, `crossterm`, `serde_json`, `tempfile`, `nix` (Unix process groups).

**Spec:** [docs/superpowers/specs/2026-12-18-background-shell-and-tool-detach-design.md](../specs/2026-12-18-background-shell-and-tool-detach-design.md)

## Global Constraints

- Preserve all unrelated uncommitted worktree edits (the in-progress ABI 49 cooperative suspension primitives and `pi-shell` `ACTIVE_SHELL_PGIDS` `SIGSTOP`/`SIGCONT` tracking). Never run `git add -A` or commit unrelated dirty files; either defer committing until integration or stage only files explicitly touched by each task if the user requests commits.
- Targeted verification only (per user rules): run affected crate-level checks (`cargo test -p <crate>`, `cargo clippy -p <crate> --tests -- -D warnings`); do **not** run full `--workspace` checks unless explicitly requested.
- Dependency direction (`AGENTS.md`): `pi-core`, `pi-plugin`, `pi-agent`, and `pi-session` remain domain-neutral (zero bash/shell knowledge); `apps/pi-cli` remains a thin, plugin-agnostic terminal shell; `pi-plugin-starline` dispatches actions strictly via `TuiEffect::RunCommand(...)`.
- `legacy/pi` conformance: bare `pi_plugin_bash::BashTool.spec()` and `pi_plugin_powershell::PowerShellTool.spec()` stay `{ command, timeout }` exact so `domains/coding/src/prompt/oracle_tests.rs` passes unchanged.
- Host enablement (v1): enabled by default via `!is_subagent && matches!(self.presentation_mode, PresentationMode::Tui | PresentationMode::Rpc)` (covers TUI, RPC, ACP; zero new opt-in `Features` flag); disabled on `Print`, `Json`, `SessionExecutionOrigin::Subagent`, and `domains/daemon`, leaving `domains/coding/tests/integration/features.rs` passing unchanged.
- Pi v4 transcript invariant: zero dangling tool calls—every backgrounded tool call and every skipped sibling in the same batch must emit a settled `ToolResultMessage` before `TurnEnd`.
- Token discipline: no aggressive short auto-timeout; completion notifications bounded to last 30 lines / ≤ 4 KiB + `output_path`; manual user stop or `shell_task(stop)` sets `suppressed_wakeup = true` (zero AI wakeup turn).
- Native ABI: fold `DetachHandle` / `DetachSignal` and `ToolContext::detach_signal()` into the worktree's in-progress `NATIVE_PLUGIN_ABI_VERSION = 49` (no extra ABI 50 bump while 49 is uncommitted).

## Review Focus

1. **Exit-vs-detach race:** A command exits on the same poll tick as `detach_signal` or the 1500ms startup probe fires — must return `ShellOutcome::Completed` synchronously without creating a dead `bg-*` task or emitting a duplicate notification (pinned in Tasks 3 & 4).
2. **Completion during `/reload` window:** A background shell finishes after `SessionShutdownReason::Reload` unbinds the retiring generation's `SessionContext` and before the next generation's `session_start` rebinds — must buffer the pending `shell_task_settled` delivery and flush it right after `session_start` rebinds (pinned in Task 4).
3. **Large / binary / split-UTF-8 background output:** A background task writes > 50 KiB and split multi-byte UTF-8 chunks — must flush cleanly to the temp log file, keep `ActivitySnapshot` preview and `shell_task_settled` content ≤ 30 lines / ≤ 4 KiB, and never corrupt UTF-8 boundaries (pinned in Tasks 3 & 4).
4. **Foreground `Esc`/`Ctrl+C` vs session close process-tree safety:** Pressing `Esc` in Turn 2 must NOT kill a background shell detached in Turn 1, whereas `SessionShutdownReason::Quit | New | Resume | Fork` and `shell_task(stop)` MUST kill the entire Unix process group including descendants (pinned in Tasks 3 & 4).
5. **`Ctrl+B` edge cases (idle, non-detachable tool, double-press, sequential/multi-wave batch):** Pressing `Ctrl+B` when idle, during `read`/`edit`, or twice rapidly on one batch must be idempotent, never panic, never pre-detach Turn 2's tools, and keep queued `Steering` intact (pinned in Tasks 2 & 6).

---

### Task 1: Core `DetachHandle` / `DetachSignal` and `ToolContext::detach_signal()`

**Files:**
- Create: `crates/pi-core/src/detach.rs`
- Modify: `crates/pi-core/src/lib.rs` (add `mod detach;` and re-export `DetachHandle, DetachSignal`)
- Modify: `crates/pi-plugin/src/lib.rs` (re-export `DetachHandle, DetachSignal`)
- Modify: `crates/pi-plugin/src/tool.rs` (add `detach_signal: DetachSignal` to `ToolContext`, `detach_signal()`, `with_detach_signal()`)
- Modify: `crates/pi-plugin/src/native.rs` (document `DetachHandle`, `DetachSignal`, `ToolContext::detach_signal` in ABI 49 comment)

**Interfaces:**
- Consumes: `tokio_util::sync::CancellationToken` (already a dependency of `pi-core` via `suspend.rs`).
- Produces:
  - `pi_core::{DetachHandle, DetachSignal}` (re-exported by `pi_plugin`):
    - `DetachHandle::new() -> (Self, DetachSignal)`
    - `DetachHandle::detach(&self) -> bool` (returns `true` only on first call; idempotent)
    - `DetachHandle::is_detached(&self) -> bool`
    - `DetachHandle::signal(&self) -> DetachSignal`
    - `DetachSignal::none() -> Self` (also `Default`)
    - `DetachSignal::is_detached(&self) -> bool`
    - `DetachSignal::wait(&self)` (`async fn`)
    - `DetachSignal::child(&self) -> Self`
  - `pi_plugin::ToolContext`:
    - `pub fn detach_signal(&self) -> &DetachSignal`
    - `pub fn with_detach_signal(mut self, detach_signal: DetachSignal) -> Self`
    - `pub fn is_nested(&self) -> bool`
    - `pub fn with_nested(mut self, nested: bool) -> Self`

- [ ] **Step 1: Write unit tests for `DetachHandle` / `DetachSignal` and `ToolContext::detach_signal()`**

In `crates/pi-core/src/detach.rs` (`#[cfg(test)] mod tests`):
```rust
#[tokio::test]
async fn detach_is_idempotent_and_wakes_children() {
    let (handle, signal) = DetachHandle::new();
    let child = signal.child();
    assert!(!signal.is_detached());
    assert!(!child.is_detached());
    let waiter = tokio::spawn({
        let child = child.clone();
        async move { child.wait().await }
    });
    assert!(handle.detach());
    assert!(!handle.detach());
    assert!(signal.is_detached());
    assert!(child.is_detached());
    waiter.await.expect("child waiter wakes on detach");
    assert!(!DetachSignal::none().is_detached());
}
```
And in `crates/pi-plugin/src/tool.rs` (`#[cfg(test)]`): verify `ToolContext::standalone(...)` defaults `detach_signal().is_detached() == false` and `is_nested() == false`, and `with_detach_signal(signal)` / `with_nested(true)` / `with_env(...)` preserve both fields.

- [ ] **Step 2: Run targeted tests to verify they fail before implementation**

Run: `cargo test -p pi-core detach_is_idempotent && cargo test -p pi-plugin detach_signal`
Expected: FAIL to compile (`detach` module / `detach_signal` method not found).

- [ ] **Step 3: Implement `crates/pi-core/src/detach.rs`, exports, and `ToolContext` field**

Implement `DetachHandle` and `DetachSignal` mirroring `crates/pi-core/src/suspend.rs` (using `CancellationToken` + `Arc<AtomicBool>` or `OnceLock<()>` so `detach()` returns `true` strictly once). Wire `mod detach;` + `pub use detach::{DetachHandle, DetachSignal};` in `crates/pi-core/src/lib.rs`, re-export in `crates/pi-plugin/src/lib.rs`, add `detach_signal: DetachSignal` and `is_nested: bool` to `ToolContext` in `crates/pi-plugin/src/tool.rs` (defaulting to `DetachSignal::none()` / `false` in `with_plugin_context`, preserved by `with_env`), and append `DetachHandle`/`DetachSignal`/`ToolContext::{detach_signal, is_nested}` to the ABI 49 doc comment in `crates/pi-plugin/src/native.rs`.

- [ ] **Step 4: Run targeted tests and clippy**

Run: `cargo test -p pi-core detach && cargo test -p pi-plugin --lib tool:: && cargo clippy -p pi-core -p pi-plugin --tests -- -D warnings`
Expected: PASS with zero warnings.

---

### Task 2: Per-Batch `DetachHandle` in `ToolScheduler`, `Agent`, and `Session`

**Files:**
- Modify: `crates/pi-agent/src/agent.rs` (add per-batch `active_detach: Arc<Mutex<Option<DetachHandle>>>` on `ActiveRun`, `Agent::detach_active_tools(&self) -> bool`)
- Modify: `crates/pi-agent/src/agent_loop.rs` (add `active_detach: Option<Arc<Mutex<Option<DetachHandle>>>>` to `AgentLoopServices`, pass into `ToolScheduler`)
- Modify: `crates/pi-agent/src/tool_scheduler.rs` (scope a fresh per-batch `DetachHandle` RAII guard per `execute_batch` / `execute_recovery_batch`, pass `DetachSignal` into `ToolContext`, skip unstarted remaining calls in sequential & multi-wave parallel batches after detach with settled `ToolResultMessage`)
- Modify: `crates/pi-agent/src/tool_scheduler/nested.rs` (explicitly keep nested `ToolContext` on `DetachSignal::none()`)
- Modify: `crates/pi-session/src/runtime/run.rs` (add `Generation::detach_active_tools(&self) -> bool`)
- Modify: `crates/pi-session/src/management/session.rs` (add `pub fn detach_active_tools(&self) -> bool`)
- Test: `crates/pi-agent/src/agent_loop/tests.rs` and `crates/pi-session/tests/session_api.rs`

**Interfaces:**
- Consumes: `pi_core::{DetachHandle, DetachSignal}`, `pi_plugin::ToolContext::with_detach_signal`.
- Produces:
  - `pi_agent::Agent::detach_active_tools(&self) -> bool`
  - `pi_session::Session::detach_active_tools(&self) -> bool`
  - Exact skipped-sibling message when an earlier call/wave detached: `"Skipped because an earlier tool call in this turn was moved to background."` (`is_error: false`).

- [ ] **Step 1: Write failing tests covering all batch, isolation, and steering invariants**

In `crates/pi-agent/src/agent_loop/tests.rs` (new `mod cooperative_detachment`):
1. `detach_active_tools_unblocks_turn_drains_steering_and_uses_fresh_signal_next_turn`: Turn 1 runs a detachable tool that awaits `context.detach_signal().wait()` and returns `ToolResult::text("moved to bg-1")`; Steering `"进度如何了"` is queued; `agent.detach_active_tools()` returns `true` (second immediate call returns `false`); Turn 1 settles cleanly with zero dangling tool calls; Turn 2 receives the queued steering AND its tool sees `!context.detach_signal().is_detached()`.
2. `detach_skips_unstarted_sequential_and_multiwave_siblings`: With `ToolExecutionMode::Sequential` (`[slow_a, dep_b]`) and `ToolExecutionMode::Parallel` (`max_parallel_tools = 1`, `[slow_a, wave2_b]`): detaching `slow_a` leaves `dep_b`/`wave2_b` run count `== 0`, emits 2 settled `ToolResultMessage`s in source order with `is_error == false` and the exact skipped message on the second.
3. `suspend_and_detach_signals_are_strictly_orthogonal`: Calling `agent.suspend(...)` does NOT flip `context.detach_signal().is_detached()`; calling `agent.detach_active_tools()` does NOT freeze queues or yield `AgentLoopStop::Suspended`.
4. `nested_tool_calls_never_observe_parent_detach_signal`: A parent tool invokes a nested tool via `context.execute_nested_tool(...)`; calling `agent.detach_active_tools()` flips parent's signal while nested tool's `context.detach_signal().is_detached()` stays `false`.
5. `detach_when_idle_or_during_non_detachable_tool_is_safe`: Calling `agent.detach_active_tools()` when idle returns `false`; calling during a tool that ignores `detach_signal` completes normally without aborting.

In `crates/pi-session/tests/session_api.rs`:
6. `session_detach_active_tools_immediately_drains_queued_steering`: End-to-end `Session` test queuing `session.steer("进度如何了")` behind a blocking detachable tool, calling `session.detach_active_tools()`, and asserting `"进度如何了"` is delivered to Turn 2 with zero dangling tool calls in `SessionHistory`.

- [ ] **Step 2: Run tests to verify failure**

Run: `cargo test -p pi-agent cooperative_detachment && cargo test -p pi-session --test session_api session_detach_active_tools`
Expected: FAIL (`detach_active_tools` not defined).

- [ ] **Step 3: Implement per-batch `DetachHandle` guard and `ToolScheduler` skip semantics**

- In `crates/pi-agent/src/agent.rs`: add `active_detach: Arc<Mutex<Option<DetachHandle>>>` to `ActiveRun`; `Agent::detach_active_tools(&self) -> bool` locks `active_run`, then `active_detach`, and calls `handle.detach()` (returning `false` if none or already detached).
- In `crates/pi-agent/src/tool_scheduler.rs`:
  - Add `active_detach: Option<Arc<Mutex<Option<DetachHandle>>>>` to `ToolScheduler` (builder method `.with_active_detach(...)`, set by `agent_loop.rs`).
  - At entry to `execute_batch` and `execute_recovery_batch`, create a fresh `(detach_handle, detach_signal) = DetachHandle::new()` and install an RAII `BatchDetachGuard` storing `Some(detach_handle)` into `active_detach` and clearing it to `None` on drop (ensuring cleanup on cancellation/panic and a fresh signal per batch).
  - Pass `&detach_signal` into `prepare_call` -> `ToolContext::with_detach_signal(if self.parent_call_id.is_some() { DetachSignal::none() } else { detach_signal.clone() }).with_nested(self.parent_call_id.is_some())`.
  - In `execute_sequential` / `execute_recovery_sequential`: before preparing/executing each subsequent call after the first, if `detach_signal.is_detached()`, do not execute it—emit start/end + settled `ToolResultMessage` (`is_error: false`, `"Skipped because an earlier tool call in this turn was moved to background."`).
  - In `execute_parallel` / `execute_recovery_parallel`: while draining `prepared_ready` into `FuturesUnordered`, if `detach_signal.is_detached()` before launching the next queued call (wave 2+), finalize it immediately with the same settled skipped `ToolResult` instead of starting it (while letting already-started calls in the active wave finish/detach cleanly).
- In `crates/pi-agent/src/tool_scheduler/nested.rs`: pass `&DetachSignal::none()` into `scheduler.prepare_call(...)` and verify `context.is_nested() == true` inside nested tool invocations.
- In `crates/pi-session/src/runtime/run.rs` & `crates/pi-session/src/management/session.rs`: wire `Generation::detach_active_tools(&self) -> bool` and `pub fn Session::detach_active_tools(&self) -> bool`.

- [ ] **Step 4: Run targeted tests and clippy**

Run: `cargo test -p pi-agent cooperative_detachment && cargo test -p pi-agent cooperative_suspension && cargo test -p pi-session --test session_api session_detach_active_tools && cargo clippy -p pi-agent -p pi-session --tests -- -D warnings`
Expected: PASS with zero warnings.

---

### Task 3: Detachable Shell Execution in `crates/pi-shell`

**Files:**
- Modify: `crates/pi-shell/src/lib.rs` (add `detach_signal: DetachSignal` to `ShellRequest`, add `ShellOutcome`, `DetachedShell`, `DetachedShellProgress`, `execute_detachable`, `execute_configured_detachable`, `OutputCapture::ensure_persisting`, `OutputCapture::flush_if_persisting`)
- Modify: callers constructing `ShellRequest` in workspace (`crates/pi-shell/src/operations.rs`, `crates/pi-session/src/runtime/shell.rs`, `domains/coding/plugins/core/pi-plugin-bash/src/lib.rs`, tests) to supply `detach_signal: DetachSignal::none()` (or `context.detach_signal().clone()` in Task 4)

**Interfaces:**
- Consumes: `pi_core::{AbortSignal, DetachSignal}`, existing `process_tree::{ProcessTree, PipeReaders}` (preserving `ACTIVE_SHELL_PGIDS` tracking!).
- Produces:
  - `pi_shell::ShellRequest { ..., pub detach_signal: DetachSignal }`
  - `pi_shell::ShellOutcome`:
    ```rust
    pub enum ShellOutcome {
        Completed(ShellResult),
        Detached(DetachedShell),
    }
    ```
  - `pi_shell::DetachedShellProgress { pub output_tail: String, pub total_bytes: usize }`
  - `pi_shell::DetachedShell`:
    - `pub fn output_path(&self) -> &Path`
    - `pub fn output_snapshot(&self) -> String`
    - `pub fn elapsed(&self) -> Duration`
    - `pub async fn run_to_completion<F>(self, cancel: AbortSignal, on_update: F) -> Result<ShellResult, ShellError> where F: FnMut(DetachedShellProgress) + Send`
  - `pub async fn execute_detachable(request: ShellRequest, environment: BTreeMap<OsString, Option<OsString>>) -> Result<ShellOutcome, ShellError>`
  - `pub async fn execute_configured_detachable(request: ShellRequest, environment: BTreeMap<OsString, Option<OsString>>, configuration: ShellConfiguration) -> Result<ShellOutcome, ShellError>`

- [ ] **Step 1: Write failing tests in `crates/pi-shell/src/lib.rs` (`#[cfg(test)]`)**

1. `detach_moves_running_process_without_killing_and_ignores_foreground_abort`: Spawn a shell that prints `"phase1"`, sleeps 300ms, prints `"phase2"`, exits 0. Fire `detach_handle.detach()` after `"phase1"`. Assert `ShellOutcome::Detached(detached)` with existing temp file `detached.output_path().exists()`. Fire the original foreground `abort_handle.abort()` — assert the detached process still completes with `exit_code == Some(0)` and temp log file contains both `"phase1"` and `"phase2"`.
2. `detached_cancel_and_drop_kill_entire_process_tree`: Spawn a shell that spawns a descendant `sleep 30`, detach it, then fire `cancel_handle.abort()` (and in a second sub-case, drop `DetachedShell`). Assert process group / descendant is killed promptly and PGID is unregistered from `ACTIVE_SHELL_PGIDS`.
3. `detached_shell_honors_original_timeout`: Spawn `sleep 10` with `timeout: Some(Duration::from_millis(400))`, detach immediately, call `run_to_completion`, assert `result.timed_out == true`.
4. `exit_vs_detach_race_prefers_completed_when_already_exited`: Spawn `echo quick`, let it finish before polling detach (or pre-completed child status), assert `ShellOutcome::Completed` (never returns `Detached` for an exited process).
5. `detached_shell_streams_large_and_split_utf8_output_to_temp_log`: Spawn a command emitting > 60 KiB including multi-byte Chinese UTF-8 characters (`进度更新中`), detach early, verify `output_path` contains the full valid UTF-8 output and `output_snapshot()` / `DetachedShellProgress::output_tail` stays valid UTF-8 and bounded.

- [ ] **Step 2: Run targeted `pi-shell` tests to verify failure**

Run: `cargo test -p pi-shell detach`
Expected: FAIL (`ShellOutcome`, `execute_detachable` not found).

- [ ] **Step 3: Refactor `execute_launch` in `crates/pi-shell/src/lib.rs` to return `ShellOutcome` and implement `DetachedShell`**

- Add `OutputCapture::ensure_persisting(&mut self) -> Result<&Path, ShellError>` (calls `start_persisting()` if `full_output.is_none()`, then flushes `BufWriter` so `output_path` immediately exists on disk for `read`) and `OutputCapture::flush_if_persisting(&mut self)` (flushed periodically / on update in `run_to_completion` so `read` observes live background logs).
- In `execute_launch_outcome(...) -> Result<ShellOutcome, ShellError>`:
  - Add a branch to the `tokio::select!` loop: `() = request.detach_signal.wait(), if !cancelled && !timed_out && status.is_none() => { ... }`.
  - Inside that branch: first check `child.try_wait()` — if the child has ALREADY exited, record `status` and break into normal completion instead of detaching (closes the exit-vs-detach race!).
  - Otherwise, call `capture.ensure_persisting().await?` and return `Ok(ShellOutcome::Detached(DetachedShell { child, process_tree, readers, receiver, capture, chunk_decoders, started_at, deadline, capture_policy, output_path }))` — moving `child`, `process_tree`, and `readers` without dropping or releasing them (so `ACTIVE_SHELL_PGIDS` remains active for Unix `Ctrl+Z`!).
- Implement `DetachedShell::run_to_completion(mut self, cancel: AbortSignal, mut on_update: F)` reusing the exact same `select!` loop (watching `cancel.wait()`, `deadline`, `child.wait()`, `receiver.recv()`, `idle_deadline`), flushing the temp log on throttled progress ticks (e.g. every 250ms on new data), calling `finish_chunk_stream`, `capture.finish()`, dropping `readers`, and `process_tree.release()` before returning `ShellResult`.
- Keep `execute_with_environment` / `execute_configured` calling `execute_launch_outcome` with `DetachSignal::none()`. Update workspace `ShellRequest` initializers with `detach_signal: DetachSignal::none()`.

- [ ] **Step 4: Run targeted tests and clippy**

Run: `cargo test -p pi-shell && cargo clippy -p pi-shell --tests -- -D warnings`
Expected: PASS with zero warnings (including existing `process_tree` `SIGSTOP`/`SIGCONT` tests).

---

### Task 4: `BackgroundShellRuntime`, `ConfiguredBashPlugin`, `ConfiguredPowerShellPlugin`, `shell_task`, `/tasks`, and `ProductSessionFactory` Wiring

**Files:**
- Create: `domains/coding/plugins/core/pi-plugin-bash/src/background.rs` (`BackgroundShellRuntime`, `BackgroundTaskSnapshot`, `CompletionDispatcher` trait + default `UserSessionDispatcher` reserving Phase 2 subagent/daemon slots, `ShellTaskTool`, `TasksCommand`, `ShellTaskSettledPresenter`)
- Modify: `domains/coding/plugins/core/pi-plugin-bash/src/lib.rs` (extend `BashToolOptions` with `background_tasks: bool` & `background_runtime: Option<Arc<BackgroundShellRuntime>>`, update `ConfiguredBashPlugin` / `ConfiguredBashTool` to expose `background?: boolean` + 1500ms startup probe + `detach_signal` + `shell_task` tool + `/tasks` command + `session_start`/`session_shutdown` hooks while keeping bare `BashTool.spec()` untouched)
- Modify: `domains/coding/plugins/core/pi-plugin-powershell/src/lib.rs` (extend `PowerShellToolOptions` with `background_tasks: bool` & `background_runtime: Option<Arc<BackgroundShellRuntime>>`, update `ConfiguredPowerShellPlugin` / `ConfiguredPowerShellTool` symmetrically while keeping bare `PowerShellTool.spec()` untouched)
- Modify: `domains/coding/src/generation/mod.rs` (add `background_shells: Arc<BackgroundShellRuntime>` to `ProductSessionFactory`, add `"shell_task"` to `NON_MCP_FIRST_PARTY_TOOLS`, compute `background_shells_enabled = !is_subagent && matches!(self.presentation_mode, PresentationMode::Tui | PresentationMode::Rpc)`)
- Modify: `domains/coding/src/generation/composition.rs` (pass `background_shells_enabled` + `Arc::clone(&self.background_shells)` into `ConfiguredBashPlugin` and `ConfiguredPowerShellPlugin`)
- Test: `domains/coding/plugins/core/pi-plugin-bash/src/background.rs` (unit/async tests), `domains/coding/src/generation/tests/composition.rs`, `domains/coding/src/prompt/oracle_tests.rs`, `domains/coding/tests/integration/features.rs`

**Interfaces:**
- Consumes: `pi_shell::{execute_detachable, execute_configured_detachable, ShellOutcome, DetachedShell}`, `pi_plugin::{ActivitySnapshot, ActivityStatus, SessionContext, SessionShutdownReason, CustomMessageInput, SendMessageOptions}`, `pi_core::DetachSignal`.
- Produces:
  - `pi_plugin_bash::BackgroundShellRuntime` (`pub struct`, `Default`, `Arc`-shareable across generations)
  - `pi_plugin_bash::BashToolOptions` (`background_tasks: bool`, `background_runtime: Option<Arc<BackgroundShellRuntime>>`, defaults `false`/`None`; `BashToolOptions::new(...)` preserves `false`/`None` so `domains/daemon` stays synchronous automatically)
  - `pi_plugin_powershell::PowerShellToolOptions` (`background_tasks: bool`, `background_runtime: Option<Arc<BackgroundShellRuntime>>`, defaults `false`/`None`)
  - `ActivitySnapshot` contract for background shells (consumed by Tasks 5 & 7):
    - `id`: `ActivityId::new("bg-1")` (monotonic per session: `bg-1`, `bg-2`, ...)
    - `kind`: `"shell"`
    - `linked_tool_call_id`: `Some(tool_call_id)`
    - `status_bar_label`: `Some(format!("{id}: {short_cmd}"))`
    - `status_bar_compact_label`: `Some(id.clone())`
    - `detail`: JSON `{ "taskId": "bg-1", "shell": "bash"|"powershell", "command": "...", "outputPath": "...", "previewTail": "...", "exitCode": Option<i32>, "timedOut": bool }`
  - Tool `shell_task` (`action`: `"list" | "status" | "stop"`, `task_id?: string`, `tail_lines?: number` default 40)
  - Slash commands: `/tasks` (`list`, `stop <id>`, `log <id>`) and `/bg` alias
  - Custom message `custom_type: "shell_task_settled"` (≤ 30 lines / ≤ 4 KiB tail + `outputPath` + exit metadata; suppressed when `suppressed_wakeup == true`)

- [ ] **Step 1: Write failing tests for background runtime, tool behavior, reload/quit, and host gating**

In `domains/coding/plugins/core/pi-plugin-bash/src/background.rs` (`#[cfg(test)]`):
1. `background_true_fast_failure_returns_synchronously_without_spawning_task`: Run `bash(command: "echo boom >&2; exit 2", background: true)` — exits within < 1500ms, returns normal synchronous `ToolResult` with `is_error == true`, zero tasks registered, zero `ActivitySnapshot` published.
2. `background_true_long_command_detaches_publishes_activity_and_pushes_bounded_completion`: Run `bash(command: "sleep 2; printf 'line\\n'; ...", background: true)` (generating 100 lines / > 6 KiB) — detaches after startup probe, returns `ToolResult` (`is_error == false`, `details.taskId == "bg-1"`, `details.outputPath`), publishes live `ActivitySnapshot(kind: "shell", linked_tool_call_id)`, and on exit sends one `shell_task_settled` message with `trigger_turn: Some(true)` whose text tail is strictly ≤ 30 lines and ≤ 4 KiB.
3. `mid_execution_detach_signal_moves_sync_command_to_background`: Run `bash(command: "echo start; sleep 3; echo done")` with `background: false`, trigger `detach_handle.detach()` at 150ms, verify immediate settled `ToolResult` with `bg-1`, `shell_task(status)` shows running + tail, and completion pushes `shell_task_settled`.
4. `user_or_tool_stop_kills_process_tree_and_suppresses_ai_wakeup`: Stop a running `bg-1` via `shell_task(stop)` and via `/tasks stop bg-1`; verify process tree is killed, `ActivitySnapshot` transitions to `Interrupted`, and **zero** `send_message(..., trigger_turn: Some(true))` calls occur.
5. `reload_preserves_running_task_and_flushes_buffered_completion_after_rebind`: Trigger `session_shutdown(Reload)` while `bg-1` is running; let `bg-1` finish **during** the unbound reload window; then call `session_start` with a fresh `SessionContext`; assert the buffered `shell_task_settled` notification is delivered immediately after rebind. Conversely, `session_shutdown(Quit)` kills the process tree and emits zero notifications.
6. `concurrency_cap_rejects_excess_background_tasks` and `nested_or_non_user_call_rejects_background_true`: Verify cap (default 8) returns a clean `ToolError::Execution` message and nested/non-User calls reject `background: true`.

In `domains/coding/src/generation/tests/composition.rs`:
7. `background_shells_enabled_only_for_user_tui_and_rpc_modes`: Verify `PresentationMode::Tui` and `PresentationMode::Rpc` (User origin) include `shell_task` and `bash` parameter `background`, whereas `PresentationMode::Print`, `PresentationMode::Json`, and `SessionExecutionOrigin::Subagent` do **not** register `shell_task` and omit `background` from `bash`/`powershell`.

- [ ] **Step 2: Run targeted tests to verify failure**

Run: `cargo test -p pi-plugin-bash background:: && cargo test -p pi-coding background_shells_enabled_only_for_user_tui_and_rpc_modes`
Expected: FAIL to compile (`background` module / fields not found).

- [ ] **Step 3: Implement `BackgroundShellRuntime`, plugin extensions, and `ProductSessionFactory` wiring**

- Create `domains/coding/plugins/core/pi-plugin-bash/src/background.rs`:
  - `BackgroundShellRuntime` managing per-session `SessionBackgroundState` (`session_ctx: Option<SessionContext>`, `next_id: u64`, `tasks: BTreeMap<String, ManagedTask>`, `pending_notifications: Vec<PendingNotification>`, `max_concurrent: usize` default `8`).
  - Extract a private `CompletionDispatcher` trait (`deliver_settled(&self, session_id, ctx, notification)`) with `UserSessionDispatcher` implementing `SessionContext::send_message` (reserving Phase 2 routing for isolated subagents and daemon Inbox signals).
  - For `background: true`, spawn via `execute_detachable` with a **combined** detach signal (`context.detach_signal()` OR a 1500ms startup probe `DetachHandle` timer). If the command finishes before 1500ms, return `ShellOutcome::Completed` synchronously!
  - On `ShellOutcome::Detached(detached)`, register `bg-N`, publish initial `ActivitySnapshot` (`status: Running`), spawn worker calling `detached.run_to_completion(cancel_signal, on_update)` with 500ms throttled `ActivitySnapshot` updates (`previewTail` bounded to last 10 lines), and on finish publish terminal `ActivitySnapshot` + dispatch bounded `shell_task_settled` (last 30 lines / ≤ 4 KiB UTF-8-safe truncation) unless `suppressed_wakeup` is true.
  - Handle `session_start` (rebind `SessionContext`, republish active `ActivitySnapshot`s, flush `pending_notifications`) and `session_shutdown` (`Reload` -> unbind `SessionContext` only; `Quit | New | Resume | Fork` -> cancel all task `AbortHandle`s, await worker join handles, remove activities).
  - Implement `ShellTaskTool` (`shell_task`: `list`, `status`, `stop`), `TasksCommand` (`/tasks` and `/bg`: list / `stop <id>` / `log <id>`), and `ShellTaskSettledPresenter` (`MessagePresenter` for `custom_type == "shell_task_settled"`).
- Update `domains/coding/plugins/core/pi-plugin-bash/src/lib.rs` and `domains/coding/plugins/core/pi-plugin-powershell/src/lib.rs`:
  - Add `background_tasks: bool` and `background_runtime: Option<Arc<BackgroundShellRuntime>>` to `BashToolOptions` / `PowerShellToolOptions` (keeping `BashTool` and `PowerShellTool` 100% unchanged).
  - When `options.background_tasks` is true, extend `ConfiguredBashTool` / `ConfiguredPowerShellTool` spec with optional `"background": {"type": "boolean", ...}` and anti-polling prompt guideline; register `ShellTaskTool`, `TasksCommand`, `ShellTaskSettledPresenter` on `ConfiguredBashPlugin`, and hook `session_start` / `session_shutdown` on `ConfiguredBashPlugin`.
  - Reject `background: true` when `context.is_nested()` or `context.session.execution_origin() != Ok(SessionExecutionOrigin::User)` (returning `Err(invalid("background execution is not supported inside nested or non-user tool calls"))`) so `codemode` and isolated invocations always stay synchronous.
- Wire `ProductSessionFactory` in `domains/coding/src/generation/mod.rs` and `composition.rs` (store `background_shells: Arc<BackgroundShellRuntime>`, compute `background_shells_enabled`, configure both `ConfiguredBashPlugin` and `ConfiguredPowerShellPlugin`, add `"shell_task"` to `NON_MCP_FIRST_PARTY_TOOLS`).

- [ ] **Step 4: Run targeted tests and clippy (including oracle & features conformance!)**

Run: `cargo test -p pi-plugin-bash && cargo test -p pi-plugin-powershell && cargo test -p pi-coding --lib prompt::oracle_tests && cargo test -p pi-coding --lib generation::tests::composition::background_shells && cargo test -p pi-coding --test integration features && cargo clippy -p pi-plugin-bash -p pi-plugin-powershell -p pi-coding --tests -- -D warnings`
Expected: PASS with zero warnings (`oracle_tests` and `features` remain green unchanged).

---

### Task 5: Live Background Shell Card Presentation & Tidy Integration

**Files:**
- Modify: `domains/coding/tool-support/src/presentation.rs` (`present_shell_tool` renders linked `kind == "shell"` `ActivitySnapshot` status/elapsed/log-path/tail + foreground `Ctrl+B to background` hint when partial)
- Modify: `domains/coding/plugins/core/pi-plugin-bash/src/lib.rs` (`BashPresenter::subscribes_to_activities` returns `true`)
- Modify: `domains/coding/plugins/core/pi-plugin-powershell/src/lib.rs` (`PowerShellPresenter::subscribes_to_activities` returns `true`)
- Test: `domains/coding/tool-support/src/presentation.rs` and `plugins/tui/pi-plugin-tidy/src/tui/tests.rs`

**Interfaces:**
- Consumes: `ActivitySnapshot` (`kind == "shell"`, `linked_tool_call_id`, `detail.{taskId, outputPath, previewTail, exitCode, timedOut}`).
- Produces: Live-refreshing shell `Presentation` cards and verified Tidy `background_jobs` badge rendering (`running X`, `exited 0`, `killed`, `timed out`).

- [ ] **Step 1: Write failing presenter & Tidy tests**

In `domains/coding/tool-support/src/presentation.rs` (`#[cfg(test)]`):
1. `present_shell_tool_renders_linked_running_and_completed_shell_activity`: Supply a settled `bash` card linked via `ActivityLookup::by_tool_call` to a `kind: "shell"` `ActivitySnapshot` (`status: Running`, `detail: { taskId: "bg-1", outputPath: "/tmp/pi-bash-1.log", previewTail: "step 1\nstep 2" }`), assert rendered header/body includes `bg-1`, `Running`, `/tmp/pi-bash-1.log`, and `step 2`; transition to `Completed` (`exitCode: 0`) and assert badge updates cleanly.
2. `present_shell_tool_shows_background_hint_while_running_foreground`: When `ctx.is_partial()` and no linked background activity yet, assert elapsed line includes `Ctrl+B to background` (while still starting with `Elapsed ` so Tidy's `text.starts_with("Elapsed ")` dedup rule continues to work!).

In `plugins/tui/pi-plugin-tidy/src/tui/tests.rs`:
3. `tidy_renders_linked_shell_background_activity_on_bash_group`: Assert a `bash` tool item linked to an in-flight `kind: "shell"` `ActivitySnapshot` displays `running` duration in Tidy's compact group header.

- [ ] **Step 2: Run tests to verify failure**

Run: `cargo test -p pi-tool-support present_shell_tool && cargo test -p pi-plugin-tidy linked_shell_background_activity`
Expected: FAIL.

- [ ] **Step 3: Implement `present_shell_tool` activity rendering and presenter opt-in**

- Implement `fn subscribes_to_activities(&self, _tool_name: &str) -> bool { true }` on `BashPresenter` and `PowerShellPresenter`.
- In `present_shell_tool`: check `ctx.activities.by_tool_call(ctx.tool_call_id)` for `kind == "shell"`. When present, render a compact live status line (`↳ {task_id} · {status_label} {elapsed} · {short_output_path}`), show `previewTail` from `activity.detail` when non-empty (honoring `BASH_PREVIEW_LINES` / `ctx.expanded`), and adjust frame tint (`ToolPendingBg` while `status.is_in_flight()`, `ToolErrorBg` on `Failed`/`TimedOut`, `ToolSuccessBg` on `Completed`).
- When `ctx.is_partial()` with `duration_ms` and no linked background activity, render `Elapsed {dur} · Ctrl+B to background` (preserving the `"Elapsed "` prefix expected by `pi-plugin-tidy/src/presenter.rs:611`).

- [ ] **Step 4: Run targeted tests and clippy**

Run: `cargo test -p pi-tool-support && cargo test -p pi-plugin-tidy && cargo clippy -p pi-tool-support -p pi-plugin-tidy --tests -- -D warnings`
Expected: PASS with zero warnings.

---

### Task 6: TUI `Ctrl+B` Keybinding and Contextual Queued-Steer Hint (`apps/pi-cli`)

**Files:**
- Modify: `apps/pi-cli/src/tui/platform/keybindings.rs` (add `AppAction::BackgroundTask`, key name `"app.task.background"`, default `"ctrl+b"`, `/hotkeys` description `"Move running task to background"`)
- Modify: `apps/pi-cli/src/tui/controller/actions.rs` (handle `AppAction::BackgroundTask` -> `session.detach_active_tools()`)
- Modify: `apps/pi-cli/src/tui/ui/view/draw.rs` (`draw_context_panel` appends `· Ctrl+B to background running task` when `app.session.is_running` and steering messages are queued)
- Test: `apps/pi-cli/src/tui/platform/keybindings.rs`, `apps/pi-cli/src/tui/tests/composer_and_selection.rs` (or `transcript_and_layout.rs`)

**Interfaces:**
- Consumes: `pi_session::Session::detach_active_tools(&self) -> bool`.
- Produces: `AppAction::BackgroundTask` (`ctrl+b`, `"app.task.background"`), contextual queued-steer hint in `draw_context_panel`.

- [ ] **Step 1: Write failing TUI keybinding, action, and draw tests**

1. In `apps/pi-cli/src/tui/platform/keybindings.rs`: verify `AppAction::BackgroundTask` matches `Ctrl+B` on macOS/Linux/Windows, is customizable via `"app.task.background"` in `keybindings.json`, and appears in `/hotkeys`.
2. In `apps/pi-cli/src/tui/tests/`:
   - `background_task_ctrl_b_detaches_without_clearing_queued_steering_or_aborting`: When `app.session.is_running` with queued steering `"进度如何了"`, pressing `Ctrl+B` invokes `session.detach_active_tools()`, sets status `"Moving active task to background..."` (or `"No backgroundable task running"` when idle/no active batch), and does NOT call `abort()` or drop queued steering.
   - `background_task_queued_steer_panel_shows_ctrl_b_hint_while_running`: Render `draw_context_panel` while `app.session.is_running == true` and `app.session.queue.steering == ["进度如何了"]`; assert output contains both `Option+Up` (or resolved `Dequeue` key) and `Ctrl+B to background running task`.

- [ ] **Step 2: Run targeted tests to verify failure**

Run: `cargo test -p pi-cli --lib background_task`
Expected: FAIL.

- [ ] **Step 3: Implement `AppAction::BackgroundTask`, action handler, and `draw_context_panel` hint**

- Add `AppAction::BackgroundTask` to `ALL`, `HOTKEY_ACTIONS`, `is_global_composer_action`, `config_name` (`"app.task.background"`), `default_keys` (`&["ctrl+b"]`), and description (`"Move running task to background"`).
- In `execute_app_action` (`apps/pi-cli/src/tui/controller/actions.rs`):
  ```rust
  A::BackgroundTask => {
      if app.session.is_running && session.detach_active_tools() {
          app.status = "Moving active task to background...".to_string();
      } else {
          app.status = "No backgroundable task running".to_string();
      }
      true
  }
  ```
- In `draw_context_panel` (`apps/pi-cli/src/tui/ui/view/draw.rs` around line 944): when `app.session.is_running && !app.session.queue.steering.is_empty()`, append ` · {bg_hint} to background running task` when `key_display(AppAction::BackgroundTask)` is non-empty.

- [ ] **Step 4: Run targeted `pi-cli` tests and clippy**

Run: `cargo test -p pi-cli --lib keybindings && cargo test -p pi-cli --lib transcript_and_layout && cargo clippy -p pi-cli --tests -- -D warnings`
Expected: PASS with zero warnings.

---

### Task 7: Unified Interactive Activities Pill and Popover in `pi-plugin-starline`

**Files:**
- Modify: `plugins/tui/pi-plugin-starline/src/tui/state.rs` (upgrade `SubagentRow` -> `ActivityRow` capturing `id`, `kind`, `label`, `status`, `elapsed_secs`, `preview_tail`, `output_path`, `suspend_reason`)
- Modify: `plugins/tui/pi-plugin-starline/src/tui/footer/pills.rs` (count all in-flight `shell` + `subagent` + `suspended` activities; show concise pill label reflecting shell/mixed/subagent activities)
- Modify: `plugins/tui/pi-plugin-starline/src/tui/overlays/views.rs` (render selectable unified Activities rows + selected-row preview/detail footer + key hints)
- Modify: `plugins/tui/pi-plugin-starline/src/tui/overlays/popover.rs` (make the Activities popover selectable with Up/Down + action hotkeys dispatching `TuiEffect::RunCommand`: `x` -> `/tasks stop <id>` for shell or `/subagents:interrupt {"target":"<id>"}` for subagent; `Enter`/`l` -> `/tasks log <id>` for shell; `p` -> `/subagents:suspend {"target":"<id>"}` for running subagent; `r` -> `/subagents:resume {"target":"<id>"}` for suspended subagent)
- Test: `plugins/tui/pi-plugin-starline/src/tui/tests.rs`

**Interfaces:**
- Consumes: `pi_plugin::{ActivitySnapshot, ActivityStatus}`, `TuiEffect::RunCommand`, `/tasks stop <id>`, `/tasks log <id>`, `/subagents:{suspend,resume,interrupt}`.
- Produces: Unified zero-token Activities footer pill and interactive popover supporting `shell`, `subagent`, and `suspended` activities.

- [ ] **Step 1: Write failing Starline tests in `plugins/tui/pi-plugin-starline/src/tui/tests.rs`**

1. `starline_activities_pill_and_popover_unify_shell_subagent_and_suspended_rows`: Feed `ActivitySnapshot`s for one running `shell` (`bg-1` with `previewTail` & `outputPath`), one running `subagent` (`scout-1`), and one `Suspended` `subagent` (`worker-2`); assert footer pill shows active count `3` and popover renders all 3 rows with distinct icons (`●`, `‖`), `[shell]`/`[subagent]` badges, and selected-row preview.
2. `starline_activities_popover_dispatches_shell_and_subagent_commands`:
   - Select `bg-1` (`shell`, running), press `x` -> emits `TuiEffect::RunCommand("/tasks stop bg-1")`; press `Enter` -> emits `TuiEffect::RunCommand("/tasks log bg-1")`.
   - Select `scout-1` (`subagent`, running), press `p` -> emits `TuiEffect::RunCommand("/subagents:suspend {\"target\":\"scout-1\"}")`; press `x` -> emits `/subagents:interrupt`.
   - Select `worker-2` (`subagent`, `Suspended`), press `r` -> emits `TuiEffect::RunCommand("/subagents:resume {\"target\":\"worker-2\"}")`.

- [ ] **Step 2: Run targeted Starline tests to verify failure**

Run: `cargo test -p pi-plugin-starline starline_activities_`
Expected: FAIL.

- [ ] **Step 3: Upgrade `ActivityRow`, footer pill, and interactive Activities popover**

- Update `state.rs`: rename `SubagentRow` -> `ActivityRow` (including `id: String`, `preview_tail: Option<String>`, `output_path: Option<String>`, `suspend_reason: Option<String>` parsed defensively from `activity.detail`). Keep `StarlineSegment::Subagents` config key backward-compatible in `starline.json` while displaying `"Activities"` / `"Tasks"` title when non-subagent rows are present.
- Update `footer/pills.rs`: show `bg` / `tasks` pill text cleanly when shell or mixed activities are in-flight (preserving existing subagent pill look when only subagents exist).
- Update `overlays/views.rs` & `overlays/popover.rs`: enable Up/Down (`j`/`k`) row selection on the Activities popover, render a compact 2–4 line detail/preview section for the highlighted row + context-sensitive bottom hint (`↑/↓ select · x stop · Enter log · p/r pause/resume · esc`), and wire `x` / `p` / `r` / `l` / `Enter` to `TuiEffect::RunCommand(...)`.

- [ ] **Step 4: Run targeted Starline tests and clippy**

Run: `cargo test -p pi-plugin-starline && cargo clippy -p pi-plugin-starline --tests -- -D warnings`
Expected: PASS with zero warnings.

---

### Task 8: End-to-End Integration Test & Architecture Documentation

**Files:**
- Modify: `docs/architecture.md` (document 3-signal execution control `AbortSignal`/`SuspendSignal`/`DetachSignal`, `pi-shell` detachable execution, deliberate `legacy/pi` divergence on `ConfiguredBashPlugin`/`ConfiguredPowerShellPlugin`, host enablement policy, and Phase 2 reserved seams for Subagent `AwaitingExternal` and `domains/daemon`)
- Modify: `apps/pi-cli/src/tui/tests/subagents.rs` (or create `apps/pi-cli/src/tui/tests/background_shells.rs` and include in `tests/mod.rs`)

**Interfaces:**
- Consumes: All interfaces produced by Tasks 1–7.
- Produces: End-to-end deterministic scripted-provider TUI + `Session` regression covering the exact screenshot scenario, plus updated `docs/architecture.md`.

- [ ] **Step 1: Write end-to-end TUI + `Session` regression test (`ctrl_b_backgrounds_blocking_bash_and_unblocks_queued_steer`)**

Using a scripted provider + real `ConfiguredBashPlugin` (with `background_tasks: true`) + real `Session` + TUI `App` / `handle_key`:
1. Turn 1: model calls `bash("echo step1; sleep 2; echo step2")` (without `background: true`).
2. While `bash` is running, user queues `Steering: 进度如何了`; verify `app.session.queue.steering` holds it and `draw_context_panel` displays the `Ctrl+B` hint.
3. Send `Ctrl+B` key event through `handle_key`; verify `bash` detaches into `bg-1`, Turn 1 settles with zero dangling tool calls, Turn 2 immediately receives `"进度如何了"` while `bg-1` is still `Running` in `app.session.activities`, and when `bg-1` exits, `shell_task_settled` wakes the idle session and updates the activity to `Completed`.

- [ ] **Step 2: Run the end-to-end integration test**

Run: `cargo test -p pi-cli --lib ctrl_b_backgrounds_blocking_bash_and_unblocks_queued_steer`
Expected: PASS.

- [ ] **Step 3: Update `docs/architecture.md`**

Record the 3-signal orthogonality invariant, `pi-shell` detachable ownership handoff, deliberate `legacy/pi` divergence on configured shell tools (`background` parameter, `shell_task`, `/tasks`, keeping bare `BashTool`/`PowerShellTool` oracle-exact), host enablement guard (`!is_subagent && matches!(presentation_mode, Tui | Rpc)`), and Phase 2 reserved seams for `IsolatedSessionRegistry` external wakes and `domains/daemon` Inbox bridging.

- [ ] **Step 4: Run final scoped verification across affected crates**

Run:
```bash
cargo fmt --all -- --check
cargo test -p pi-core -p pi-plugin -p pi-agent -p pi-shell -p pi-session -p pi-tool-support -p pi-plugin-bash -p pi-plugin-powershell -p pi-plugin-starline -p pi-plugin-tidy
cargo test -p pi-coding --lib prompt::oracle_tests
cargo test -p pi-coding --lib generation::tests::composition::background_shells
cargo test -p pi-coding --test integration features
cargo test -p pi-cli --lib background
cargo clippy -p pi-core -p pi-plugin -p pi-agent -p pi-shell -p pi-session -p pi-tool-support -p pi-plugin-bash -p pi-plugin-powershell -p pi-plugin-starline -p pi-plugin-tidy -p pi-cli --tests -- -D warnings
git diff --check
```
Expected: All targeted suites pass with zero warnings and clean formatting/whitespace.
