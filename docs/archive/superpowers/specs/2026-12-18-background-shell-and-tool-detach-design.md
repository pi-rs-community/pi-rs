# Background Shell Tasks and Cooperative Tool Detachment Design

Date: 2026-12-18
Status: Ready for approval (builder check complete)

## 1. Intent and Why

Long-running foreground shell commands (for example `gh run watch ... --timeout 1800`, builds, test suites, or dev servers) currently execute synchronously inside `pi-plugin-bash` / `pi-plugin-powershell` via `crates/pi-shell`. Because `AgentLoop` waits for `ToolScheduler::execute_batch` to finish before draining `Steering` or ending the turn, any long command blocks all subsequent user messages until it exits, times out, or is killed with `Esc`/`Ctrl+C`.

Meanwhile, `pi-rs` is introducing cooperative run-level suspension primitives (`SuspendHandle`, `SuspendSignal`, `SuspendReason`, `ToolCallSuspend`, `AgentLoopStop::Suspended`, `Session::continue_suspended`, `ActivityStatus::{Suspending, Suspended}`). Those primitives intentionally **pause the run at a safepoint without interrupting in-flight tools and freeze queued steering/follow-up messages**—ideal for approvals (`AwaitingApproval`), pausing subagents (`UserPaused`), and autonomous external waits (`AwaitingExternal`).

Backgrounding a blocking shell task in an interactive session has the **opposite** queue semantics: it must detach the long-running OS process into a session-managed background runner, immediately settle the active `tool_call` with a valid `ToolResultMessage` (zero dangling tool calls in Pi v4 JSONL), and **unblock the main conversation** so queued `Steering` messages and new prompts run immediately—without killing the process or burning tokens on polling loops.

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Orthogonal 3-signal execution control**: Keep `AbortSignal` (kill/cancel), `SuspendSignal` (run-level safepoint pause, freeze queues), and a new **`DetachSignal`** (tool-level cooperative handoff to background, settle `ToolResult`, keep queues flowing) cleanly separated across `pi-core`, `pi-plugin`, `pi-agent`, and `pi-session`.
2. **Detachable shell execution (`crates/pi-shell`)**: Allow an already-running shell process (`Child` + `ProcessTree` + `PipeReaders` + streaming output capture) to be detached mid-execution without killing its process group, transferring ownership to a session-managed background task.
3. **Low-token AI-initiated background execution**: Allow the model to opt into background execution (`background: true` on configured `bash` / `powershell` tools) with a short startup error-probe window so immediate syntax/spawn/port failures still return synchronously, while real long-running tasks detach cleanly, stream output to a temp file, and push a bounded completion notification when finished.
4. **Manual mid-execution backgrounding (`Ctrl+B`)**: Allow the user to press `Ctrl+B` in the TUI at any time while a detachable tool is running to move it to the background without killing it, immediately unblocking any queued `Steering` messages.
5. **Keep `Steering` queued by default**: Submitting a new message while a foreground command is running continues to queue as `Steering` (preserving predictability and `legacy/pi` behavior), accompanied by a contextual hint that `Ctrl+B` backgrounds the running command and lets the queued message run immediately.
6. **Unified TUI background visibility & control**: Reuse `ActivitySnapshot` (`kind: "shell"`, `linked_tool_call_id`) so shell cards, Tidy, editor borders, and an upgraded Starline Activities pill/popover present running `shell` tasks, `subagent` tasks, and `suspended` tasks in one place, with zero-token live log inspection and task termination/resume controls.
7. **Reserved interop slots for `Suspend(AwaitingExternal)` and `domains/daemon`**: Keep v1 execution scoped to primary interactive/persistent user sessions (`SessionExecutionOrigin::User` under `PresentationMode::Tui | PresentationMode::Rpc`), while cleanly reserving the `DetachSignal` primitive, `BackgroundShellRuntime` per-session ownership + completion-dispatch abstraction, and `BashToolOptions` enablement gate so Phase 2 can plug in `IsolatedSessionRegistry`/`SubagentRuntime` `AwaitingExternal` auto-wake and `domains/daemon` Inbox-signal bridging without reworking v1.

### Non-Goals
- **Interactive PTY / `write_stdin`** (Codex `unified_exec` style): Out of scope for v1. Pipe capture + live temp log files cover CI monitors, builds, tests, and dev servers across macOS/Linux/Windows without PTY portability risk.
- **Aggressive short-timeout auto-backgrounding** (e.g. automatic 10s `yield_time_ms`): Explicitly excluded to avoid splitting routine 15–30s builds/tests into extra LLM turns.
- **Auto-backgrounding on `Steering` submission**: Explicitly excluded per user decision; `Steering` stays queued and `Ctrl+B` triggers detachment explicitly.
- **Cross-restart OS process reattachment**: Background shell tasks are session-scoped and cleaned up when the owning session closes/quits (they survive `/reload`, not process exit).
- **Isolated subagent `AwaitingExternal` auto-wake in v1**: Deferred to Phase 2 (requires routing external wakeups through `IsolatedSessionRegistry` + `SubagentRuntime` concurrency budgets and parent-report tracking rather than bypassing them with direct `send_message`). Subagents already run asynchronously without blocking the user's main chat and continue using synchronous `bash` in v1.
- **Single-shot (`pi -p` / `--json`) and `domains/daemon` background shell execution in v1**: Single-shot hosts shut down immediately on `prompt()` settle; `domains/daemon` binds `RunOutboxContext` / channel streaming cards per wake and uses persistent `checkpoint_save` + `schedule(follow_up)` across wakes/restarts. Both keep synchronous `bash` in v1; daemon retains an explicit future bridge seam into its Inbox/Signal pipeline.
- **Nested `codemode` tool detachment**: Out of scope (`codemode` scripts stay strictly synchronous).
- **User `!` shell (`Session::execute_shell`) backgrounding in v1**: Out of scope for v1, though `pi-shell`'s detachable handle keeps the seam open.

### Anti-Goals (Failure Conditions)
- **Dangling tool calls in Pi v4 JSONL**: Backgrounding a tool MUST immediately record a matching `ToolResultMessage` (`is_error: false`) before `TurnEnd`.
- **Killing background tasks on `Esc` / `Ctrl+C`**: Aborting the active foreground turn MUST NOT terminate already-backgrounded shell tasks.
- **Orphaned OS processes**: Session close (`Quit` / `New` / `Resume` / `Fork`), task stop, or runtime drop MUST kill the entire managed `ProcessTree`.
- **Token burn from polling or full log dumps**: Completion notifications MUST be strictly bounded (tail lines + exit metadata + temp log path); manually killing a task from TUI/slash command MUST NOT trigger an AI wakeup turn; tool prompt guidelines MUST forbid `sleep`/polling loops.
- **Conflating `SuspendSignal` and `DetachSignal`**: `SuspendSignal` MUST continue to freeze queues and let in-flight tools complete normally.

## 3. Constraints and Architectural Invariants

- **Dependency direction (`AGENTS.md`)**: `pi-core` -> `pi-plugin` -> `pi-agent` / `pi-session` remain domain-neutral (no bash/shell knowledge). Only `DetachHandle` / `DetachSignal` (generic cooperative tool-detach primitives) live in `pi-core` / `pi-plugin` / `pi-agent` / `pi-session`.
- **Thin terminal shell (`apps/pi-cli`)**: `apps/pi-cli` dispatches `session.detach_active_tools()` on `Ctrl+B` and renders generic `ActivitySnapshot`s; it holds zero shell-task registry state.
- **`legacy/pi` conformance (`domains/coding/src/prompt/oracle_tests.rs`)**: Bare `pi_plugin_bash::BashTool.spec()` and `pi_plugin_powershell::PowerShellTool.spec()` remain Pi-exact (`{ command, timeout }`) so `oracle_tests` continues to pass unchanged. Background support (`background?: boolean`, prompt guidance, `shell_task` tool, and `/tasks` command) is enabled via `BashToolOptions { background_tasks: true, .. }` on `ConfiguredBashPlugin` and a symmetric `ConfiguredPowerShellPlugin` (**author call**). Document this deliberate product enhancement in `docs/architecture.md`.
- **Host enablement policy (no opt-in `Features` flag)**: In `domains/coding/src/generation/mod.rs` (`ProductSessionFactory`), enable background shells by default using the same host/origin guard already used for `auto_dream_enabled`:
  ```rust
  let background_shells_enabled = !is_subagent
      && matches!(
          self.presentation_mode,
          PresentationMode::Tui | PresentationMode::Rpc
      );
  ```
  This automatically covers interactive TUI, RPC, and ACP (`CliMode::Acp` maps to `PresentationMode::Rpc`), while keeping `PresentationMode::Print`, `PresentationMode::Json`, isolated subagents (`SessionExecutionOrigin::Subagent`), and `domains/daemon` (which constructs `BashToolOptions::new(...)` with `background_tasks: false`) strictly synchronous in v1, and leaving `Pi` SDK default `Print` tests (`domains/coding/tests/integration/features.rs`) unaffected.
- **Native ABI alignment**: The worktree is currently developing ABI 49 (`NATIVE_PLUGIN_ABI_VERSION = 49`, `RATATUI_PLUGIN_ABI_VERSION = 5`). Adding `DetachHandle` / `DetachSignal` and `ToolContext::detach_signal()` either lands inside ABI 49 before it is finalized or bumps `NATIVE_PLUGIN_ABI_VERSION` to 50 if ABI 49 merges first.
- **Generation reload safety**: Like `SubagentRuntime`, `BackgroundShellRuntime` is owned across generations by `ProductSessionFactory` (`Arc<BackgroundShellRuntime>`). `session_shutdown` with `SessionShutdownReason::Reload` MUST preserve running background shells and rebind the new generation's `SessionContext` in `session_start`; `Quit | New | Resume | Fork` terminates and clears tasks for the retiring session.

## 4. Approaches Considered

### Approach 1: Run-level `Suspend` + separate explicit background tool (no mid-execution detach)
- Keep synchronous `pi-shell` untouched; add explicit background launch/status/stop tools; wait via `Suspend(AwaitingExternal)`.
- **Trade-offs**: Minimal changes to `pi-shell`, preserves `legacy/pi` `bash` untouched. However, whenever the model forgets to use the background tool and runs a long synchronous `bash` command (the exact failure mode from the user's screenshot), there is no way to rescue the session without killing the process.

### Approach 2 (Selected): Orthogonal 3-Signal Model + Detachable `pi-shell` + Low-Token Push Notifications + Unified TUI Activities
- Keep run-level `Suspend` pure for safepoint pauses/approvals/autonomous waits.
- Add a dedicated `DetachHandle` / `DetachSignal` on `ToolContext` (`AbortSignal` vs `SuspendSignal` vs `DetachSignal`), make `pi-shell` support mid-execution ownership handoff (`ShellOutcome::Detached(DetachedShell)`), add `background?: boolean` + startup probe + real-time temp log file + minimal `shell_task` tool + bounded completion push via `SessionContext::send_message`.
- Trigger backgrounding via AI `background: true` OR user `Ctrl+B` (keeping `Steering` queued by default); upgrade TUI / Starline / Tidy to unify `shell` + `subagent` + `suspended` in one Activities experience.
- **Trade-offs**: Requires refactoring `pi-shell::execute_launch` so the running child, `ProcessTree`, `PipeReaders`, and `OutputCapture` can move cleanly into a background worker task. Moderate, well-scoped engineering effort that solves both proactive backgrounding and mid-flight rescue cleanly, while giving future tools (MCP SEP-1686 Tasks, `wait_agent`) the exact same `DetachSignal` seam.

### Approach 3: Reuse `SuspendSignal` inside `ToolContext`
- Pass `SuspendSignal` directly into `ToolContext` so long tools detach when suspended.
- **Trade-offs**: Conflates opposing semantics. Run suspension freezes queues (`AgentLoopStop::Suspended`) and does not want to resume processing `Steering`; tool backgrounding explicitly wants to settle the tool call and immediately drain `Steering` / accept new input. Rejected to keep invariants clean.

## 5. Architecture and Product Design

### 5.1 Three-Signal Execution Control (`pi-core`, `pi-plugin`, `pi-agent`, `pi-session`)

Add `crates/pi-core/src/detach.rs` mirroring `abort.rs` / `suspend.rs`:
- `DetachHandle` / `DetachSignal` backed by `tokio_util::sync::CancellationToken` (lightweight, cloneable, `is_detached()`, `async fn wait()`, `child()`).
- Signal semantics per active run:

| Signal | Trigger | In-flight tool behavior | Agent loop & queues |
| --- | --- | --- | --- |
| `AbortSignal` | `Esc` / `Ctrl+C` / `session.abort()` | Kills process tree / cancels tool | Stops run (`AgentLoopStop::Aborted`), does **not** kill already-backgrounded tasks |
| `SuspendSignal` | `session.suspend(reason)` / `ToolCallPatch::suspend` | Does **not** interrupt in-flight tool | Stops at safepoint (`AgentLoopStop::Suspended`), freezes `steering` & `follow_up`, resumes via `continue_suspended()` |
| `DetachSignal` | `Ctrl+B` / `session.detach_active_tools()` | Detach-capable tools hand off running work to a background manager and return a normal settled `ToolResult`; non-detachable tools ignore it | Run continues normally to `TurnEnd`, immediately draining queued `Steering` / continuing conversation |

Wiring:
- **`pi-plugin::ToolContext`**: Add `detach_signal: DetachSignal` with `pub fn detach_signal(&self) -> &DetachSignal` (defaults to `DetachSignal::none()` for standalone/test contexts).
- **`pi-agent`**:
  - `ToolScheduler::execute_batch` / `execute_recovery_batch` registers a **per-batch** `DetachHandle` on `Agent`'s `ActiveRun` (NOT run-global!), so detaching Turn 1 never pre-detaches Turn 2.
  - **Sequential & multi-wave batch semantics on `Ctrl+B` (author call)**:
    - When `DetachHandle` fires while a tool (or active parallel wave) is executing, currently executing detachable tools observe `detach_signal` and settle immediately with their backgrounded `ToolResult`.
    - Once the batch observes that `detach_signal` fired during an earlier call/wave, any **unstarted remaining calls in that same batch** (remaining calls in a `ToolExecutionMode::Sequential` batch, or queued waves beyond `max_parallel_tools` in a `Parallel` batch) are **not started**; instead, `ToolScheduler` emits a normal settled `ToolResultMessage` (`is_error: false`, `"Skipped because an earlier tool call in this turn was moved to background."`) for each unstarted call (mirroring `ToolCallSuspend`'s zero-dangling-call sibling settlement).
    - **Why**: In sequential mode this prevents running dependent follow-up steps (e.g. `cargo test`) before the backgrounded step (`cargo build`) finishes; in multi-wave parallel mode it guarantees pressing `Ctrl+B` immediately unblocks the turn and drains queued `Steering` rather than blocking again on wave 2. The next turn begins with a fresh un-signaled `DetachHandle`.
  - **Nested `codemode` calls (author call)**: `InvocationNestedExecutor` (`crates/pi-agent/src/tool_scheduler/nested.rs`) always supplies `DetachSignal::none()` to nested tool invocations, and `ConfiguredBashTool` / `ConfiguredPowerShellTool` reject `background: true` when invoked without a top-level user session background runtime (or inside a nested call), preserving `bash`'s typed `output_schema` (`{ output, truncated, exit_code, wall_time_seconds }`) for `pi-plugin-codemode` with zero union-type breakage.
  - `Agent::detach_active_tools(&self) -> bool` fires the current active batch's `DetachHandle` (returns `false` if no tool batch is active or it was already detached).
- **`pi-session`**:
  - `Generation::detach_active_tools(&self) -> bool` -> delegates to `self.runtime.agent().detach_active_tools()`.
  - `Session::detach_active_tools(&self) -> bool` -> public frontend method called by TUI (`Ctrl+B`) and available to RPC/ACP/SDK embedders.

### 5.2 Detachable Shell Execution (`crates/pi-shell`)

Refactor `execute_launch` in `crates/pi-shell/src/lib.rs` to support cooperative detachment without killing the process group:
- Extend `ShellRequest` with `pub detach_signal: DetachSignal` (defaulting to `DetachSignal::none()` in existing helpers so all existing callers keep working) and `pub eager_log_file: bool` (or materialize the temp log file immediately when detaching / starting in background).
- Add a new entry point (e.g. `execute_detachable(...) -> Result<ShellOutcome, ShellError>`), while keeping `execute_with_environment` / `execute_configured` as thin wrappers for synchronous callers:
  ```rust
  pub enum ShellOutcome {
      Completed(ShellResult),
      Detached(DetachedShell),
  }
  ```
- What `DetachedShell` owns (moving ownership out of `execute_launch` without dropping `ProcessTree` or `Child`):
  - `child: tokio::process::Child`
  - `process_tree: ProcessTree` (still armed; terminating `DetachedShell` or dropping it before completion kills the process group)
  - `readers: PipeReaders` + `receiver: mpsc::Receiver<(ShellStream, Vec<u8>)>`
  - `capture: OutputCapture` (guaranteed to have an open, flushed temp log file `output_path: PathBuf` created upon detach if not already created, plus rolling tail snapshot for instant preview!)
  - `chunk_decoders`, `started_at`, `deadline` (retaining any user/model-specified `timeout`!)
  - Its **own independent `AbortHandle` / `AbortSignal`** (decoupled from the foreground turn's `AbortSignal`, so pressing `Esc` in a later foreground turn NEVER kills this detached shell!).
- `DetachedShell` exposes:
  - `output_path(&self) -> &Path`
  - `output_snapshot(&self) -> String` (current bounded tail captured so far)
  - `run_to_completion(self, cancel: AbortSignal, on_update: impl Fn(DetachedShellProgress) + Send + Sync) -> ShellResult` (drives the remaining `child.wait()` / pipe reads / `deadline` / `cancel` loop until exit, flushing the temp log file and releasing `ProcessTree` on normal exit).
- **Important edge case**: If the command exits during the same poll tick as `detach_signal`, prefer completing synchronously (`ShellOutcome::Completed`) so no pointless background job is created for an already-finished command.

### 5.3 Background Shell Runtime & Tool Contract (`pi-plugin-bash`, `pi-plugin-powershell`)

Introduce a shared `BackgroundShellRuntime` (in `pi-plugin-bash` or `domains/coding/tool-support` so both `ConfiguredBashPlugin` and `ConfiguredPowerShellPlugin` share one registry and task ID space per session; exact crate placement left to the builder):

1. **Task identity & state**:
   - Short human-readable session-scoped IDs: `bg-1`, `bg-2`, ... (monotonically increasing per session).
   - Per-task state: `id`, `session_id`, `linked_tool_call_id`, `shell_kind` (`"bash"` | `"powershell"`), `command`, `cwd`, `started_at_ms`, `updated_at_ms`, `status` (`ActivityStatus`), `output_path: PathBuf`, `recent_tail` (ring buffer of last ~30 lines, throttled updates every ~500ms–1s for TUI presentation), `exit_code`, `timed_out`, `kill_handle: AbortHandle`, `suppressed_wakeup: bool` (set `true` when explicitly killed by the user via TUI/slash command).
2. **`bash` & `powershell` tool schema (on configured product plugins)**:
   - Keep `command: string` (required) and `timeout?: number` (optional).
   - Add `background?: boolean` (optional, default `false`):
     *"Run this command in the background when it is long-running (CI watchers, builds, test suites, dev servers). After a brief startup check, returns a task ID and log file path immediately without blocking the conversation. You will be notified automatically when it exits—do not poll in a sleep loop."*
   - **Startup probe window (when `background: true`)**: Wait up to **1.5 seconds** (constant, builder-tunable 1–2s) before detaching.
     - If the command finishes or fails within 1.5s (e.g. typo, missing binary, port already in use), return the normal synchronous `ToolResult` immediately—zero wasted background task or follow-up notification turn.
     - If still running after 1.5s, detach via `DetachedShell` and register in `BackgroundShellRuntime`.
   - **Mid-execution detach (when `background: false`)**: Listen to `context.detach_signal()`. When `Ctrl+B` fires, `execute_detachable` returns `ShellOutcome::Detached(detached)` immediately, registering the running process in `BackgroundShellRuntime` without interrupting it.
   - **Settled `ToolResult` on backgrounding** (`is_error: false`):
     - Human/model text summary:
       ```text
       Command moved to background as bg-1 (still running).
       Log file: /tmp/pi-bash-xxxx.log
       Recent output:
       <last ~20 lines captured so far, if any>

       You will be notified automatically when bg-1 finishes. Do not poll with sleep; inspect the log file with read or use shell_task if the user asks for status or wants to stop it.
       ```
     - `details` JSON includes `{ "background": true, "taskId": "bg-1", "outputPath": "...", "status": "running" }`.
     - `structured_content` includes `{ "background": true, "task_id": "bg-1", "status": "running", "output_path": "...", "output": "..." }`.
3. **Minimal model management tool: `shell_task` (1 compact tool)**
   - Actions:
     - `list`: list active & recent background shell tasks for this session (`task_id`, `status`, `elapsed_secs`, `command`, `output_path`, `exit_code`).
     - `status` (`task_id`, optional `tail_lines` default 40): returns current state, elapsed time, `output_path`, and recent output tail without spawning a shell.
     - `stop` (`task_id`): gracefully terminates the task's `ProcessTree` and marks it `Interrupted` (sets `suppressed_wakeup = true` so stopping does not emit a redundant follow-up notification turn).
   - **Token discipline**: Keeping this as a single compact tool (and encouraging `read` on `output_path` for deep log inspection) avoids multi-tool schema bloat and polling tools.
4. **Completion notification & token discipline**:
   - When the background worker finishes (`Completed`, `Failed`, `TimedOut`, or `Interrupted`):
     - Flush temp log file, update task state, publish terminal `ActivitySnapshot`.
     - If `suppressed_wakeup` is `true` (killed explicitly by user via TUI/slash command or by `shell_task(stop)`): **do NOT trigger an AI turn** (0 token cost). Optionally append a silent `display: true` custom entry or rely on the updated card/activity snapshot (builder call: prefer silent non-turn notification/activity update so transcript stays clean).
     - Otherwise (natural completion, non-zero exit, or timeout): call `SessionContext::send_message`:
       - `custom_type: "shell_task_settled"`
       - `content`: concise bounded summary (`task_id`, truncated command, exit code / timeout status, elapsed duration, `output_path`, and **strictly bounded last 30 lines / ≤ 4 KB** of output—never the full log).
       - `details`: structured JSON `{ taskId, command, status, exitCode, timedOut, elapsedMs, outputPath }` (rendered cleanly by a `MessagePresenter` on the bash plugin).
       - `SendMessageOptions { trigger_turn: Some(true), deliver_as: None }` — automatically wakes an idle session, or queues cleanly if the user/model is currently mid-turn.
   - **Concurrency / resource guard**: Cap concurrent background shell tasks per session (e.g., default 8, configurable) with a clear error message if exceeded.
5. **Generation reload & session shutdown lifecycle**:
   - `session_start`: bind/update `(session_id -> SessionContext)` in `BackgroundShellRuntime`, and re-publish all in-flight `ActivitySnapshot`s for that session so `/reload` seamlessly restores live TUI state.
   - `session_shutdown`:
     - If `event.reason == SessionShutdownReason::Reload`: keep running tasks alive; detach stale `SessionContext` until the next generation's `session_start` rebinds it. (If a task finishes during the tiny reload window, buffer its pending completion notification and deliver it right after `session_start` rebinds!)
     - If `event.reason` is `Quit | New | Resume | Fork`: cancel and terminate all `ProcessTree`s owned by `session_id`, await worker cleanup, and remove activities.
6. **Slash commands (for zero-token user control & Starline overlay dispatch)**:
   - Register `/tasks` (or `/bg` alias) command owning shell-task subcommands (`/tasks`, `/tasks stop <id>`, `/tasks log <id>`) so Starline's popover can stop/inspect shell tasks purely via `TuiEffect::RunCommand(...)` without coupling `pi-plugin-starline` to `pi-plugin-bash`.

### 5.4 Reserved Interop Slots (Phase 2: Subagent `AwaitingExternal` & `domains/daemon`)

- **Main interactive session (v1)**: NEVER freezes in `AgentLoopStop::Suspended` while waiting for a background shell. After `bash` returns its settled background `ToolResult`, the model replies briefly and the session returns to **Idle** with an active `ActivitySnapshot(Running)`. Subsequent user inputs proceed with zero blocking.
- **Reserved slot 1 — Isolated subagents & `Suspend(AwaitingExternal)` (Phase 2)**:
  - In v1, `ProductSessionFactory` sets `background_tasks: false` for `SessionExecutionOrigin::Subagent` generations, keeping `IsolatedSessionRegistry` and `SubagentRuntime` untouched and preventing background callbacks from bypassing subagent concurrency limits, `AgentState` tracking, or parent task-report delivery.
  - v1 reserves the exact seams needed for Phase 2 without reworking v1:
    1. `DetachHandle` / `DetachSignal` on `ToolContext` is session-origin agnostic.
    2. `BackgroundShellRuntime` indexes tasks by `owner_session_id` and routes completion delivery through a small internal notification dispatcher trait/enum rather than hardcoding bare `SessionContext::send_message`.
    3. Once Phase 2 adds a formal `pi-session` external-wake entrypoint on `IsolatedSessionRegistry` (persisting `last_suspend_reason`, routing external completions through `SubagentRuntime` turn monitoring/concurrency budgets, and honoring `UserPaused` vs `AwaitingExternal`), `BackgroundShellRuntime` plugs non-`User` sessions into that dispatcher and enables `background_tasks` for subagents.
- **Reserved slot 2 — `domains/daemon` (Phase 2)**:
  - In v1, `domains/daemon` continues constructing `BashToolOptions::new(...)` with `background_tasks: false`, preserving `RunOutboxContext` per-wake lifecycle, `DaemonBoundTool`, `UnattendedPolicy`, and daemon's persistent `checkpoint_save` + `schedule(follow_up)` pattern.
  - Because `BackgroundShellRuntime` decouples completion dispatch from direct `SessionContext::send_message`, Phase 2 can wire a daemon-specific completion bridge that converts background shell completions into formal daemon Inbox signals (`InboundKind`), enabling unattended channel wakes through `DaemonRunGuard` / `UnattendedPolicy` when desired.

### 5.5 TUI, Keybindings, and Unified Activities UX

1. **`Ctrl+B` Keybinding (`apps/pi-cli`)**:
   - Add `AppAction::BackgroundTask` mapped by default to `ctrl+b` (verified free in `apps/pi-cli/src/tui/platform/keybindings.rs`; add to `/hotkeys` reference).
   - Behavior on `Ctrl+B`:
     - When `app.session.is_running`: call `session.detach_active_tools()`.
       - If `true`: set transient status `"Moving active task to background..."` (the tool immediately settles, `AgentLoop` finishes the turn, and any queued `Steering` message immediately runs!).
       - If `false`: set transient status `"No backgroundable task running"`.
     - When idle (no running foreground tool): no-op (or optionally open the unified Activities overlay if active background tasks exist—builder call; keeping `Ctrl+B` strictly "background active task" and clicking the pill / `/tasks` for the list avoids surprise popovers).
2. **Contextual Hints (preserving `Steering` queue)**:
   - While a foreground tool is running (`app.session.is_running`):
     - When `Steering` messages are queued (`draw_context_panel` in `apps/pi-cli/src/tui/ui/view/draw.rs`), append a subtle hint alongside `Option+Up to edit all queued messages`:
       `↳ Option+Up to edit queued · Ctrl+B to background running task` (using the resolved keybinding display for `AppAction::BackgroundTask`, omitted if unbound).
   - Pending `bash` / `powershell` card footer/elapsed line may display `Elapsed 12s · Ctrl+B to background` when partial (keeping Tidy's deduplicated duration header clean).
3. **Live Background Shell Card (`present_shell_tool` & Tidy)**:
   - Update `BashPresenter` / `PowerShellPresenter` to opt into `subscribes_to_activities(&self, tool_name) -> true` (matching `SubagentsPlugin`).
   - In `present_shell_tool` (`domains/coding/tool-support/src/presentation.rs`): look up `ctx.activities.by_tool_call(ctx.tool_call_id)`. When linked to an `ActivitySnapshot` of `kind == "shell"`:
     - Show live status badge & elapsed duration (`Running 6m 12s`, `Completed 12m 4s`, `Failed (exit 1)`, `Killed`, `Timed out`), task ID (`bg-1`), log file path, and the latest streaming tail lines from `activity.detail`.
     - `Tidy` (`plugins/tui/pi-plugin-tidy/src/tui/groups/collect.rs`) already queries `ActivityLookup::by_tool_call(env.activities, id)` and renders `describe_activity` (`running X`, `paused X`, `exited 0`, `killed`, `timed out`)—it will light up automatically once shell activities carry `linked_tool_call_id`!
4. **Unified Activities Pill & Interactive Popover (`plugins/tui/pi-plugin-starline`)**:
   - Upgrade `StarlineUiState::subagents` (`SubagentRow`) into a unified `ActivityRow` storing `id`, `kind` (`"shell"`, `"subagent"`, etc.), `label`, `status`, `elapsed_secs`, `detail_preview` (optional tail/reason), and `output_path`.
   - Footer pill continues to count all in-flight activities (`shell` + `subagent` + `suspended`), showing a clear label (e.g. `● 2 tasks` or `● 1 bg` when shell/mixed, preserving existing compact display when only subagents exist).
   - Make the Starline Activities popover **interactive** (Up/Down selection, like `Model`/`Thinking` pickers):
     - Shows all active & recent `shell`, `subagent`, and `suspended` activities with distinct status glyphs (`●` running, `‖` suspended/paused, `✓` completed, `✗` failed/timed out, `!` killed), kind badge `[shell]` / `[subagent]`, and live elapsed time.
     - Displays a compact preview pane/footer for the selected row (e.g. last 3–5 output lines + log path for `shell`, or pause reason for `suspended`).
     - Action hotkeys inside the popover (dispatched cleanly via `TuiEffect::RunCommand`, zero cross-plugin coupling):
       - On running `shell`: `x` / `k` → `/tasks stop <id>` (zero-token kill, no AI wakeup).
       - On running `subagent`: `p` → pause agent, `x` → interrupt agent; on `suspended` subagent: `r` → resume agent (delegating to `/agents ...`).
       - On any `shell` with `output_path`: `Enter` / `l` → open full log preview or `/tasks log <id>` (builder decides whether inline scroll inside popover or bottom view).

### 5.6 Text Sketch of the End-to-End UX

```text
$ cd /Users/bytedance/codes/open-source/herdr-ui && gh run watch 5011970770 ... (timeout 1800s)
  ↳ bg-1 · Running 6m 12s · /tmp/pi-bash-9f2a.log
  ✓ build-linux (2m 10s)
  ● build-macos-arm64 (in progress...)

你: 进度如何了
助手: bg-1 目前还在跑，build-linux 已通过，build-macos-arm64 正在编译中，暂无报错。

─ ⠋ 1 shell: bg-1 (gh run watch) 6m 15s ─────────────────────────────
> _
─────────────────────────────────────────────────────────────────────
~/codes/open-source/herdr-ui (main)       [● 1 bg]   deepseek-v4
```

And if the model forgot `background: true` and the user typed a message while `bash` was blocking:

```text
 Steering: 进度如何了
 ↳ Option+Up to edit queued · Ctrl+B to background running task
─ ⋮ Working ─────────────────────────────────────────────────────────
```

Pressing `Ctrl+B` detaches `gh run watch` into `bg-1`, settles the tool card immediately, and drains `Steering: 进度如何了` on the very next tick.

## 6. Verification Plan

1. **Unit & contract tests (`crates/pi-core`, `crates/pi-agent`, `crates/pi-shell`, `crates/pi-session`)**:
   - `DetachHandle` / `DetachSignal` idempotency and child propagation.
   - `ToolScheduler` per-batch `DetachSignal` isolation (detaching Turn 1 does not pre-detach Turn 2), skipping unstarted remaining calls in a sequential or multi-wave batch after detach with zero dangling tool calls, keeping nested `InvocationNestedExecutor` calls non-detachable (`DetachSignal::none()`), and verifying `SuspendSignal` and `DetachSignal` do not cross-trigger.
   - `pi-shell`: detaching a running child mid-execution preserves the OS process, continues streaming to the temp log file, honors original `timeout`, ignores foreground `AbortSignal` after detach, and kills the entire `ProcessTree` when the detached cancel handle fires or drops.
   - `pi-session`: `Session::detach_active_tools()` unblocks a blocked batch and immediately drains queued `Steering` with zero dangling Pi v4 tool calls.
2. **Plugin & host-mode tests (`pi-plugin-bash`, `pi-plugin-powershell`, `pi-coding`)**:
   - `background: true` fast failure (< 1.5s) returns synchronously without spawning a background task.
   - `background: true` long command detaches after startup probe, publishes live `ActivitySnapshot(kind: "shell", linked_tool_call_id)`, streams to temp log, and emits one bounded `shell_task_settled` message waking an idle session on completion.
   - Manual user stop (`suppressed_wakeup = true`) kills process tree and triggers **zero** AI wakeup turns.
   - Reload test: `SessionShutdownReason::Reload` preserves running task and delivers completion after `session_start` rebinds; `SessionShutdownReason::Quit` kills process tree.
   - Host/origin gating test: `PresentationMode::Tui | PresentationMode::Rpc` for `SessionExecutionOrigin::User` enables `background` parameter + `shell_task` + `/tasks`; `PresentationMode::Print`, `PresentationMode::Json`, `SessionExecutionOrigin::Subagent`, and `domains/daemon` keep synchronous `bash`/`powershell` without `shell_task`.
   - `domains/coding/src/prompt/oracle_tests.rs` and `domains/coding/tests/integration/features.rs` remain green unchanged.
3. **TUI tests (`apps/pi-cli`, `pi-plugin-starline`, `pi-plugin-tidy`)**:
   - `Ctrl+B` dispatches `AppAction::BackgroundTask` -> `session.detach_active_tools()` without aborting or dropping queued `Steering`.
   - `Queued Steer` context panel displays the `Ctrl+B` hint when a task is running.
   - `present_shell_tool` renders linked live `ActivitySnapshot` status, elapsed, and tail preview.
   - Starline Activities pill & popover list mixed `shell` + `subagent` + `suspended` rows and emit the expected `TuiEffect::RunCommand` on stop/pause/resume keys.

## 7. Left to the Builder

- Exact module placement of `BackgroundShellRuntime` (inside `pi-plugin-bash` shared with `pi-plugin-powershell`, or in `domains/coding/tool-support`).
- Exact startup probe duration within the 1–2s band (default 1500ms), default per-session max concurrent background shells (default 8), and throttling cadence for live `ActivitySnapshot` tail refreshes (e.g. 500ms).
- Exact log-viewing UX inside Starline's popover (inline tail preview + expandable log view vs `/tasks log <id>` transcript notice).
- Exact ABI sequencing (folding `DetachSignal` into the in-progress ABI 49 bump vs bumping to ABI 50 once ABI 49 commits).
- Exact slash command aliases (`/tasks` + `/bg`) and completion-notification silent vs display-only formatting when a user manually stops a task.
