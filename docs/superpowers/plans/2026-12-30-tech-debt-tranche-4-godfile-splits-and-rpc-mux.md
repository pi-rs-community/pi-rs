# Tech-Debt Tranche 4: God-File Decomposition, Protocol Mux Deduplication & Audit Closure Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Decompose all six >3,000-LOC production god-files into cohesive `< 1,200`-LOC submodules (`F018`), deduplicate `daemon.sock` / `/v1/ws` JSON-RPC muxing (`DaemonJsonRpcMux`) and `crates/pi-rpc`'s triple command model + Feishu CLI coupling (`F021`), and close out `TECH_DEBT_AUDIT.md` with all 30 findings verified `[RESOLVED]`.

**Architecture:** Perform pure, behavior-preserving module decompositions guarded by the relocated owning-crate unit suites from Tranche 3; extract channel-specific CLI/doctor/redaction hooks onto `pi_channel_sdk::ChannelPlugin` so `domains/daemon` has no hardcoded Feishu logic in `cli_host`; unify `crates/pi-rpc` onto one canonical `RpcCommand` and `RawValue` JSON-RPC 2.0 envelope; share a single `DaemonJsonRpcMux` across `daemon.sock` and `/v1/ws` serving `CodingMuxDispatcher`'s backward-compatible 12-field `session/list` superset; and run the repeat-run `tech-debt-audit` verification pass.

**Tech Stack:** Rust 2024, `pi-coding`, `pi-plugin-subagents`, `pi-tui-runtime`, `pi-agent`, `pi-channel-sdk`, `pi-daemon`, `pi-plugin-feishu`, `pi-rpc`, TypeScript codegen (`packages/pi`, `packages/rpc-types`).

**Spec:** `docs/superpowers/specs/2026-12-30-tech-debt-zero-overhaul-design.md`

## Global Constraints

- Execute in an isolated git worktree (`superpowers:using-git-worktrees`) branched after Tranche 3.
- Run GitNexus `impact` before moving/refactoring cross-module symbols and `detect-changes --scope all --repo .` before every commit.
- Run **only** affected-crate targeted checks per task (`cargo test -p <crate>`, `cargo clippy -p <crate> --all-targets -- -D warnings`, `cargo fmt --all -- --check`, `git diff --check`), running the full `cargo test --workspace --no-fail-fast` exit gate **only** in Task 6 before landing on `main` (`RULE[user_global]`).
- Preserve external JSON-RPC wire compatibility for `Pie` and `pi-code` across `daemon.sock`, `/v1/ws`, and `--mode jsonrpc-mux`.
- Zero compatibility shims or dead re-export wrappers.

## Review Focus

- **`/v1/ws` `session/list` backward compatibility with 6-field `RpcSessionDescriptor` readers AND 12-field `Pie` `MuxSessionSummary` readers:** Every item returned by `/v1/ws` and `daemon.sock` unified `session/list` must include `sessionId`, `name`, `title`, `firstUserMessage`, `cwd`, `workspacePreset`, `isIdle`, `isRunning`, `activeSubscribers`, `pendingApprovals`, `updatedAtMs`, and `profile` (plus `messageCount`, `sizeBytes`, `storageKind`, `isWorktree` when `includeStats: true`). Pinned in Task 5.
- **`/v1/ws` `session/list` with `profile: "background"` leaking local IM `ThreadKey`s or host `sessionJsonlPath`s:** Over `/v1/ws` (`TransportTrust::RemoteConfined`), `profile: "background"` must return only `allowed_roots`-confined `UnifiedSessionItem` rows, keeping raw `state.host.list_sessions` `DaemonSessionSummary` output restricted strictly to `LocalTrusted` `daemon.sock`. Pinned in Task 5.
- **Negative JSON-RPC 2.0 request IDs (`-1`), missing `"pong": true` on stdio `ping`, and `"revise"` permission responses missing `"instruction"` in `crates/pi-rpc`:** Must accept negative `i64` IDs, include `"pong": true` on stdio `ping`, and reject empty/missing `"instruction"` on `"revise"` with `InvalidParams`. Pinned in Task 4.
- **Subagent V1/V2 journal checkpoint replay & child→parent usage delta reconciliation across the `pi-plugin-subagents/src/runtime/` split:** Existing foreground/background recovery and usage tests must pass identically with zero lock-order inversions. Pinned in Task 2.
- **TUI filesystem/git side effects inside `pi-tui-runtime/src/model/`:** `persist_ui_setting`, theme polling, and `detect_git_branch` must not run hidden inside pure model data structs after splitting `model/state.rs`. Pinned in Task 3.

---

## File Structure

- `domains/coding/src/mux/{mod.rs,entry.rs,offline_catalog.rs,directory.rs,search.rs,sidecar.rs,confinement.rs,sweeper.rs,tests.rs}` — Decompose 6,309-LOC `mux/mod.rs` (`F018`).
- `plugins/features/pi-plugin-subagents/src/runtime/{mod.rs,state.rs,checkpoint.rs,progress.rs,lifecycle.rs,wait.rs,tests.rs}` (replacing monolithic 4,966-LOC `src/runtime.rs`) — Decompose subagent runtime (`F018`).
- `crates/pi-tui-runtime/src/model/{state.rs,input_history.rs,modal_stack.rs,scroll.rs,reducer.rs}` & `crates/pi-agent/src/tool_scheduler/{mod.rs,plan.rs,prepare.rs,execute.rs,telemetry.rs,tests.rs}` (replacing monolithic 3,422-LOC `state.rs` and 3,016-LOC `tool_scheduler.rs`) — Decompose TUI model and agent tool scheduler (`F018`).
- `crates/pi-rpc/src/{rpc.rs,schema.rs,jsonrpc.rs,connection.rs}` & `packages/rpc-types/**` — Collapse triple `RpcCommand` enums, deduplicate connection loop, adopt `RawValue` + `i64`-ID JSON-RPC envelope, fix stdio `ping` `"pong": true`, and reject `"revise"` without `"instruction"` (`F018`, `F021`).
- `domains/daemon/channel-sdk/src/lib.rs`, `domains/daemon/plugins/channels/pi-plugin-feishu/src/**`, `domains/daemon/src/cli_host/{mod.rs,daemon.rs,ops.rs,supervisor.rs,doctor.rs,pairing.rs,signals.rs}`, `domains/daemon/src/mux/mod.rs` (new shared `DaemonJsonRpcMux`), `domains/daemon/src/runtime/ipc/server.rs`, `domains/daemon/src/remote/ws.rs` — Decouple Feishu behind `ChannelPlugin`, split `cli_host`, and unify IPC + WS JSON-RPC muxing (`F018`, `F021`).
- `TECH_DEBT_AUDIT.md` — Final repeat-run verification moving `F001`–`F030` to `Resolved`.

---

### Task 1: Decompose `domains/coding/src/mux/mod.rs` (6,309 LOC) into Cohesive Submodules (`F018`)

**Files:**
- Create: `domains/coding/src/mux/{entry.rs,offline_catalog.rs,directory.rs,search.rs,sidecar.rs,sweeper.rs,tests.rs}`
- Modify: `domains/coding/src/mux/{mod.rs,confinement.rs,jsonrpc_router.rs}`

**Interfaces:**
- Preserves all public `pi_coding::mux::*` exports while splitting `CodingSessionPool` responsibilities so every production file under `domains/coding/src/mux/` is `< 1,100` LOC:
  - `entry.rs`: `InteractiveSessionEntry` lifecycle, RPC pumping, lease parking
  - `offline_catalog.rs`: sessionless model/command/config/permission queries & mutations
  - `directory.rs`: cold history & unified SQLite + JSONL + background directory aggregation
  - `search.rs`: confined regex/substring session search
  - `sidecar.rs`: sidecar listing & promotion
  - `sweeper.rs`: idle session & background hub eviction
  - `tests.rs`: extracted 1,534 LOC of inline mux unit tests

- [ ] **Step 1: Verify baseline `pi-coding` mux tests pass before extraction**

Run: `cargo test -p pi-coding mux::`
Expected: PASS.

- [ ] **Step 2: Split `domains/coding/src/mux/mod.rs` into the 7 focused submodules with clean `pub(super)` boundaries**

Verify via `wc -l domains/coding/src/mux/*.rs` that no production file exceeds `1,200` LOC.

- [ ] **Step 3: Run targeted `pi-coding` and `jsonrpc_mux` tests and Clippy**

Run: `cargo test -p pi-coding && cargo test -p pi-cli-integration-tests --test jsonrpc_mux && cargo clippy -p pi-coding --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add domains/coding/src/mux
git commit -m "refactor(coding): decompose monolithic mux/mod.rs into focused subsystem modules"
```

---

### Task 2: Decompose `pi-plugin-subagents/src/runtime.rs` (4,966 LOC) into Focused Submodules (`F018`)

**Files:**
- Create: `plugins/features/pi-plugin-subagents/src/runtime/{mod.rs,state.rs,checkpoint.rs,progress.rs,lifecycle.rs,wait.rs,tests.rs}`
- Delete: `plugins/features/pi-plugin-subagents/src/runtime.rs`

**Interfaces:**
- Preserves `SubagentRuntime` public API while isolating:
  - `state.rs`: core state structs, lock acquisitions, and invariants
  - `checkpoint.rs`: V1/V2 journal checkpoint codecs, patch compaction, crash recovery, and bottom-up usage delta reconciliation
  - `progress.rs`: `AgentLiveProgress` folding and `ActivitySnapshot` projection
  - `lifecycle.rs`: concurrency/depth admission, `LaunchTicket`, turn follow-up, suspend/resume, interrupt
  - `wait.rs`: inter-agent message waiting and parent notification
  - `tests.rs`: extracted 950 LOC of inline runtime tests

- [ ] **Step 1: Verify baseline `pi-plugin-subagents` tests pass**

Run: `cargo test -p pi-plugin-subagents`
Expected: PASS.

- [ ] **Step 2: Split `runtime.rs` into `src/runtime/{mod,state,checkpoint,progress,lifecycle,wait,tests}.rs`**

Verify via `wc -l plugins/features/pi-plugin-subagents/src/runtime/*.rs` that no production file exceeds `1,200` LOC.

- [ ] **Step 3: Run `pi-plugin-subagents` unit & integration suites and Clippy**

Run: `cargo test -p pi-plugin-subagents && cargo clippy -p pi-plugin-subagents --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add plugins/features/pi-plugin-subagents
git commit -m "refactor(subagents): split 5k-LOC runtime.rs into state, checkpoint, progress, lifecycle, and wait submodules"
```

---

### Task 3: Decompose `pi-tui-runtime/src/model/state.rs` (3,422 LOC) and `pi-agent/src/tool_scheduler.rs` (3,016 LOC) (`F018`)

**Files:**
- Create: `crates/pi-tui-runtime/src/model/{input_history.rs,modal_stack.rs,scroll.rs,reducer.rs}`
- Modify: `crates/pi-tui-runtime/src/model/{mod.rs,state.rs}` & `crates/pi-tui-runtime/src/{event_loop.rs,commands/router.rs}`
- Create: `crates/pi-agent/src/tool_scheduler/{mod.rs,plan.rs,prepare.rs,execute.rs,telemetry.rs,tests.rs}`
- Delete: `crates/pi-agent/src/tool_scheduler.rs`

**Interfaces:**
- Pure data structures (`InputHistory`, `ModalStack`, `TranscriptScroll`) and the `AgentSessionEvent` reducer live in dedicated `crates/pi-tui-runtime/src/model/*` files with disk/git side effects (`persist_ui_setting`, theme reload, git branch detection) triggered via host commands/effects outside pure model reducers.
- `crates/pi-agent/src/tool_scheduler/` separates batch concurrency planning (`plan.rs`), argument validation + plugin `tool_call` hooks + terminal permission evaluation (`prepare.rs`), execution + background detach handoff (`execute.rs`), and span instrumentation (`telemetry.rs`).

- [ ] **Step 1: Add pure reducer/scheduler unit assertions in `crates/pi-tui-runtime/tests/model_state.rs` and `crates/pi-agent`**

Verify `App` reducer transitions run purely in memory without touching `SettingsManager` or `git` subprocesses.

- [ ] **Step 2: Perform both module splits (`pi-tui-runtime/src/model/*` and `pi-agent/src/tool_scheduler/*`)**

Confirm every production submodule under `model/` and `tool_scheduler/` is `< 1,200` LOC.

- [ ] **Step 3: Run targeted tests (`pi-agent`, `pi-tui-runtime`, `pi-cli`) and Clippy**

Run: `cargo test -p pi-agent && cargo test -p pi-tui-runtime && cargo test -p pi-cli --test tui && cargo clippy -p pi-agent -p pi-tui-runtime -p pi-cli --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add crates/pi-agent crates/pi-tui-runtime
git commit -m "refactor(tui,agent): decompose model/state.rs and tool_scheduler.rs into focused single-responsibility modules"
```

---

### Task 4: Collapse Triple `RpcCommand` Model & Unify `RawValue` JSON-RPC 2.0 Codec in `crates/pi-rpc` (`F018`, `F021`)

**Files:**
- Create: `crates/pi-rpc/src/connection.rs`
- Modify: `crates/pi-rpc/src/{lib.rs,rpc.rs,schema.rs,jsonrpc.rs}`
- Modify: `packages/rpc-types/**` & `specs/**` (regenerate if schema output changes)

**Interfaces:**
- Produces:
  - Single canonical `pi_rpc::schema::RpcCommand` used directly for runtime dispatch and `schemars` generation (deleting private duplicate `rpc::RpcCommand` and unifying `SchemaClientMethod` projection).
  - Single generic `run_connection_driver` in `crates/pi-rpc/src/connection.rs` replacing the duplicated `run_connection_with_options` / `run_connection_jsonrpc` loops.
  - `RawValue`-backed `parse_incoming_jsonrpc` accepting full JSON-RPC 2.0 `JsonRpcId::Number(i64)` (including negative integer IDs), stdio `ping` returning `{"pong": true, "ts": ..., "serverTs": ...}`, and `parse_permission_response_value` rejecting `"revise"` without a non-empty `"instruction"` (`InvalidParams`).

- [ ] **Step 1: Write failing protocol tests in `crates/pi-rpc`**

1. `jsonrpc_accepts_negative_integer_request_id` (`"id": -7` round-trips `-7` in response).
2. `stdio_jsonrpc_ping_includes_pong_true`.
3. `permission_response_revise_requires_non_empty_instruction` (`{"action":"revise"}` → `Err`).

- [ ] **Step 2: Run `pi-rpc` tests to verify failure**

Run: `cargo test -p pi-rpc`
Expected: FAIL.

- [ ] **Step 3: Collapse `rpc::RpcCommand` into `schema::RpcCommand`, unify the connection loop into `connection.rs`, switch JSON-RPC envelope parsing to `RawValue` + `i64` IDs, and fix `ping` / `revise`**

Verify `crates/pi-rpc/src/rpc.rs` and `jsonrpc.rs` each drop well below their previous 3,122 / 2,589 LOC monolith sizes.

- [ ] **Step 4: Run targeted `pi-rpc`, `pi-js-plugin` codegen, and `pi-cli` RPC tests + Clippy**

Run: `cargo test -p pi-rpc -p pi-js-plugin && cargo test -p pi-cli --test cli_unit && cargo clippy -p pi-rpc -p pi-js-plugin --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/pi-rpc crates/pi-js-plugin packages/rpc-types specs
git commit -m "refactor(rpc): unify RpcCommand model, connection loop, and RawValue i64 JSON-RPC envelope"
```

---

### Task 5: Decouple Feishu Behind `ChannelPlugin`, Split `cli_host`, and Share `DaemonJsonRpcMux` Across `daemon.sock` & `/v1/ws` (`F018`, `F021`)

**Files:**
- Modify: `domains/daemon/channel-sdk/src/lib.rs` (extend `ChannelPlugin` / `ChannelAdapterDescriptor` with `secret_values_to_redact`, `doctor_probe`, and `merge_watch_conversations` hooks)
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/**` (implement the new `ChannelPlugin` hooks)
- Create: `domains/daemon/src/mux/mod.rs` (`DaemonJsonRpcMux`)
- Create: `domains/daemon/src/cli_host/{supervisor.rs,doctor.rs,pairing.rs,signals.rs}`
- Modify: `domains/daemon/src/{lib.rs,cli_host/mod.rs,cli_host/daemon.rs,cli_host/ops.rs,runtime/ipc/server.rs,remote/ws.rs}`

**Interfaces:**
- Produces:
  - `DaemonJsonRpcMux` parameterized by `TransportContext` (`LocalIpc` vs `RemoteWs { auth, allowed_roots }`) sharing:
    - Structured `daemon_error_to_jsonrpc` error details (`data.details.daemonError`), `(epoch, fromSeqExclusive)` `session/subscribe` replay/snapshot streaming, `permission/request` + `ui/request` bidirectional response routing, and `daemon/{approve,reject,revise}` handlers.
    - Full `CodingMuxDispatcher` cold/catalog method routing on both `daemon.sock` and `/v1/ws` (`session/{list,getSummary,getHistory,listSidecars,search}` gated on `RemoteScope::SessionRead`; `session/{create,setName,promoteSidecar,delete}` + `tree/{fork,clone}` gated on `RemoteScope::SessionWrite`), returning the 12-field `MuxSessionSummary` superset (backward-compatible with all 6 `RpcSessionDescriptor` fields).
    - `profile: "background"` returning raw `state.host.list_sessions` `DaemonSessionSummary` **only** on `LocalIpc`, and `allowed_roots`-confined `UnifiedSessionItem` rows on `RemoteWs` (zero IM `ThreadKey` leakage).

- [ ] **Step 1: Write failing integration tests in `domains/daemon/tests/integration/{remote_security.rs,daemon_sessions.rs}`**

1. `/v1/ws` `session/list` returns both the 6 legacy `RpcSessionDescriptor` fields (`sessionId`, `name`, `cwd`, `workspacePreset`, `isIdle`, `updatedAtMs`) and `Pie`'s extended `MuxSessionSummary` fields (`title`, `firstUserMessage`, `isRunning`, `activeSubscribers`, `pendingApprovals`, `profile`), supports `workspaces`/`limit`/`includeStats`, and never exposes `ThreadKey` or `sessionJsonlPath` when `profile: "background"` is requested over `/v1/ws`.
2. `/v1/ws` `session/search`, `session/getSummary`, and `session/delete` enforce `SessionRead` vs `SessionWrite` scopes and `allowed_roots` confinement, returning structured `data.details.daemonError` on daemon errors matching `daemon.sock`.

- [ ] **Step 2: Run targeted daemon tests to verify failure**

Run: `cargo test -p pi-daemon --test integration`
Expected: FAIL (`/v1/ws` returns `-32601 MethodNotFound` on `session/search` / `session/getSummary` and omits extended `session/list` fields).

- [ ] **Step 3: Implement `ChannelPlugin` hooks in `pi-plugin-feishu`, split `cli_host/{daemon,ops}.rs` (< 1,200 LOC per file), and extract `DaemonJsonRpcMux` shared by `ipc/server.rs` and `remote/ws.rs`**

Verify via `wc -l` that `cli_host/daemon.rs`, `cli_host/ops.rs`, `ipc/server.rs`, and `remote/ws.rs` are all cleanly decomposed with ~700 LOC of duplicated mux code eliminated.

- [ ] **Step 4: Run targeted tests (`pi-channel-sdk`, `pi-plugin-feishu`, `pi-daemon`, `pi-cli-integration-tests`) and Clippy**

Run: `cargo test -p pi-channel-sdk -p pi-plugin-feishu -p pi-daemon && cargo test -p pi-cli-integration-tests && cargo clippy -p pi-channel-sdk -p pi-plugin-feishu -p pi-daemon -p pi-cli-integration-tests --all-targets -- -D warnings`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add domains/daemon
git commit -m "refactor(daemon): share DaemonJsonRpcMux across IPC and WS, decouple Feishu via ChannelPlugin, and split cli_host"
```

---

### Task 6: Repeat-Run `TECH_DEBT_AUDIT.md` Closure & Merge-to-`main` Final Exit Gates

**Files:**
- Modify: `TECH_DEBT_AUDIT.md`

**Interfaces:**
- Produces:
  - Updated `TECH_DEBT_AUDIT.md` following the `tech-debt-audit` Repeat-Runs protocol (`F001`–`F030` verified in code at current `HEAD` and moved to the `Resolved` table with resolution date `2026-12-30`; `Open Questions` updated with the implemented decisions).

- [ ] **Step 1: Verify every finding `F001`–`F030` against current source code, file sizes, `cargo deny`, doc links, and desensitization**

Run:
1. `cargo deny --locked check advisories bans licenses sources`
2. `python3 scripts/check-doc-links.py`
3. `wc -l domains/coding/src/mux/*.rs plugins/features/pi-plugin-subagents/src/runtime/*.rs crates/pi-tui-runtime/src/model/*.rs crates/pi-agent/src/tool_scheduler/*.rs domains/daemon/src/cli_host/*.rs` (verify zero >3k-LOC monoliths remain)
4. `! cargo tree | grep -E "chrono-tz|croner|\bfs2\b"`

- [ ] **Step 2: Update `TECH_DEBT_AUDIT.md` moving verified `F001`–`F030` to `Resolved` (`2026-12-30`)**

Ensure zero local machine absolute home paths, usernames, or private domains appear anywhere in `TECH_DEBT_AUDIT.md`, `docs/superpowers/`, or tracked files.

- [ ] **Step 3: Run merge-to-`main` exit gates (`RULE[user_global]` & `AGENTS.md`)**

Run:
- `cargo fmt --all -- --check`
- `cargo test --workspace --no-fail-fast`
- `npm --prefix packages/pi run check && npm --prefix packages/pi test`
- `node .gitnexus/run.cjs detect-changes --scope compare --base-ref main --repo .`
- `git diff --check`

Expected: All gates PASS with 0 failures.

- [ ] **Step 4: Commit audit closure**

```bash
git add TECH_DEBT_AUDIT.md
git commit -m "docs(audit): mark F001-F030 resolved after completing Option B tech-debt overhaul"
```
