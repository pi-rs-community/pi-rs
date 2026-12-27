# Opt-in Safe Replay — Tranche C2 (Provider Deferred Redemption) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Enable asynchronous background LLM request polling, crash-safe `DeferredHandle` redemption without duplicate requests or double-billing, remote `cancel_deferred` on abort/abandon, and production OpenAI Responses API Background Mode (`"background": true, "store": true`) support.

**Architecture:** Extend `pi-plugin::Provider` with default `supports_deferred`, `fetch_deferred`, and `cancel_deferred` methods (delegated through `pi-provider-catalog` / `pi-plugin-models` with fresh request-time auth resolution) and add `HttpTransport::get` in `pi-provider`. Teach `AgentSession` to persist `StopReason::Deferred` placeholder entries, poll until terminal settlement (both live and from `PendingRecoveryPhase::DeferredPoll` in `resume_interrupted`), cancel handles on `abort()` / `abandon_interrupted()`, and implement wire support in `ScriptedProvider` and `pi-plugin-openai` (`responses.rs`).

**Tech Stack:** Rust 2024 (`pi-plugin`, `pi-provider`, `pi-test-support`, `pi-provider-catalog`, `pi-plugin-models`, `pi-plugin-openai`, `pi-session`), Reqwest, SSE / JSON codecs, Tokio.

**Spec:** [2026-12-14-opt-in-safe-replay-design.md](../specs/2026-12-14-opt-in-safe-replay-design.md) (§5.2, §7 Tranche C2; requires Tranche C1 merged)

## Global Constraints

- Prerequisite: Tranche C1 (`2026-12-14-opt-in-safe-replay-c1-core.md`) interfaces (`PendingRecoveryPhase::DeferredPoll`, `AgentSession::{resume_interrupted, abandon_interrupted}`) must be present.
- Keep `NATIVE_PLUGIN_ABI_VERSION == 45`; all new `Provider` trait methods MUST carry default implementations.
- **Zero credential persistence in `DeferredHandle`:** API keys, OAuth tokens, and `!command` headers MUST be resolved fresh at each `fetch_deferred` / `cancel_deferred` call; `DeferredHandle.data` must never store secrets.
- **Zero double-billing:** Placeholder `StopReason::Deferred` entries carry zero `Usage`; only the settled terminal `AssistantMessage` contributes `Usage` to `SessionStats` and `BudgetService`.
- Run GitNexus `impact` before editing existing symbols and `detect-changes` before every commit (`AGENTS.md`).

## Review Focus

1. **Cross-restart redemption with zero duplicate `POST` and single billing:** Crashing after `StopReason::Deferred` is persisted and calling `resume_interrupted()` leaves `Provider::stream` call count at `1`, polls `fetch_deferred` to completion, and records `Usage` exactly once in `SessionStats` (pinned in Task 2).
2. **Expired `DeferredHandle.expires_at` fast failure:** Resuming or polling a handle whose `expires_at <= now_ms()` settles immediately with an error `AssistantMessage` and `0` network poll calls (pinned in Task 2).
3. **Remote cancellation on live `abort()` and `abandon_interrupted()`:** Aborting an active deferred poll or sending a new prompt that triggers `abandon_interrupted()` invokes `Provider::cancel_deferred` once with bounded timeout without blocking local session closure if the network is unreachable (pinned in Task 2).
4. **Fresh OAuth / `!command` credential resolution through catalog wrappers:** `models.json` custom `openai-responses` routes resolve fresh `!command` / env headers on `fetch_deferred` and `cancel_deferred` rather than caching or dropping auth (pinned in Task 1 and Task 3).
5. **OpenAI Responses `background: true` wire fidelity (reasoning + tool calls):** `POST /v1/responses` forces `"store": true` alongside `"background": true`, maps `queued` / `in_progress` to `StopReason::Deferred`, and `GET /v1/responses/{id}` reconstructs reasoning signatures, text, `function_call` tool calls, and `usage` identically to streaming Responses (pinned in Task 3).

---

### Task 1: `Provider` Deferred Trait Contract, `HttpTransport::get`, Catalog Delegation, and `ScriptedProvider` Harness

**Files:**
- Modify: `crates/pi-plugin/src/provider.rs`
- Modify: `crates/pi-provider/src/transport.rs`
- Modify: `plugins/providers/pi-provider-catalog/src/lib.rs`
- Modify: `plugins/providers/pi-plugin-models/src/provider.rs`
- Modify: `crates/pi-test-support/src/lib.rs`
- Test: `crates/pi-provider/src/transport.rs`, `plugins/providers/pi-plugin-models/src/provider.rs`

**Interfaces:**
- Produces:
  - `ProviderRequest.deferred: bool` (default `false`)
  - `Provider::supports_deferred(&self) -> bool` (default `false`)
  - `Provider::fetch_deferred(&self, model: &ModelSpec, handle: &DeferredHandle, headers: BTreeMap<String, String>, context: ProviderCallContext, signal: AbortSignal) -> Result<ProviderStream, ProviderError>`
  - `Provider::cancel_deferred(&self, model: &ModelSpec, handle: &DeferredHandle, headers: BTreeMap<String, String>, context: ProviderCallContext, signal: AbortSignal) -> Result<(), ProviderError>`
  - `HttpTransport::get(&self, url: &str, headers: &BTreeMap<String, String>, signal: AbortSignal) -> Result<HttpResponse, TransportError>` + `pi_provider::get_with_provider_hooks(...)`
  - `ScriptedProvider` deferred step builders (`ScriptedStep::Deferred` + `deferred_fetch_count()` + `cancelled_deferred_handles()`)

- [ ] **Step 1: Run GitNexus impact analysis on `ProviderRequest`, `Provider`, and `HttpTransport`**
  - Run: `node .gitnexus/run.cjs impact "HttpTransport" --direction upstream --repo .` and `node .gitnexus/run.cjs impact "ProviderRequest" --direction upstream --repo .`

- [ ] **Step 2: Write failing tests for `get_with_provider_hooks`, `ScriptedProvider` deferred steps, and `pi-plugin-models` fresh credential delegation**
  - In `crates/pi-provider/src/transport.rs`: `get_with_provider_hooks_applies_header_mutations_and_response_observers`.
  - In `plugins/providers/pi-plugin-models`: `routed_provider_delegates_fetch_and_cancel_deferred_with_fresh_command_credentials` (Review Focus #4).

- [ ] **Step 3: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-provider get_with_provider_hooks && cargo test -p pi-plugin-models deferred`

- [ ] **Step 4: Implement `Provider` defaults, `HttpTransport::get` on `ReqwestTransport` & test mocks, catalog/models delegation, and `ScriptedProvider` deferred steps**

- [ ] **Step 5: Verify GREEN and commit**
  - Run: `cargo test -p pi-plugin -p pi-provider -p pi-test-support -p pi-provider-catalog -p pi-plugin-models`
  - Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
  - Commit: `feat(plugin,provider): add deferred response contract, HttpTransport::get, and ScriptedProvider support`

---

### Task 2: `AgentSession` Live & Resumed `DeferredHandle` Polling, Expiry, Retry, and Remote Cancellation

**Files:**
- Modify: `crates/pi-runtime/src/lib.rs`
- Modify: `crates/pi-session/src/runtime/run.rs`
- Modify: `crates/pi-session/src/runtime/recovery.rs`
- Test: `crates/pi-session/src/runtime/tests.rs`

**Interfaces:**
- Consumes: Task 1 `Provider::{fetch_deferred, cancel_deferred}` and Tranche C1 `PendingRecoveryPhase::DeferredPoll`
- Produces:
  - `PiRuntime::fetch_deferred(...)` and `PiRuntime::cancel_deferred(...)`
  - `AgentSession::poll_deferred_until_settled(...)` (clamped `[500ms, 30_000ms]` backoff, `expires_at` check, `AutoRetrySettings` transient retry, abort -> `cancel_deferred`, single-usage accounting)

- [ ] **Step 1: Write failing `pi-session` tests for live polling, crash-restart redemption, tool-call continuation after deferred completion, expiry, and abort/abandon cancellation**
  - `deferred_response_polls_to_completion_and_continues_into_tool_calls_with_single_usage_charge` (Review Focus #1)
  - `crashed_deferred_operation_redeems_existing_handle_on_resume_without_second_stream_request` (Review Focus #1)
  - `expired_deferred_handle_fails_fast_without_network_polling` (Review Focus #2)
  - `abort_and_abandon_interrupted_invoke_cancel_deferred_best_effort` (Review Focus #3)

- [ ] **Step 2: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-session deferred`

- [ ] **Step 3: Implement `PiRuntime` deferred dispatch and `AgentSession` live + `resume_interrupted` / `abandon_interrupted` polling & cancellation**
  - Persist initial `StopReason::Deferred` entry under `StepAttempt.result_entry_id` with zero `Usage`; append terminal `AssistantMessage` under a fresh entry ID when `fetch_deferred` settles so `own_entries.last()` transitions cleanly out of `Deferred`.

- [ ] **Step 4: Verify GREEN and commit**
  - Run: `cargo test -p pi-runtime -p pi-session`
  - Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
  - Commit: `feat(session,runtime): orchestrate live and resumed DeferredHandle polling and cancellation`

---

### Task 3: OpenAI Responses API Background Mode (`POST /v1/responses` + `GET /responses/{id}` + `POST /cancel`)

**Files:**
- Modify: `plugins/providers/pi-plugin-openai/src/responses.rs`
- Modify: `plugins/providers/pi-plugin-openai/src/responses/state.rs`
- Test: `plugins/providers/pi-plugin-openai/tests/responses_requests.rs`

**Interfaces:**
- Consumes: `Provider::{supports_deferred, fetch_deferred, cancel_deferred}`, `pi_provider::get_with_provider_hooks`
- Produces:
  - `OpenAiResponsesProvider` Background Mode support (`request.deferred` or `sampling_params["background"] == true` -> `"background": true, "store": true`, `queued`/`in_progress` -> `StopReason::Deferred`, `GET {base_url}/responses/{id}` status/output parser, `POST {base_url}/responses/{id}/cancel`)

- [ ] **Step 1: Write failing wire-protocol tests in `plugins/providers/pi-plugin-openai/tests/responses_requests.rs`**
  - `background_mode_injects_store_true_emits_deferred_handle_polls_get_until_completed_with_tool_calls_and_reasoning` (Review Focus #5)
  - `cancel_deferred_posts_to_response_cancel_endpoint_with_url_encoded_handle_id`

- [ ] **Step 2: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-plugin-openai --test responses_requests background_mode`

- [ ] **Step 3: Implement Background Mode request shaping, `fetch_deferred` JSON response projection, and `cancel_deferred` in `responses.rs`**
  - Reuse `responses` output item parsers so text, encrypted/signed reasoning items, `function_call` items, and token usage match streaming Responses 1:1.

- [ ] **Step 4: Run full C2 verification gates and commit**
  - Run:
    ```bash
    cargo test -p pi-plugin -p pi-provider -p pi-plugin-openai -p pi-plugin-models -p pi-provider-catalog -p pi-runtime -p pi-session
    cargo clippy -p pi-plugin -p pi-provider -p pi-plugin-openai -p pi-plugin-models -p pi-provider-catalog -p pi-runtime -p pi-session --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check
    node .gitnexus/run.cjs detect-changes --scope all --repo .
    ```
  - Commit: `feat(openai): support Responses API background mode deferred polling and cancellation`
