# Guest Facade (Zero-Private Sandbox + One-Way Owner Escalation) & Signal Model Override Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Support opt-in per-group non-Owner `@Bot` responses through a physically isolated, ephemeral zero-private Guest sandbox (`isolation: "guest"`) with one-way `escalate_to_owner` handoff (optional `escalateToRule` into Owner DM triage or 0-Token DM escalation card), plus optional per-rule `ceiling.model` override in `signals.json`.

**Architecture:** Extend `SignalMatch` (`guest_mention_bot`), `SignalCeiling` / `SignalCeilingOverlay` / `SignalExecutionPolicy` (`isolation: SignalIsolation`, `model: Option<String>`, `escalate_to_rule: Option<String>`) in `pi-daemon-kernel` with strict fail-fast validation and zero ABI/SQLite schema bumps. Add dedicated `SignalRouter::route_guest_bot_mention` and `SignalRouter::dispatch_escalated_rule` methods, wire non-Owner group `@Bot` fallback in `NotifyingInboxSink`, enrich `@Bot` group sender display names in `pi-plugin-feishu`, and host Guest wakes on a stripped ephemeral `guest_manager` + `GuestSessionPlugin` in `pi-daemon`.

**Tech Stack:** Rust (`pi-daemon-kernel`, `pi-daemon`, `pi-plugin-feishu`, `pi-cli`), Serde JSON, Tokio, Axum mock HTTP servers, Cargo test & Clippy.

**Spec:** [2026-12-14-guest-facade-and-signal-model-design.md](../specs/2026-12-14-guest-facade-and-signal-model-design.md)

## Global Constraints

- Zero ABI or SQLite migrations: `NATIVE_PLUGIN_ABI_VERSION == 45`, `CHANNEL_PLUGIN_ABI_VERSION == 5`, SQLite `SCHEMA_VERSION == 5`.
- Preserve `AGENTS.md` and `crates/pi/tests/dependency_graph.rs` inward boundaries (`pi-daemon-kernel` has zero `pi-coding`/`pi-plugin-feishu` deps; `pi-plugin-feishu` production deps depend only on `pi-plugin` + HTTP/WS crates).
- All new serde fields on `SignalMatch`, `SignalCeiling`, `SignalCeilingOverlay`, and `SignalExecutionPolicy` MUST use `#[serde(default, ...)]` so legacy SQLite `signal_policy_json` payloads deserialize cleanly.
- Guest sessions MUST NEVER receive `USER.md`, `SOUL.md`, `instructions.md`, Wiki `index.md`, `inbox-notes/`, 48h Outbox ledger, local filesystem/shell/MCP/skill tools, or write `.jsonl` files into `daemon/sessions/`.
- External `ObservedSignal` payloads MUST NEVER be able to spoof `guestMentionBot: true`; only `NotifyingInboxSink` after verifying `NotOwner` on a group `InboundKind::Prompt` invokes `SignalRouter::route_guest_bot_mention`.

## Review Focus

1. **Legacy `SignalExecutionPolicy` JSON backward compatibility:** Persisted v5 rows lacking `isolation`, `model`, and `escalateToRule` deserialize cleanly with `SignalIsolation::Standard`, `model: None`, `escalate_to_rule: None` (pinned in Task 1).
2. **Non-spoofable Guest routing & P2P / Owner / Pairing isolation:** Owner `@Bot` in a Guest-enabled group still enters interactive Owner session; non-Owner `@Bot` in unconfigured groups and P2P strangers remain silently dropped; 6-digit pairing codes continue to pair; external `ObservedSignal` cannot trigger `guestMentionBot: true` rules even in `MidRunPromptMode::Steer` (pinned in Task 2).
3. **Zero-private Guest sandbox airtightness (system prompt, tool schema, tool_call guard, zero `.jsonl`):** Prompt-injected colleague `@Bot` turn receives zero `USER.md`/`SOUL.md`/`instructions.md`/Wiki/Outbox strings in LLM request, exposes only `channel_thread_context` + `escalate_to_owner` in tool schemas, hard-blocks any forced `read`/`bash` tool call, and writes zero `.jsonl` files under `daemon/sessions/` (pinned in Task 3).
4. **One-way `escalate_to_owner` handoff, anti-recursion, rate-limiting & fallback:** Guest `escalate_to_owner` runs at most once per turn, never returns private Owner data to Guest, routes to `escalateToRule` (`OwnerDm` standard wake) when configured and eligible, and falls back cleanly to a 0-Token `OwnerDm` escalation card when unconfigured or when the target rule is paused/cooled-down/capped (pinned in Task 3).
5. **Pre-edit GitNexus CRITICAL struct-literal blast radius & `ceiling.model` validation:** `SignalCeiling` (138 impacted), `SignalExecutionPolicy` (103 impacted), and `SignalMatch` (103 impacted) carry CRITICAL/HIGH impact; update every struct literal cleanly and verify `ceiling.model` switches models and gracefully falls back if unknown (pinned in Tasks 1, 3, and 4).

---

### Task 1: `signals.json` Schema, `SignalIsolation`, `guestMentionBot`, `escalateToRule`, `model` & Fail-Fast Validation

**Files:**
- Modify: `domains/daemon/kernel/src/signals/policy.rs`
- Modify: `domains/daemon/kernel/src/signals/config.rs`
- Modify: `domains/daemon/kernel/src/signals/mod.rs`
- Modify: `domains/daemon/kernel/src/lib.rs`
- Update struct literals: `domains/daemon/kernel/src/permissions/tests.rs`, `domains/daemon/src/host/tests.rs`
- Test: `domains/daemon/kernel/src/signals/tests.rs`

**Interfaces:**
- Produces:
  - `pub enum SignalIsolation { #[default] Standard, Guest }` in `signals/policy.rs` (re-exported from `signals` and `pi_daemon_kernel`)
  - `SignalMatch.guest_mention_bot: bool` (`#[serde(default, skip_serializing_if = "std::ops::Not::not")]`)
  - `SignalCeiling.{isolation, model, escalate_to_rule}` and matching `SignalCeilingOverlay` / `SignalExecutionPolicy` fields
  - `SignalRule::matches_envelope(&self, envelope: &InboundEnvelope, is_guest_bot_mention: bool) -> bool`
  - `SignalConfig::find_first_matching_rule_with_origin(&self, envelope: &InboundEnvelope, is_guest_bot_mention: bool) -> Option<&SignalRule>`
  - `SignalConfig::test_rule_with_origin(...)` (keeping `test_rule` backward compatible)
  - `SignalRule::extract_coalesce_key` defaulting to per-thread bucket for `SignalIsolation::Guest`

- [ ] **Step 1: Write failing tests in `domains/daemon/kernel/src/signals/tests.rs`**
  - `guest_facade_rule_parses_validates_preset_model_and_isolates_coalesce_key_per_thread`
  - `guest_facade_and_model_validation_fails_fast_on_unsafe_combinations` (rejects: Guest + non-`plan`, Guest + non-`none` workspaceAccess, Guest + `workspace`, Guest + `allowReadOnly`, Guest + `dispatch: forward`, Guest + `playbook.skill`, `guestMentionBot: true` without `isolation: guest`, `guestMentionBot: true` + `senderKind: botOnly`, `escalateToRule` on non-Guest, `escalateToRule` targeting self / missing / disabled / Guest / `SourceThread` / `Forward` rule, invalid `ceiling.model` without `/` or empty side or whitespace)
  - `legacy_signal_execution_policy_json_without_guest_or_model_fields_deserializes_defaults` (Review Focus #1)

- [ ] **Step 2: Run targeted tests to verify RED**
  - Run: `cargo test -p pi-daemon-kernel guest_facade`

- [ ] **Step 3: Implement schema fields, cross-rule validation, preset merging, and origin-aware matching**
  - Add `SignalIsolation`, `guest_mention_bot`, `model`, `escalate_to_rule`, validation helpers, and update struct literals.

- [ ] **Step 4: Run `pi-daemon-kernel` signals tests to verify GREEN**
  - Run: `cargo test -p pi-daemon-kernel signals::`

- [ ] **Step 5: Commit Task 1**
  - Commit: `feat(daemon-kernel): add guest isolation, guestMentionBot, escalateToRule, and rule model to signals.json`

---

### Task 2: Non-Spoofable Guest Routing (`SignalRouter`, `NotifyingInboxSink`) & Feishu `@Bot` Sender Name Enrichment

**Files:**
- Modify: `domains/daemon/kernel/src/signals/router.rs`
- Modify: `domains/daemon/kernel/src/runtime/mod.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`
- Test: `domains/daemon/kernel/src/signals/tests.rs`, `domains/daemon/kernel/src/runtime/tests.rs`, `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`

**Interfaces:**
- Produces:
  - `SignalRouter::route_guest_bot_mention(&self, envelope: InboundEnvelope, now_ms: i64) -> Result<SignalRouteOutcome, DaemonError>`
  - `SignalRouter::dispatch_escalated_rule(&self, target_rule_id: &str, envelope: InboundEnvelope, now_ms: i64) -> Result<SignalRouteOutcome, DaemonError>`
  - `NotifyingInboxSink::admit_with_now_ms` routing non-Owner group `Prompt` (including under `MidRunPromptMode::Steer`, excluding 6-digit pairing codes) into `route_guest_bot_mention`

- [ ] **Step 1: Write failing tests for Guest routing, spoofing defense, steer-mode parity, escalation dispatch, and Feishu `@Bot` display name**
  - In `domains/daemon/kernel/src/signals/tests.rs`: `guest_bot_mention_route_is_non_spoofable_and_dispatch_escalated_rule_respects_target_limits`
  - In `domains/daemon/kernel/src/runtime/tests.rs`: `non_owner_group_prompt_routes_to_guest_rule_while_owner_p2p_and_pairing_stay_isolated` (covers both `Batch` and `Steer` modes; Review Focus #2)
  - In `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`: verify `watch_group` `@Bot` human prompt populates `sender.display_name` from `ChatMemberNameCache` within timeout budget.

- [ ] **Step 2: Run targeted tests to verify RED**

- [ ] **Step 3: Implement `route_guest_bot_mention`, `dispatch_escalated_rule`, `NotifyingInboxSink` fallback, and Feishu `@Bot` name lookup**

- [ ] **Step 4: Run targeted tests to verify GREEN**
  - Run: `cargo test -p pi-daemon-kernel signals:: && cargo test -p pi-daemon-kernel runtime:: && cargo test -p pi-plugin-feishu inbound::`

- [ ] **Step 5: Commit Task 2**
  - Commit: `feat(daemon,feishu): wire non-owner group @bot guest routing and sender display names`

---

### Task 3: Zero-Private Ephemeral Guest Sandbox, One-Way `escalate_to_owner` Tool, and `ceiling.model` Runtime Enforcement

**Files:**
- Create: `domains/daemon/src/host/guest_sandbox.rs`
- Modify: `domains/daemon/src/host/mod.rs`
- Modify: `domains/daemon/src/host/host_impl.rs`
- Modify: `domains/daemon/src/host/wakeup_prompt.rs`
- Modify: `apps/pi-cli/src/commands/daemon_signals.rs`
- Test: `domains/daemon/tests/daemon_signals.rs`, `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`, `apps/pi-cli/src/commands/daemon_signals.rs`

**Interfaces:**
- Produces:
  - `GuestSessionPlugin` + `EscalateToOwnerTool` in `domains/daemon/src/host/guest_sandbox.rs`
  - `DaemonSessionRunner::guest_manager: MultiSessionManager` (stripped `Config`: zero extensions/MCP/skills/workspace/features, `CreateSessionOptions::ephemeral()`)
  - `apply_signal_model_override` helper applying `SignalExecutionPolicy.model` on both Guest and Standard signal sessions
  - CLI `--guest-mention-bot` flag on `pi daemon signals test` and display of `isolation` / `model` / `escalateToRule` in `signals test` & `signals list`

- [ ] **Step 1: Write failing E2E and CLI tests**
  - In `domains/daemon/tests/daemon_signals.rs`:
    - `guest_sandbox_blocks_private_context_and_local_tools_writes_zero_jsonl_and_escalates_one_way_e2e` (Review Focus #3 & #4: verifies zero `USER.md`/`SOUL.md`/`instructions.md`/Wiki sentinel leaks in LLM request, tool list strictly `[channel_thread_context, escalate_to_owner]`, forced `read`/`bash` hard-blocked, zero `.jsonl` files created for Guest session, `escalate_to_owner` triggers `escalateToRule` -> `OwnerDm` triage AND deduplicates 2nd call in same turn, fallback to 0-Token `OwnerDm` card when target rule is paused/unconfigured, and `ceiling.model` sends configured model ID to provider!)
  - In `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`:
    - `feishu_watch_group_guest_mention_replies_in_group_and_escalates_privately_to_owner_dm_e2e` (verifies colleague `@Bot` replies directly in group thread with resolved sender display name while Owner `@Bot` still uses interactive session and `escalate_to_owner` delivers private card/triage to Owner DM!)
  - In `apps/pi-cli/src/commands/daemon_signals.rs`:
    - unit test covering `--guest-mention-bot`, `isolation: guest`, `model`, and `escalateToRule` formatting.

- [ ] **Step 2: Run targeted tests to verify RED**

- [ ] **Step 3: Implement `guest_sandbox.rs`, wire `guest_manager` + `ceiling.model` in `host/mod.rs` & `host_impl.rs`, and update `daemon_signals.rs`**

- [ ] **Step 4: Run targeted suites to verify GREEN**
  - Run: `cargo test -p pi-daemon --test daemon_signals && cargo test -p pi-plugin-feishu --test feishu_mock_e2e && cargo test -p pi-cli daemon_signals`

- [ ] **Step 5: Commit Task 3**
  - Commit: `feat(daemon,cli): add zero-private ephemeral guest sandbox, escalate_to_owner, and signal model override`

---

### Task 4: Docs Sync, Full Affected-Package Verification & Final Whole-Branch Review

**Files:**
- Modify: `docs/architecture.md`
- Modify: `apps/pi-cli/README.md`

- [ ] **Step 1: Update `docs/architecture.md` and `apps/pi-cli/README.md`**
  - Document `isolation: "guest"`, `guestMentionBot: true`, zero-private ephemeral Guest sandbox, `escalate_to_owner` (`escalateToRule` + 0-Token fallback), and `ceiling.model`.

- [ ] **Step 2: Run full affected-package verification, clippy, fmt, dependency_graph, and GitNexus change analysis**
  ```bash
  cargo test -p pi --test dependency_graph
  cargo test -p pi-daemon-kernel -p pi-daemon -p pi-plugin-feishu
  cargo test -p pi-cli daemon_signals
  cargo clippy -p pi-daemon-kernel -p pi-daemon -p pi-plugin-feishu -p pi-cli --all-targets -- -D warnings
  cargo fmt --all -- --check
  git diff --check main
  ```

- [ ] **Step 3: Commit docs**
  - Commit: `docs(daemon,feishu): document guest facade sandbox, owner escalation, and signal model override`

- [ ] **Step 4: Fresh whole-branch code review (`pro`), fix pass, merge & live cutover on user approval**
  - After merge & local release install, configure `yanggu-guest-chat` + `~/.pi/agent/daemon/home/playbooks/guest-persona.md` and fast `ceiling.model` in `~/.pi/agent/signals.json`, reload/restart `io.pi-rs.daemon`, and verify `pi daemon doctor --online`.
