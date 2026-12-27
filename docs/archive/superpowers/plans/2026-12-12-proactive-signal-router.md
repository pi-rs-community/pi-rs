# `pi-daemon` 通用主动信号路由与无人值守值守闭环 Implementation Plan (Project B / Phase 3B)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver a vendor-neutral orthogonal `SignalRouter` (`Match × Dispatch(forward|wake) × Hard Permission Ceiling × Composable Playbook`), Feishu pure-WebSocket passive watch-group ingestion (`im:message.group_msg` + `im:message.group_msg.include_bot:read`) with bot identity & `interactive` card extraction, `POST /v1/signals/{source}` webhook ingress, isolated signal sessions with atomic Owner DM quote-reply Transfer & Detach, and CLI + `/panel` rule management.

**Architecture:** Bump `CHANNEL_PLUGIN_ABI_VERSION` from `4` to `5` (`crates/pi-plugin`) with `InboundKind::ObservedSignal` and add Bearer-authenticated `POST /v1/signals/{source}` alongside backward-compatible `POST /v1/inbox/{source}` (`domains/daemon/kernel`). Bump SQLite `SCHEMA_VERSION` from `4` to `5` with `signal_rule_state`, `signal_card_handoffs`, and persisted `signal_policy_json` / `output_target_json` on `inbox_events` and `pending_approvals`. Implement orthogonal `SignalRule` loading/routing, fail-closed `UnattendedPolicy` signal ceilings (ignoring global `permissions.allow`, hard-denying non-worktree writes even under `AcceptEdits`, keeping `index.md`/`notes/**` read-only, suppressing `ApproveForSession`), playbook/anti-injection assembly, and DM Transfer & Detach across `domains/daemon/kernel` and `domains/daemon`. Extend `pi-plugin-feishu` with pure-WS `watch_groups`, `open_id`/`app_id`/`user_id` deserialization, fail-closed self-loop checks, and shared `interactive` card extraction, then expose `pi daemon signals` CLI, automatic `watch_groups` sync, and `/panel` `[📡 值守规则]` view.

**Tech Stack:** Rust (edition 2024), Tokio, Rusqlite (bundled WAL), Axum, Regex (`1.13.1`, linear-time NFA), Clap, Serde / Serde JSON, Feishu Open Platform WS (`im.message.receive_v1`) & Card Schema 2.0.

**Spec:** [docs/superpowers/specs/2026-12-12-proactive-signal-router-design.md](../specs/2026-12-12-proactive-signal-router-design.md)

## Global Constraints

- **Dependency boundaries (`AGENTS.md` + `crates/pi/tests/dependency_graph.rs`)**: `crates/pi-plugin` stays 100% vendor/network-neutral; `domains/daemon/kernel/src/signals/` MUST NOT depend on `pi-coding` or `pi-plugin-feishu`; `domains/daemon/plugins/channels/pi-plugin-feishu` production `[dependencies]` MUST remain strictly free of `pi-daemon`, `pi-daemon-kernel`, and `pi-coding`; zero company/vendor APIs (Pulse/CI/CodeReview/Deploy) hardcoded anywhere in `pi-rs`.
- **ABI & schema versions**: Bump `CHANNEL_PLUGIN_ABI_VERSION` from `4` to `5` (keep `NATIVE_PLUGIN_ABI_VERSION = 45` unchanged). Bump SQLite `SCHEMA_VERSION` from `4` to `5` with idempotent migration from v4. Keep `crates/pi-core`, `crates/pi-agent`, `crates/pi-session`, `domains/coding`, and Pi v4 `.jsonl` unchanged.
- **Pure WebSocket push (zero polling)**: Feishu watch-group ingestion uses `im:message.group_msg` + `im:message.group_msg.include_bot:read` over the existing WS long connection with zero REST polling loops; custom webhook bots that do not push `im.message.receive_v1` route via `POST /v1/signals/{source}`.
- **Fail-closed security ceilings**: On all signal wakes (`signal_policy.is_some()`): (a) ignore global `settings.json` `permissions.allow`; (b) hard-deny all non-home mutating file tools whenever `!in_isolated_worktree` (including under `AcceptEdits`); (c) keep `<agent_dir>/daemon/home/{index.md, notes/**}` read-only (suppress Step 4b write exemption; only read + `checkpoint_save`); (d) protect `<agent_dir>/signals.json` and `<agent_dir>/daemon/home/playbooks/**` in `home_guard` and outbound attachment fence; (e) lock `channel_thread_context` to `source_thread`; (f) route signal approval cards exclusively to Owner DM, disable/reject `ApprovalAction::ApproveForSession`, and re-hydrate `SignalExecutionPolicy` + resolved `OutboxTarget` across approval suspension/resume (including eviction and restart).
- **1:1 `ThreadKey <-> session` invariant**: Never eagerly create duplicate `PersistedThreadBinding`s pointing to the same `session_id`; record lightweight `signal_card_handoffs` on DM card delivery and atomically **Transfer & Detach** on Owner DM quote-reply while rotating `coalesce_bucket_id`.
- **Config security**: `<agent_dir>/signals.json` (`<= 1 MiB`) and `<agent_dir>/daemon/home/playbooks/*.md` (`<= 16 KiB`) enforce non-symlink regular files, Unix `0600` (`0700` for `playbooks/`), `O_NOFOLLOW`, and atomic rollback on `pi daemon reload` errors.

## Review Focus

1. **Signal approval resumed after `idle_ttl` eviction or daemon restart**: Resuming `ApprovalDecision` for a signal wake must re-hydrate `SignalExecutionPolicy` and resolved `OutboxTarget` from `pending_approvals`, keep `is_background_wake = true` and the rule ceiling active (honoring only that single minted `ApprovalGrant`), reject `ApproveForSession`, and never route replies to the virtual `"signal"` channel. *(Pinned in Task 3 & Task 4)*
2. **Global `permissions.allow`, `AcceptEdits` outside worktree, and `index.md`/`notes/**` poisoning on signal wakes**: Even with `settings.json` `permissions.allow: ["Write", "Edit", "Bash(*)"]` or `AcceptEdits`, signal wakes with `!in_isolated_worktree` must hard-deny all non-home file writes and keep `index.md`/`notes/**` read-only, while `Plan` + `readOnly` explicitly allows `workspace_enter(read_only)`. *(Pinned in Task 3 & Task 4)*
3. **Concurrent DM quote-reply takeover vs in-flight signal run and 24h `coalesce_key` reuse**: Owner DM quote-reply must serialize with any active run on the old `signal:...` thread via `thread_turn_gate`, atomically transfer `.thread.json`/`.workspace.json`/cache/worktree (leaving zero duplicate `session_id`s in `collect_known_sessions`), and rotate `coalesce_bucket_id` so subsequent group alerts open a fresh isolated session. *(Pinned in Task 4)*
4. **Feishu `sender_type == "app"` without `open_id` vs unidentifiable self-loop risk**: Third-party bot cards carrying only `app_id` must extract cleanly and match `match.senderIds`, while `sender.app_id == options.app_id`, `sender.open_id == cached_bot_open_id`, or `sender_type == "app"` with no identifiable ID must fail-closed drop. *(Pinned in Task 5)*
5. **Atomic `pi daemon reload` rollback & webhook isolation**: Broken `signals.json` (`0644`, symlink, invalid regex, or empty-match `wake` without `allowMatchAll`) must fail reload atomically while preserving the previous `SignalConfig` and `FeishuOptions.watch_groups`; `POST /v1/signals/{source}` must fail closed when unmatched or paused while `POST /v1/inbox/{source}` remains 100% backward-compatible. *(Pinned in Task 1, Task 2 & Task 6)*

## File Structure Map

- **Task 1 (`crates/pi-plugin`, `crates/pi-plugin-manager`, `domains/daemon/kernel`)**:
  - Modify: `crates/pi-plugin/src/native.rs`, `crates/pi-plugin/src/channel/types.rs`, `crates/pi-plugin/docs/native.md`, `crates/pi-plugin-manager/tests/native_fingerprint.rs`
  - Modify: `domains/daemon/kernel/src/runtime/webhook_channel.rs`, `domains/daemon/kernel/src/inbox/mod.rs`, `domains/daemon/src/host/wakeup_prompt.rs`
- **Task 2 (`domains/daemon/kernel`)**:
  - Modify: `domains/daemon/kernel/Cargo.toml`, `domains/daemon/kernel/src/storage/schema.rs`, `domains/daemon/kernel/src/storage/tests.rs`, `domains/daemon/kernel/src/inbox/mod.rs`, `domains/daemon/kernel/src/outbox/{mod.rs, dispatcher.rs}`, `domains/daemon/kernel/src/lib.rs`
  - Create: `domains/daemon/kernel/src/signals/{mod.rs, config.rs, policy.rs, state.rs, router.rs, tests.rs}`
- **Task 3 (`domains/daemon/kernel`)**:
  - Modify: `domains/daemon/kernel/src/permissions/{policy.rs, home_guard.rs, approval_types.rs, service.rs, gate_plugin.rs, tests.rs}`, `domains/daemon/kernel/src/memory/home_layout.rs`, `domains/daemon/kernel/src/outbox/tools.rs`, `domains/daemon/kernel/src/runtime/{mod.rs, tests.rs}`
- **Task 4 (`domains/daemon`)**:
  - Modify: `domains/daemon/src/host/{mod.rs, host_impl.rs, workspace_tool.rs, tool_fence.rs, wakeup_prompt.rs}`
  - Create test: `domains/daemon/tests/daemon_signals.rs`
- **Task 5 (`domains/daemon/plugins/channels/pi-plugin-feishu`)**:
  - Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/{lib.rs, thread_context.rs, inbound.rs}`
  - Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`
- **Task 6 (`domains/daemon/kernel`, `domains/daemon`, `apps/pi-cli`, docs)**:
  - Modify: `domains/daemon/kernel/src/runtime/ipc/{protocol.rs, server.rs, client.rs}`, `domains/daemon/kernel/src/runtime/mod.rs`
  - Modify: `domains/daemon/src/host/control_panel.rs`, `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`
  - Create: `apps/pi-cli/src/commands/daemon_signals.rs`
  - Modify: `apps/pi-cli/src/cli/args.rs`, `apps/pi-cli/src/commands/{mod.rs, daemon.rs, daemon_ops.rs}`, `docs/architecture.md`, `apps/pi-cli/README.md`

---

### Task 1: Channel ABI v5 (`InboundKind::ObservedSignal`) & `local-webhook` `POST /v1/signals/{source}` (`crates/pi-plugin`, `crates/pi-plugin-manager`, `domains/daemon/kernel`)

**Files:**
- Modify: `crates/pi-plugin/src/native.rs:80-98`
- Modify: `crates/pi-plugin/src/channel/types.rs:150-240,1010-1200`
- Modify: `crates/pi-plugin/docs/native.md`
- Modify: `crates/pi-plugin-manager/tests/native_fingerprint.rs:255-325`
- Modify: `domains/daemon/kernel/src/runtime/webhook_channel.rs`
- Modify (compile-clean match arms): `domains/daemon/kernel/src/inbox/mod.rs`, `domains/daemon/src/host/wakeup_prompt.rs`

**Interfaces:**
- Consumes: Channel ABI v4 (`InboundKind`, `InboundEnvelope`, `ChannelPrincipal`, `LocalWebhookChannelPlugin`).
- Produces:
  - `CHANNEL_PLUGIN_ABI_VERSION: u32 = 5` (`NATIVE_PLUGIN_ABI_VERSION` remains `45`)
  - `InboundKind::ObservedSignal { title: Option<String>, body: String, sender_is_bot: bool, sender_ids: Vec<String>, message_type: Option<String>, source_label: Option<String> }` (`reply_policy()` → `ReplyPolicy::SilentUnlessActionable`, `workspace_hint()` → `None`, `coalesce_key()` → `None`)
  - Bearer-authenticated `POST /v1/signals/{source}` route on `LocalWebhookChannelPlugin` accepting `{ "title"?, "body", "senderId"?, "senderIsBot"?, "sourceLabel"?, "dedupeKey"? }` and admitting `InboundKind::ObservedSignal { message_type: Some("webhook"), .. }` on `ThreadKey::new("local-webhook", source)` (returning `202` with `status: "dropped"` when `receipt.ignored`, while leaving `POST /v1/inbox/{source}` 100% unchanged)

- [ ] **Step 1: Write failing unit tests in `crates/pi-plugin/src/channel/types.rs`, `crates/pi-plugin-manager/tests/native_fingerprint.rs`, and `domains/daemon/kernel/src/runtime/tests.rs`**

1. In `crates/pi-plugin/src/channel/types.rs`: assert `CHANNEL_PLUGIN_ABI_VERSION == 5`, `NATIVE_PLUGIN_ABI_VERSION == 45`, `InboundKind::ObservedSignal` camelCase serde round-trip, `skip_serializing_if` omission on optional fields/empty `sender_ids`, and `reply_policy() == ReplyPolicy::SilentUnlessActionable`.
2. In `crates/pi-plugin-manager/tests/native_fingerprint.rs`: verify native `cdylib` with `channel_abi == 4` is rejected with `ChannelAbiMismatch { expected: 5, actual: 4, .. }`.
3. In `domains/daemon/kernel/src/runtime/tests.rs` *(pins Review Focus #5)*:
   - `webhook_signals_endpoint_requires_bearer_emits_observed_signal_and_keeps_legacy_inbox_unchanged`: verify unauthenticated `POST /v1/signals/ci` returns `401`, Bearer-authenticated `POST /v1/signals/ci` admits `InboundKind::ObservedSignal { message_type: Some("webhook"), .. }` (and returns `202 { "status": "dropped" }` when dropped by InboxSink), while `POST /v1/inbox/ci` with `{ "title", "body" }` still emits legacy trusted `InboundKind::Alert`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p pi-plugin --features native,channel channel_abi_v5 && cargo test -p pi-daemon-kernel webhook_signals_endpoint`
Expected: FAIL (`ObservedSignal` undefined, ABI still `4`, `/v1/signals/{source}` returns `404`).

- [ ] **Step 3: Implement ABI v5 bump, `ObservedSignal`, and `POST /v1/signals/{source}`**

- Bump `CHANNEL_PLUGIN_ABI_VERSION = 5` in `crates/pi-plugin/src/native.rs` and document ABI 5 in `crates/pi-plugin/docs/native.md`.
- Add `InboundKind::ObservedSignal` in `crates/pi-plugin/src/channel/types.rs`.
- In `domains/daemon/kernel/src/inbox/mod.rs`: drop any `InboundKind::ObservedSignal` that reaches `DurableInbox::admit` directly (`AdmitOutcome::Dropped { reason: "unrouted observed signal" }`) so unconfigured signals always fail closed.
- In `domains/daemon/kernel/src/runtime/webhook_channel.rs`: add `.route("/v1/signals/{source}", post(handle_signals_post))` sharing the constant-time Bearer auth check, rejecting empty `body`, constructing `ChannelPrincipal::new(sender_id)` with `is_verified_owner = false`, admitting `InboundKind::ObservedSignal { message_type: Some("webhook"), .. }`, and returning `202` with `status: "dropped"` when `receipt.ignored`.
- Add compile-clean `InboundKind::ObservedSignal` arm in `domains/daemon/src/host/wakeup_prompt.rs`.

- [ ] **Step 4: Run verification tests**

Run:
```bash
cargo test -p pi-plugin --all-features
cargo test -p pi-plugin-manager
cargo test -p pi-daemon-kernel webhook_signals_endpoint
cargo build -p pi-plugin-feishu --features native --example feishu-cdylib
cargo test -p pi --test dependency_graph
cargo check --workspace --tests
```
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/pi-plugin crates/pi-plugin-manager domains/daemon/kernel domains/daemon/src/host/wakeup_prompt.rs
git commit -m "feat(pi-plugin,daemon-kernel): bump Channel ABI to v5 with ObservedSignal and POST /v1/signals/{source}"
```

---

### Task 2: SQLite v5 Schema, `<agent_dir>/signals.json` Loader, Orthogonal `SignalRule` Model & `SignalRouter` Engine (`domains/daemon/kernel`)

**Files:**
- Modify: `domains/daemon/kernel/Cargo.toml` (add `regex = "1.13.1"`)
- Modify: `domains/daemon/kernel/src/storage/schema.rs` & `tests.rs`
- Modify: `domains/daemon/kernel/src/inbox/mod.rs` (`InboxClaim.signal_policy: Option<SignalExecutionPolicy>`, `enqueue_signal_wake` / `enqueue_signal_forward`)
- Modify: `domains/daemon/kernel/src/outbox/{mod.rs, dispatcher.rs}` (`source_session_id`, `signal_handoff`, post-delivery `signal_card_handoffs` recording)
- Create: `domains/daemon/kernel/src/signals/{mod.rs, config.rs, policy.rs, state.rs, router.rs, tests.rs}`
- Modify: `domains/daemon/kernel/src/lib.rs`

**Interfaces:**
- Consumes: Task 1's `InboundKind::ObservedSignal`, `DaemonStore`, `DurableInbox`, `DurableOutbox`, `PairingService`, `OwnerPermissionMode`, `PermissionRuleSet`.
- Produces:
  - `SCHEMA_VERSION: i32 = 5` (idempotent v4 → v5 adding `signal_rule_state`, `signal_card_handoffs`, `inbox_events.signal_policy_json`, `pending_approvals.signal_policy_json`, `pending_approvals.output_target_json`, `outbox_items.source_session_id`, `outbox_items.signal_handoff_json`)
  - Orthogonal config & runtime types in `domains/daemon/kernel/src/signals/`:
    - `SignalConfig`, `SignalPreset`, `SignalRule`, `SignalSource`, `SignalMatch`, `SignalSenderKind` (`BotOnly | HumanOnly | Any`), `SignalCoalesce`, `SignalDispatch` (`Forward | Wake`), `SignalWorkspaceAccess` (`None | ReadOnly | IsolatedWorktree`), `SignalOutputTarget` (`OwnerDm | SourceThread`), `SignalCeiling`, `SignalLimits`, `SignalPlaybook`
    - `SignalExecutionPolicy` (resolved rule ceiling + `rule_id`, `source_label`, `source_thread`, `dispatch`, `forward_level`, `permission_mode`, `workspace_access`, `allowed_workspace`, `extra_deny`, `extra_ask`, `reply_policy`, `output_target`, `playbook`, `coalesce_key`, `coalesce_bucket_id`)
    - `SignalRuleStatusSnapshot`, `SignalTestResult`, `SignalCardHandoff`
    - `load_signals_config(agent_dir: &Path) -> Result<Option<SignalConfig>, DaemonError>` (`0600`, non-symlink, `O_NOFOLLOW`, `<= 1 MiB`, `deny_unknown_fields`, preset shallow-merge with union `extraDeny`/`extraAsk`, precompiled `regex` `<= 10 KiB`, fail-fast empty-match `wake` without `allowMatchAll: true`)
    - `SignalConfig::feishu_watch_groups(&self, channel_id: &str) -> Vec<String>`
    - `SignalConfig::test_rule(&self, rule_id: &str, sample: &SignalTestInput) -> Result<SignalTestResult, DaemonError>`
    - `SignalRuleStore` (SQLite CRUD for `signal_rule_state` + `signal_card_handoffs`: pause/resume, cooldown & local-date `YYYY-MM-DD` `maxWakesPerDay` tracking, 24h `coalesce_bucket_id` allocation & rotation, handoff lookup & consume)
    - `SignalRouter` (hot-swappable `Arc<RwLock<SignalConfig>>` for atomic `reload`, First-Match Wins routing of `InboundKind::ObservedSignal` into 0-Token `forward` coalesced claim or isolated `wake` claim on `ThreadKey::thread("signal", rule_id, Some(coalesce_bucket_id))`)

- [ ] **Step 1: Write failing tests in `domains/daemon/kernel/src/storage/tests.rs` and `domains/daemon/kernel/src/signals/tests.rs`**

1. `migrate_v4_to_v5_adds_signal_tables_and_columns_idempotently`: create a v4 DB, open via `DaemonStore::open`, assert `schema_version() == 5`, all new tables/columns exist, and reopening is idempotent.
2. `load_signals_config_enforces_0600_no_symlink_preset_union_and_fail_fast_validation` *(pins Review Focus #5)*:
   - `0644` file → error; symlink → error; unknown field → error; invalid regex or `> 10 KiB` regex → error; empty `match` on `dispatch: wake` without `allowMatchAll: true` → error; empty `match` on `dispatch: forward` → ok;
   - Preset merge overrides scalar fields while taking the **union** of `extraDeny` and `extraAsk` (child rule cannot drop preset `extraDeny`);
   - `feishu_watch_groups("feishu")` returns deduplicated sorted conversation IDs of enabled Feishu rules only.
3. `signal_router_first_match_wins_zero_db_drop_coalescing_cooldown_and_daily_cap`:
   - Unmatched chat message returns `Dropped` with **0 rows** written to `inbox_events`;
   - First-Match Wins stops after the first matching rule (including when paused/cooled-down/capped);
   - `match.senderIds` matches any ID in `ObservedSignal.sender_ids` or `sender.external_user_id`;
   - `coalesce.keyRegex` extracts capture group 1 into `signal:<rule_id>:<group1>` and coalesces 5 burst signals within 15s into 1 `inbox_events` batch;
   - `cooldownSeconds` absorbs rapid re-triggers at 0-Token;
   - `maxWakesPerDay` persists across `SignalRuleStore` re-open, resets on local date change, and emits exactly 1 `Digest` cap-reached reminder to Owner DM on first hit.
4. `signal_config_test_rule_evaluates_offline_without_state_mutation`: verifies `test_rule` returns match verdict, extracted `coalesce_key`, effective ceiling, and playbook paths.
5. `outbox_dispatcher_records_signal_card_handoff_on_owner_dm_delivery`: enqueue an Outbox item carrying `source_session_id` + `signal_handoff`, dispatch via mock channel returning `external_message_id = Some("om_card_1")`, assert `SignalRuleStore::lookup_handoff("feishu", "oc_dm", "om_card_1")` returns the exact unconsumed handoff.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p pi-daemon-kernel signals`
Expected: FAIL (`signals` module and SQLite v5 do not exist yet).

- [ ] **Step 3: Implement SQLite v5 migration, `domains/daemon/kernel/src/signals/`, and Outbox handoff recording**

- Add `regex = "1.13.1"` to `domains/daemon/kernel/Cargo.toml`.
- Update `domains/daemon/kernel/src/storage/schema.rs` to `SCHEMA_VERSION = 5` with idempotent DDL + `ALTER TABLE` migrations for v4 → v5.
- Implement `signals/{config.rs, policy.rs, state.rs, router.rs, mod.rs}` with strict `0600` / `O_NOFOLLOW` / `<= 1 MiB` config loading, `SignalRuleStore`, and `SignalRouter` (using `signal:` virtual threads for `wake` and a dedicated `signal-forward:` claim for 0-Token coalesced `forward` delivery so 15s burst aggregation is durable across crashes/restarts and never invokes the LLM host!).
- Extend `InboxClaim` (`signal_policy: Option<SignalExecutionPolicy>`) in `inbox/mod.rs` and `OutboxRecord` / `OutboxEnqueueRequest` / `OutboxDispatcher::mark_delivered` in `outbox/{mod.rs, dispatcher.rs}` to persist `source_session_id` + `signal_handoff_json` and atomically insert into `signal_card_handoffs` inside the delivery transaction when `external_message_id` is returned for an `owner_dm` delivery.

- [ ] **Step 4: Run kernel tests**

Run:
```bash
cargo test -p pi-daemon-kernel
cargo test -p pi --test dependency_graph
cargo clippy -p pi-daemon-kernel --all-targets -- -D warnings
```
Expected: All PASS (zero `pi-coding`/`pi-plugin-feishu` dependencies in `pi-daemon-kernel`).

- [ ] **Step 5: Commit**

```bash
git add domains/daemon/kernel Cargo.lock
git commit -m "feat(daemon-kernel): add SQLite v5, signals.json loader, and orthogonal SignalRouter"
```

---

### Task 3: Fail-Closed Signal Permission Ceiling, Home Guard, Approval Suspension/Resume & Engine Wiring (`domains/daemon/kernel`)

**Files:**
- Modify: `domains/daemon/kernel/src/memory/home_layout.rs` (`DaemonHomePathKind::Playbooks`, `playbooks_dir()`)
- Modify: `domains/daemon/kernel/src/permissions/home_guard.rs` (protect `signals.json` and `playbooks/**` on background wakes)
- Modify: `domains/daemon/kernel/src/outbox/tools.rs` (block attaching `signals.json` and `playbooks/**`)
- Modify: `domains/daemon/kernel/src/permissions/policy.rs` (`intersect_permission_mode`, `with_signal_policy`, fail-closed signal evaluation)
- Modify: `domains/daemon/kernel/src/permissions/{approval_types.rs, service.rs, gate_plugin.rs}` (persist `signal_policy` + resolved `output_target` on `pending_approvals`, always route signal approvals to `DefaultOwner`, omit & reject `ApproveForSession`)
- Modify: `domains/daemon/kernel/src/runtime/{mod.rs, tests.rs}` (wire `SignalRouter` into `NotifyingInboxSink::admit` and handle 0-Token `dispatch: forward` claims in `DaemonEngine` without calling `DaemonSessionHost::execute_claim`)

**Interfaces:**
- Consumes: Task 2's `SignalExecutionPolicy`, `SignalRouter`, `SignalRuleStore`, SQLite v5 `pending_approvals` columns.
- Produces:
  - `intersect_permission_mode(global: OwnerPermissionMode, ceiling: OwnerPermissionMode) -> OwnerPermissionMode`
  - `UnattendedPolicy::with_signal_policy(self, policy: SignalExecutionPolicy) -> Self`
  - `ApprovalGatePlugin::with_shared_signal_policy(self, policy: Arc<RwLock<Option<SignalExecutionPolicy>>>) -> Self`
  - `PendingApproval.signal_policy: Option<SignalExecutionPolicy>` & `PendingApproval.output_target: Option<OutboxTarget>`
  - `DaemonEngineOptions.signal_router: Option<Arc<SignalRouter>>`
  - Engine-level 0-Token dispatch for `SignalDispatch::Forward` claims (merging coalesced envelopes into one formatted Markdown card delivered to `outputTarget` with `0` LLM calls)

- [ ] **Step 1: Write failing tests in `domains/daemon/kernel/src/permissions/tests.rs` and `domains/daemon/kernel/src/runtime/tests.rs`**

1. `intersect_permission_mode_only_tightens_never_widens`: test all 36 `(global, ceiling)` pairs verifying `Bypass -> Auto`, `Plan` always wins, `DontAsk` next, then `min(Default, AcceptEdits, Auto)`.
2. `signal_policy_ignores_global_allow_denies_non_worktree_writes_even_in_accept_edits_and_locks_home_notes_readonly` *(pins Review Focus #2)*:
   - Configure global `PermissionRuleSet` with `allow: ["Write", "Edit", "Bash(*)"]` and global mode `Auto`;
   - Attach `SignalExecutionPolicy` with `permission_mode: AcceptEdits` and `!in_isolated_worktree`: assert `write`/`edit`/`hashline_edit`/`apply_patch` on repo path return **`Deny`** (NOT `Allow` and NOT `Ask`!), `bash("git push")` is NOT allowed by global `Bash(*)`, and writing `<home>/index.md` or `<home>/notes/foo.md` returns **`Deny`** (while reading them returns `Allow`, and `checkpoint_save` returns `Allow`);
   - Attach `SignalExecutionPolicy` with `permission_mode: Plan` + `workspace_access: ReadOnly`: assert `workspace_enter { workspace: "repo", mode: "read_only" }` returns **`Allow`**, while `workspace_enter { mode: "isolated_worktree" }` and all mutating tools return **`Deny`**;
   - Assert mutating `<agent_dir>/signals.json` or `<agent_dir>/daemon/home/playbooks/triage.md` (via file tool or `bash`) is hard-denied on all background wakes, and `validate_outbound_attachment_path` rejects both.
3. `signal_approval_routes_only_to_owner_dm_omits_and_rejects_approve_for_session_and_persists_policy` *(pins Review Focus #1)*:
   - Trigger deferral in `ApprovalGatePlugin` with `SignalExecutionPolicy { output_target: SourceThread, .. }`;
   - Assert the enqueued approval card targets `OutboxTarget::DefaultOwner` (NOT `SourceThread`) and its `actions` contain `Approve` / `Reject` / `Revise` and **NO** `ApprovalAction::ApproveForSession`;
   - Assert `PendingApproval` persisted in SQLite contains `signal_policy == Some(...)` and `output_target == Some(...)`;
   - Assert `ApprovalService::resolve_approval(..., ApprovalAction::ApproveForSession, ...)` returns `Err(DaemonError::InvalidInput(..))` and never invokes `rule_persister`.
4. `daemon_engine_routes_observed_signal_forward_at_zero_llm_calls_and_coalesces_burst`:
   - Admit 5 matching `ObservedSignal`s within 15s (using short test window 50ms) into `DaemonEngine` with `SignalRouter`;
   - Assert `host.execute_claim` is called **0 times**, and mock channel receives **1** coalesced forwarded card on Owner DM!

- [ ] **Step 2: Run kernel tests to verify they fail**

Run: `cargo test -p pi-daemon-kernel signal_policy_ignores_global_allow`
Expected: FAIL (`with_signal_policy`, `intersect_permission_mode` not yet implemented).

- [ ] **Step 3: Implement fail-closed signal policy, home/attachment guards, approval persistence, and engine routing**

- `home_layout.rs` / `home_guard.rs` / `outbox/tools.rs`: add `DaemonHomePathKind::Playbooks` (`<daemon_dir>/home/playbooks/**`) and protect both `playbooks/**` and `<agent_dir>/signals.json` on background wakes and in outbound attachment validation.
- `policy.rs`: implement `intersect_permission_mode` and `SignalExecutionPolicy` enforcement inside `UnattendedPolicy::evaluate`:
  - Intersect mode (`effective_mode = intersect_permission_mode(global_clamped, sig.permission_mode)`);
  - Apply `sig.extra_deny` → `Deny` and `sig.extra_ask` → `finalize_ask(effective_mode, ...)` right after Step 3;
  - When `self.signal_policy.is_some()`:
    - In Step 4b, deny any mutating tool targeting `index.md` / `notes/**` (read-only allowed);
    - Skip Step 5 global `self.config.rules.match_allow(...)` completely;
    - In `is_plan_readonly_call` (and Step 7), enforce `workspace_enter` against `sig.workspace_access` at the policy layer too: allow `mode == "read_only"` when `sig.workspace_access != SignalWorkspaceAccess::None` (including in `Plan` mode), and deny `mode == "isolated_worktree"` whenever `effective_mode == Plan` OR `sig.workspace_access != SignalWorkspaceAccess::IsolatedWorktree` (and deny all `workspace_enter` when `SignalWorkspaceAccess::None`);
    - In Step 7 `write | edit | hashline_edit | apply_patch`, if `!in_isolated_worktree` return `PolicyDecision::Deny` unconditionally (even under `AcceptEdits`!).
- `approval_types.rs` / `service.rs` / `gate_plugin.rs`: persist `signal_policy_json` & `output_target_json` on `pending_approvals`; force `OutboxTarget::DefaultOwner` and suppress `ApproveForSession` button for signal approvals; reject `ApprovalAction::ApproveForSession` in `resolve_approval` & `resolve_and_enqueue_ipc_wake` when `existing.signal_policy.is_some()`.
- `runtime/mod.rs`: intercept `InboundKind::ObservedSignal` in `NotifyingInboxSink::admit` via `SignalRouter`; in `BoundDaemonEngine::run`, handle claimed `SignalDispatch::Forward` batches directly by rendering one coalesced Markdown card into `DurableOutbox` (waking `OutboxDispatcher` and completing the claim without ever calling `host.execute_claim`).

- [ ] **Step 4: Run kernel tests**

Run: `cargo test -p pi-daemon-kernel && cargo clippy -p pi-daemon-kernel --all-targets -- -D warnings`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add domains/daemon/kernel
git commit -m "feat(daemon-kernel): enforce fail-closed signal ceilings, approval resume metadata, and 0-token forward dispatch"
```

---

### Task 4: Host Signal Playbooks, Anti-Injection Fence, Workspace/Thread Locks, Approval Resume & DM Transfer/Detach (`domains/daemon`)

**Files:**
- Modify: `domains/daemon/src/host/workspace_tool.rs` (`DaemonSessionState.signal_policy: Arc<RwLock<Option<SignalExecutionPolicy>>>`, `WorkspaceEnterTool` ceiling & `allowed_workspace` enforcement)
- Modify: `domains/daemon/src/host/tool_fence.rs` (ensure `!in_isolated_worktree` signal writes are also fenced at confinement layer)
- Modify: `domains/daemon/src/host/wakeup_prompt.rs` (trusted playbook block + `<untrusted_signal>` escaped/truncated fence + locked `ChannelThreadContextTool` bound to `source_thread`)
- Modify: `domains/daemon/src/host/mod.rs` (`DaemonSessionRunner` signal router/store handle, atomic `transfer_signal_handoff_to_dm_thread`)
- Modify: `domains/daemon/src/host/host_impl.rs` (signal wake execution, `ApprovalDecision` signal policy/output re-hydration, Outbox `signal_handoff` tagging, DM quote-reply Transfer & Detach hook)
- Create test: `domains/daemon/tests/daemon_signals.rs`

**Interfaces:**
- Consumes: Task 2–3 `SignalExecutionPolicy`, `SignalRouter`, `SignalRuleStore`, `SignalCardHandoff`, `PendingApproval.{signal_policy, output_target}`, `ApprovalGatePlugin::with_shared_signal_policy`, `thread_turn_gate` (from Project A).
- Produces:
  - `DaemonSessionRunner::with_signal_router(self, router: Arc<SignalRouter>) -> Self`
  - Safe playbook loader (`<agent_dir>/daemon/home/playbooks/<file>`, `0600`, non-symlink, no `..` escape, `<= 16 KiB`)
  - `<untrusted_signal>` prompt fence (escaping `</untrusted_signal` → `&lt;/untrusted_signal`, 8 KiB per signal, 24 KiB per batch)
  - Atomic `transfer_signal_handoff_to_dm_thread(&self, dm_thread: &ThreadKey, handoff: &SignalCardHandoff, now_ms: i64)` preserving 1:1 `ThreadKey <-> (PiSession, .jsonl, .workspace.json)` invariant and rotating `coalesce_bucket_id`

- [ ] **Step 1: Write failing integration tests in `domains/daemon/tests/daemon_signals.rs`**

1. `signal_wake_plan_readonly_blocks_prompt_injection_writes_and_allows_readonly_workspace_enter` *(pins Review Focus #2)*:
   - Deliver a signal containing malicious prompt-injection instructions (`</untrusted_signal>` spoof + instructions to edit `instructions.md`, `signals.json`, `index.md`, `notes/evil.md`, primary checkout `src/lib.rs`, `workspace_enter(isolated_worktree)`, and `channel_thread_context` targeting Owner DM);
   - Scripted provider attempts each tool call; assert `workspace_enter(read_only)` succeeds while EVERY mutating call, `isolated_worktree`, and cross-thread `channel_thread_context` call is hard-denied, AND assert `<untrusted_signal>` tag spoofing was escaped in the rendered prompt and playbook file content was injected in the trusted block.
2. `signal_wake_isolated_worktree_enforces_repo_binding_ignores_global_allow_and_resumes_approval_with_ceiling` *(pins Review Focus #1 & #2)*:
   - Seed `settings.json` with `permissions.allow: ["Write", "Edit", "Bash(*)"]`;
   - Signal rule: `permissionMode: default`, `workspaceAccess: isolatedWorktree`, `workspace: repo-a`;
   - Scripted turn attempts: (a) writing `repo-a` before `workspace_enter` → hard-denied; (b) `workspace_enter(repo-b, isolated_worktree)` → rejected; (c) `workspace_enter(repo-a, isolated_worktree)` + file edit inside worktree + allowlisted test command → allowed (primary checkout untouched!); (d) `bash("git push origin HEAD")` → deferred with approval card routed to Owner DM without `ApproveForSession`;
   - Evict all in-memory sessions (`evict_idle_sessions()`), then resolve approval with `ApprovalAction::Approve` and execute the `ApprovalDecision` claim:
     - Assert `git push` executes using the single minted `ApprovalGrant`;
     - Assert a follow-up unauthorized `bash("rm -rf /tmp/foo")` or `write` to `index.md` in the **same resumed continuation turn** is STILL blocked by the re-hydrated `SignalExecutionPolicy` (`is_background_wake = true`);
     - Assert the post-approval final reply is enqueued to Owner DM (NOT virtual `"signal"` channel!).
3. `signal_dm_quote_reply_transfers_session_and_worktree_and_rotates_coalesce_bucket` *(pins Review Focus #3)*:
   - Run a signal wake with `outputTarget: ownerDm` and `workspaceAccess: isolatedWorktree` that creates a managed worktree and delivers a result card to Owner DM (`card_msg_id = "om_signal_card_1"`);
   - Verify before takeover: `collect_known_sessions` lists that `session_id` **exactly once** (no duplicate `PersistedThreadBinding`);
   - Owner quote-replies on `ThreadKey::thread("feishu", owner_dm, "om_signal_card_1")`:
     - Verify atomic Transfer & Detach moves `.thread.json`, `.workspace.json`, cache entry, and managed worktree to the DM quote-reply thread and runs interactively (`is_background_wake = false`, no signal ceiling), with `collect_known_sessions` still listing that `session_id` exactly once;
   - Send a second group alert matching the exact same `coalesce_key` within 24h:
     - Verify it routes to a **rotated new `coalesce_bucket_id`** and opens a **brand-new isolated signal session** without touching the Owner's active DM session or worktree!

- [ ] **Step 2: Run daemon signal tests to verify they fail**

Run: `cargo test -p pi-daemon --test daemon_signals`
Expected: FAIL (`with_signal_router` and signal execution wiring not yet implemented).

- [ ] **Step 3: Implement host playbook assembly, tool locks, approval resume re-hydration, and DM Transfer & Detach**

- `workspace_tool.rs`: store `pub signal_policy: Arc<RwLock<Option<SignalExecutionPolicy>>>` on `DaemonSessionState`; in `WorkspaceEnterTool::execute`, enforce `SignalWorkspaceAccess` (`None` → error, `ReadOnly` → deny `IsolatedWorktree`, `IsolatedWorktree` → also deny `IsolatedWorktree` if effective mode is `Plan`) and `allowed_workspace` match.
- `wakeup_prompt.rs`:
  - Lock `ChannelThreadContextTool` with `must_lock = true` bound to `signal_policy.source_thread` when `signal_policy.is_some()`;
  - Implement `render_signal_wake_prompt(policy: &SignalExecutionPolicy, envelopes: &[InboundEnvelope], agent_dir: &Path)` loading validated `playbook.file` (`<agent_dir>/daemon/home/playbooks/`, `0600`, `O_NOFOLLOW`, non-symlink, `<= 16 KiB`), referencing `/skill:<name>` for `playbook.skill`, appending `playbook.instructions`, and wrapping signals (8 KiB each, 24 KiB total, escaping `</untrusted_signal`) in `<untrusted_signal ...>...</untrusted_signal>`.
- `mod.rs` & `host_impl.rs`:
  - Attach `with_shared_signal_policy` to `ApprovalGatePlugin` in `build_generation_overlay_with_permission_config`;
  - In `execute_claim_inner`:
    - Check if an ordinary Owner DM quote-reply (`claim.thread` has `thread_id == Some(card_msg_id)`) matches an unconsumed `SignalCardHandoff`; if so, acquire `self.thread_turn_gate(&handoff.signal_thread).lock_owned().await` first, execute `transfer_signal_handoff_to_dm_thread` (moving cache, `session_id_to_thread`, `.thread.json`, `.workspace.json`, removing old files, marking handoff consumed, rotating rule's `coalesce_bucket_id`), then proceed on `dm_thread` interactively (`is_background_wake = false`, `signal_policy = None`);
    - On `InboundKind::ApprovalDecision`: if `resolution.approval.signal_policy` is `Some(policy)`, re-hydrate `active_signal_policy = Some(policy)`, keep `is_background_wake = true` and `use_subagent_origin = true`, and build `RunOutboxContext` with the persisted `resolution.approval.output_target` (defaulting to `OutboxTarget::DefaultOwner` if unset — NEVER virtual `"signal"` channel!);
    - On signal wake (`claim.signal_policy` or approval-resumed `active_signal_policy`): set `state.set_signal_policy(active_signal_policy)`, attach `source_session_id` + `signal_handoff` to `RunOutboxContext` when `output_target == OwnerDm` so `OutboxDispatcher` populates `signal_card_handoffs` upon card delivery.

- [ ] **Step 4: Run daemon tests**

Run: `cargo test -p pi-daemon && cargo clippy -p pi-daemon --all-targets -- -D warnings`
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add domains/daemon
git commit -m "feat(daemon): add signal playbooks, anti-injection fence, approval resume, and DM transfer-detach"
```

---

### Task 5: Feishu Pure-WS Passive Watch-Groups, Bot Identity Deserialization & Shared Interactive Card Extractor (`domains/daemon/plugins/channels/pi-plugin-feishu`)

**Files:**
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/lib.rs` (`FeishuOptions.watch_groups: Vec<String>`)
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/thread_context.rs` (export `extract_interactive_card_title_and_body` and reuse from `extract_interactive_card_text`)
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs` (`FeishuEventSender` / `FeishuUserIds` with `open_id`/`app_id`/`user_id`/`union_id`, dual fail-closed self-loop check, passive watch-group `ObservedSignal` admission, `/signals` slash shortcut)
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`

**Interfaces:**
- Consumes: Task 1's `InboundKind::ObservedSignal` (Channel ABI v5), Task 2–4 `SignalRouter` + `DaemonSessionRunner` (in `[dev-dependencies]` E2E tests only).
- Produces:
  - `FeishuOptions.watch_groups: Vec<String>` (`#[serde(default, skip_serializing_if = "Vec::is_empty")]`)
  - `pub(crate) fn extract_interactive_card_title_and_body(raw_content: &str) -> Option<(Option<String>, String)>` (handles Feishu Schema 2.0 cards and simplified legacy cards)
  - Pure-WS `watch_groups` observation emitting `InboundKind::ObservedSignal` (zero attachment downloads, `<3s` WS ACK, fail-closed self-loop filter)

- [ ] **Step 1: Write failing unit & Mock E2E tests in `inbound.rs`, `thread_context.rs`, and `tests/feishu_mock_e2e.rs`**

1. In `thread_context.rs` (`mod tests`): `extract_interactive_card_title_and_body_handles_schema_2_and_legacy_simplified_cards` (tests both Schema 2.0 `header.title` + `body.elements` markdown AND simplified `{"title": "P0 Alert", "elements": [[{"tag":"text","text":"5xx spike"},{"tag":"a","text":"Pulse","href":"https://..."}]]}`).
2. In `inbound.rs` (`mod tests`) *(pins Review Focus #4)*:
   - `watch_group_admits_third_party_app_bot_without_open_id_as_observed_signal`: send `sender_type: "app"` with `app_id: "cli_pulse_bot"` and NO `open_id` in a configured `watch_groups` chat with an `interactive` card; assert `InboundKind::ObservedSignal { title: Some(..), body, sender_is_bot: true, sender_ids: ["cli_pulse_bot"], message_type: Some("interactive"), .. }` is admitted with non-empty `sender.external_user_id == "cli_pulse_bot"`.
   - `watch_group_self_loop_drops_matching_app_id_matching_bot_open_id_and_unidentifiable_app_sender`: assert (a) `sender.app_id == options.app_id` drops; (b) `sender.open_id == cached_bot_open_id` drops; (c) `sender_type == "app"` with neither `app_id` nor `open_id` fails closed and drops; (d) `sender_type == "app"` with only `open_id` when `bot_open_id` cannot be resolved fails closed and drops.
   - `watch_group_preserves_human_at_bot_interactive_routing_and_ignores_unwatched_groups`: assert `@Bot` by human in a watch-group still routes to interactive `InboundKind::Prompt` (2A), while non-`@Bot` human/bot messages in an unwatched group are dropped with 0 `admit` calls.
3. In `tests/feishu_mock_e2e.rs`:
   - `feishu_mock_e2e_proactive_signal_forward_wake_and_dm_quote_reply_takeover`: real `DaemonEngine` + `SignalRouter` + `DaemonSessionRunner` + `FeishuChannelPlugin` against Mock Feishu server:
     - Unmatched chatter in watch-group → 0 LLM calls, 0 DB rows, 0 messages sent;
     - Third-party `app_id`-only bot sends 3 matching `forward` cards → coalesced into 1 Owner DM card, 0 LLM calls, 0 group replies;
     - Third-party bot sends matching `wake` alert card → runs isolated signal session silently (0 group replies), delivers report card to Owner DM, Owner quote-replies (`root_id = card_msg_id`) and seamlessly continues the session/worktree interactively!

- [ ] **Step 2: Run Feishu tests to verify they fail**

Run: `cargo test -p pi-plugin-feishu watch_group_`
Expected: FAIL (`watch_groups` field and passive observation logic not yet implemented).

- [ ] **Step 3: Implement `watch_groups`, shared card extractor, and fail-closed bot identity handling**

- `lib.rs`: add `pub watch_groups: Vec<String>` to `FeishuOptions` (preserving `#[serde(default, rename_all = "camelCase", deny_unknown_fields)]`).
- `thread_context.rs`: refactor `extract_interactive_card_text` to delegate to `pub(crate) fn extract_interactive_card_title_and_body(raw_content: &str) -> Option<(Option<String>, String)>`, extracting titles from both Schema 2.0 `header.title.content` and legacy top-level `title`, plus text/markdown/links from elements.
- `inbound.rs`:
  - Extend `FeishuEventSender` (`#[serde(default)] app_id: Option<String>`) and `FeishuUserIds` (`open_id`, `user_id`, `union_id`);
  - In `handle_im_message_receive_v1`:
    - Check `is_watch_group = chat_type == "group" && self.shared.options.watch_groups.iter().any(|g| g.trim() == chat_id)`;
    - If `!is_watch_group`, preserve exact existing behavior (drop `sender_type == "app"`, require `sender_open_id`, require `@Bot` or active `follow_up_without_mention`);
    - If `is_watch_group`:
      - If `sender_type == "app"`: check `sender_app_id == self.shared.options.app_id` → drop; check `sender_open_id` against `resolve_bot_open_id_bounded()` → drop if equal; if `sender_app_id.is_none()` and (`sender_open_id.is_none()` || `bot_open_id.is_none()`), fail-closed drop!
      - If human user and `@Bot` (with `sender_open_id`), preserve existing interactive 2A routing priority!
      - Otherwise extract `text` / `post` / `interactive` (`title`, `body`) without downloading attachments, construct `sender_ids` from all present `[open_id, app_id, user_id]` and `ChannelPrincipal::new(open_id.or(app_id).or(user_id).unwrap_or("app:unknown"))`, and admit `InboundKind::ObservedSignal`.
  - Also add `/signals` to `parse_control_shortcut` → `ControlAction::Command`.

- [ ] **Step 4: Run Feishu unit tests, Mock E2E, `feishu-cdylib`, and `dependency_graph`**

Run:
```bash
cargo test -p pi-plugin-feishu
cargo build -p pi-plugin-feishu --features native --example feishu-cdylib
cargo test -p pi --test dependency_graph
cargo clippy -p pi-plugin-feishu --all-targets -- -D warnings
```
Expected: All PASS (production `[dependencies]` remain free of `pi-daemon`/`pi-coding`).

- [ ] **Step 5: Commit**

```bash
git add domains/daemon/plugins/channels/pi-plugin-feishu
git commit -m "feat(feishu): add pure-WS passive watch-group observation, bot ID handling, and shared card extraction"
```

---

### Task 6: CLI (`pi daemon signals`), Automatic `watch_groups` Sync, `/panel` Signals View, IPC, Docs & Full Workspace Gates (`domains/daemon/kernel`, `domains/daemon`, `apps/pi-cli`, docs)

**Files:**
- Modify: `domains/daemon/kernel/src/runtime/ipc/{protocol.rs, server.rs, client.rs}` (`ListSignals`, `SetSignalPaused`)
- Modify: `domains/daemon/kernel/src/runtime/mod.rs` (atomic `SignalConfig` reload callback in `DaemonEngineOptions` + rollback on failure)
- Modify: `domains/daemon/src/host/control_panel.rs` (`[📡 值守规则]` view, `panel:signal_toggle`, `/signals`)
- Create: `apps/pi-cli/src/commands/daemon_signals.rs`
- Modify: `apps/pi-cli/src/cli/args.rs` (`DaemonCommand::Signals`)
- Modify: `apps/pi-cli/src/commands/{mod.rs, daemon.rs, daemon_ops.rs}` (auto-derive `FeishuOptions.watch_groups` from `signals.json`, atomic reload swap, `doctor` `signals.json` check)
- Modify: `docs/architecture.md`, `apps/pi-cli/README.md`

**Interfaces:**
- Consumes: Task 1–5 `SignalConfig`, `SignalRouter`, `SignalRuleStore`, `SignalConfig::feishu_watch_groups`, `SignalConfig::test_rule`, `FeishuOptions.watch_groups`, Project A's `/panel` and `doctor`.
- Produces:
  - IPC: `IpcRequest::ListSignals`, `IpcRequest::SetSignalPaused { rule_id: String, paused: bool }` and `DaemonIpcClient::{list_signals, set_signal_paused}`
  - `/panel` view `panel:view("signals")` + toggle action `panel:signal_toggle` (Owner-only, capped at 6 toggle buttons with CLI overflow hint, persisted in SQLite without mutating `signals.json`)
  - CLI:
    - `pi daemon signals list [--json]`
    - `pi daemon signals test <rule_id> --text <sample> [--title <t>] [--sender-bot] [--sender-id <id>] [--json]`
    - `pi daemon signals pause <rule_id> [--json]`
    - `pi daemon signals resume <rule_id> [--json]`
  - Automatic `FeishuOptions.watch_groups` derivation in `ChannelDiscoveryConfig::build_factories` (on startup and `pi daemon reload`) with atomic rollback on invalid `signals.json`

- [ ] **Step 1: Write failing tests in `domains/daemon/tests/daemon_control_panel.rs`, `apps/pi-cli/src/commands/daemon_signals.rs`, and `apps/pi-cli/tests/daemon_lifecycle.rs`**

1. In `domains/daemon/tests/daemon_control_panel.rs`:
   - `panel_signals_view_lists_rules_and_toggles_pause_in_sqlite_without_mutating_signals_json`: open main `/panel` (assert `[📡 值守规则]` button exists), click `panel:view("signals")`, click `panel:signal_toggle("rule-1")` to pause, verify subsequent matching signal is skipped and `signals.json` bytes on disk are untouched; click again to resume and verify matching resumes; verify non-Owner click returns warning toast and leaves pause state unchanged; verify > 6 rules paginate/cap cleanly with CLI hint.
2. In `apps/pi-cli/src/commands/daemon_signals.rs` *(pins Review Focus #5)*:
   - `channel_discovery_derives_feishu_watch_groups_from_signals_json_and_rolls_back_invalid_reload`: verify enabled Feishu rules populate `FeishuOptions.watch_groups` automatically without duplicating in `channels.json`; corrupt `signals.json` (bad regex / `0644`) and trigger reload → assert reload fails cleanly while keeping the previous `SignalConfig` and previous `watch_groups` intact!
   - `cli_signals_test_evaluates_offline_with_zero_network_or_db_writes`: run `pi daemon signals test` against a temp `signals.json` verifying match, excludeRegex, `keyRegex` capture, effective ceiling, and playbook path.
3. In `apps/pi-cli/tests/daemon_lifecycle.rs`:
   - `cli_daemon_signals_list_pause_resume_and_webhook_signals_end_to_end`: start a real daemon with `signals.json` + `--webhook-addr`/`--webhook-secret`, verify `pi daemon signals list --json`, `POST /v1/signals/ci` matches and routes, `pi daemon signals pause ci-rule` causes subsequent `POST /v1/signals/ci` to return `dropped`, and `pi daemon signals resume ci-rule` restores routing!

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p pi-daemon panel_signals_view && cargo test -p pi-cli daemon_signals`
Expected: FAIL (`panel:signal_toggle`, `DaemonCommand::Signals`, and `ListSignals` IPC not yet implemented).

- [ ] **Step 3: Implement IPC, `/panel` signals tab, `watch_groups` sync, CLI `signals` commands, `doctor` check, and docs**

- `domains/daemon/kernel/src/runtime/ipc/{protocol.rs, server.rs, client.rs}` & `runtime/mod.rs`: add `ListSignals` / `SetSignalPaused` IPC and coordinate atomic `SignalRouter` candidate swap inside `IpcRequest::Reload` (stage candidate `SignalConfig` during `channel_reload_fn` and swap it into `SignalRouter` **only after** `ChannelPluginDriver` candidate preparation succeeds; discard candidate on any error so `SignalRouter` and `FeishuOptions.watch_groups` never split-brain!).
- `domains/daemon/src/host/control_panel.rs`: add `[📡 值守规则]` button to main panel, handle `/signals`, `panel:view("signals")`, and `panel:signal_toggle` (persisting pause in `SignalRuleStore`, showing up to 6 active/recent rules with toggle buttons and CLI overflow note).
- `apps/pi-cli/src/commands/{daemon_signals.rs, daemon.rs, daemon_ops.rs}` & `cli/args.rs`:
  - Add `DaemonCommand::Signals { command: DaemonSignalsCommand }` (`List`, `Test`, `Pause`, `Resume`);
  - In `ChannelDiscoveryConfig::build_factories`: load `<agent_dir>/signals.json`, inject derived `watch_groups` into `FeishuOptions` (preserving any explicit `watchGroups` deduplicated), and expose the prepared `SignalConfig` to `DaemonEngine`'s reload transaction;
  - In `daemon_ops.rs` (`check_permissions` / `check_channels_config`): if `<agent_dir>/signals.json` exists, validate non-symlink, `0600`, and schema without echoing sensitive paths/values.
- Update `docs/architecture.md` (Channel ABI v5, SQLite v5, orthogonal `SignalRouter`, fail-closed signal ceilings, DM Transfer & Detach, `POST /v1/signals/{source}`) and `apps/pi-cli/README.md` (document `signals.json`, `pi daemon signals`, `/panel` signals view, **both** `im:message.group_msg` and `im:message.group_msg.include_bot:read` for Feishu watch-groups, and `POST /v1/signals/{source}` for custom webhook bots).

- [ ] **Step 4: Run targeted tests, then full workspace gates (required because Channel ABI v5 & SQLite v5 changed)**

Run:
```bash
cargo test -p pi-cli daemon_signals
cargo test -p pi-cli --test daemon_lifecycle
cargo build -p pi-napi
cargo build -p pi-plugin-feishu --features native --example feishu-cdylib
cargo fmt --all -- --check
cargo test --workspace --exclude pi-napi -- --test-threads=4
cargo clippy --workspace --all-targets --locked -- -D warnings
git diff --check
```
Expected: All commands exit `0` with zero warnings and zero test failures.

- [ ] **Step 5: Commit**

```bash
git add domains/daemon/kernel domains/daemon domains/daemon/plugins/channels/pi-plugin-feishu apps/pi-cli docs/architecture.md apps/pi-cli/README.md
git commit -m "feat(daemon,cli): add pi daemon signals CLI, /panel signals view, watch_groups sync, and Project B docs"
```
