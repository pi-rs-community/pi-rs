# Signal Rule-Level Read-Only Allowlist & Feishu Group Context/Sender Name Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add fail-closed rule-level `ceiling.allowReadOnly` to `signals.json` so signal wakes (including `plan` mode) can run owner-blessed read-only external CLIs/MCP tools without approval loops, and upgrade `pi-plugin-feishu` with standalone top-level group context fallback and cached sender display names.

**Architecture:** Extend `SignalCeiling` / `SignalCeilingOverlay` / `SignalExecutionPolicy` in `domains/daemon/kernel/src/signals/` with strictly validated `allow_read_only: Vec<String>` evaluated at Step 6b of `UnattendedPolicy::evaluate` (strictly after constitutional guards, global/signal `deny`/`ask`, non-worktree write fences, and built-in high-risk guardrails). In `domains/daemon/plugins/channels/pi-plugin-feishu/`, add a bounded in-memory `ChatMemberNameCache` (`src/members.rs`) shared between `FeishuInboundRouter` and `fetch_thread_context_with_members`, and fall back to preceding same-chat history when an `om_*` anchor is a standalone top-level message with zero replies.

**Tech Stack:** Rust (`pi-daemon-kernel`, `pi-daemon`, `pi-plugin-feishu`, `pi-cli`), Serde JSON, Tokio, Axum mock HTTP servers, Cargo test & Clippy.

**Spec:** [2026-12-14-signal-readonly-allowlist-and-group-context-design.md](../specs/2026-12-14-signal-readonly-allowlist-and-group-context-design.md)

## Global Constraints

- Zero ABI or storage migrations: `NATIVE_PLUGIN_ABI_VERSION == 45`, `CHANNEL_PLUGIN_ABI_VERSION == 5`, SQLite `SCHEMA_VERSION == 5`.
- Preserve `AGENTS.md` and `crates/pi/tests/dependency_graph.rs` inward dependency boundaries (`pi-daemon-kernel` has zero `pi-coding`/`pi-plugin-feishu` deps; `pi-plugin-feishu` production `[dependencies]` depends only on `pi-plugin` plus utility/HTTP/WS crates).
- All new serde fields on `SignalCeiling`, `SignalCeilingOverlay`, and `SignalExecutionPolicy` MUST use `#[serde(default, skip_serializing_if = "Vec::is_empty")]` for backward compatibility with persisted SQLite `signal_policy_json` payloads.
- `allowReadOnly` MUST NEVER bypass constitutional home/config/wiki guards (Step 2), global/signal `deny`/`ask` (Step 3/3b/4), non-worktree file-write denial, `wiki_note_save` denial, or built-in high-risk guardrails (Step 6).
- Feishu member name lookup MUST NOT block the 3-second WS ACK (400ms bounded probe on WS miss) and MUST degrade gracefully with negative caching on missing scope (`403`/`99991671`/`99991672`/`99991679`).

## Review Focus

1. **Legacy persisted `SignalExecutionPolicy` JSON without `allowReadOnly`:** Older rows in SQLite `inbox_events` / `pending_approvals` must deserialize cleanly with `allow_read_only: []` rather than failing recovery or approval resume (pinned in Task 1).
2. **Compound shell injection and secret exfiltration through an `allowReadOnly` prefix:** An allowed prefix like `Bash(lark-cli calendar +agenda *)` must still deny `lark-cli calendar +agenda && whoami`, `$(cat ~/.ssh/id_rsa)`, `> /tmp/out`, and any invocation touching `.env` or `~/.ssh` via Step 6 high-risk guardrails (pinned in Task 2).
3. **Standalone top-level message vs. real reply thread vs. missing anchor in `fetch_thread_context`:** Standalone top-level `om_*` falls back to preceding group messages (oldest-to-newest, capped at `limit`, stopping pagination early once `limit` messages at-or-older-than anchor are buffered); a 2+ message thread or `omt_*` topic still filters strictly to thread members; an unfound `om_*` anchor returns empty instead of leaking unrelated recent chat messages (pinned in Task 3).
4. **Slow or unauthorized Feishu `chats/:chat_id/members` endpoint:** A slow (>400ms) member API during WS `ObservedSignal` ingestion must time out gracefully without breaking WS ACK, and a `403`/`99991672` scope error must trigger negative caching so subsequent messages make 0 failed HTTP calls (pinned in Task 3).
5. **Pre-edit GitNexus CRITICAL struct-literal blast radius:** `SignalCeiling` and `SignalExecutionPolicy` carry `CRITICAL` impact; every struct literal in `domains/daemon/kernel`, `domains/daemon`, and `apps/pi-cli` must compile cleanly and keep existing Project B security tests green (verified in Tasks 1, 2, and 4).

---

### Task 1: `signals.json` `allowReadOnly` Schema, Fail-Fast Validation & Preset Merging

**Files:**
- Modify: `domains/daemon/kernel/src/signals/policy.rs`
- Modify: `domains/daemon/kernel/src/signals/config.rs`
- Modify: `domains/daemon/kernel/src/permissions/rules.rs` (expose `pub(crate)` helper or reuse `PermissionRule::parse` + shell classifier helpers)
- Modify: `domains/daemon/kernel/src/permissions/shell_classifier.rs` (expose `pub(crate)` check helpers if currently `pub(super)`)
- Test: `domains/daemon/kernel/src/signals/tests.rs`

**Interfaces:**
- Produces:
  - `SignalCeiling.allow_read_only: Vec<String>` (`#[serde(default, skip_serializing_if = "Vec::is_empty")]`)
  - `SignalCeilingOverlay.allow_read_only: Vec<String>` (`#[serde(default, skip_serializing_if = "Vec::is_empty")]`)
  - `SignalExecutionPolicy.allow_read_only: Vec<String>` (`#[serde(default, skip_serializing_if = "Vec::is_empty")]`)
  - `validate_signal_allow_readonly_rules(rules: &[String], context: &str) -> Result<Vec<String>, DaemonError>` (private in `signals/config.rs`)

- [ ] **Step 1: Write failing tests in `domains/daemon/kernel/src/signals/tests.rs`**

Add tests covering:
- `allow_read_only_merges_preset_and_rule_union_and_propagates_to_execution_policy`: preset defines `["Bash(lark-cli calendar +agenda *)"]`, rule defines `["Bash(lark-cli calendar +agenda *)", "Bash(lark-cli task +get-my-tasks *)", "mcp__argos__*"]` → merged `ceiling.allow_read_only` and `rule.to_execution_policy(...).allow_read_only` equal the deduplicated union of 3 entries in order.
- `allow_read_only_rejects_mutating_tools_broad_wildcards_compound_ops_and_shell_interpreters`: verify `SignalConfig::from_json_str` returns `Err(DaemonError::InvalidInput(_))` for each forbidden entry: `"*"`, `"mcp__*"`, `"Write"`, `"Edit(src/**)"`, `"HashlineEdit"`, `"ApplyPatch"`, `"Codemode"`, `"Schedule(list)"`, `"OutboxSend"`, `"WikiNoteSave"`, `"WorkspaceEnter"`, `"SpawnAgent"`, `"Bash"`, `"Bash(*)"`, `"Bash(**)"`, `"Bash(*foo*)"`, `"Bash(sh *)"`, `"Bash(bash *)"`, `"Bash(zsh *)"`, `"Bash(env *)"`, `"Bash(xargs *)"`, `"Bash(lark-cli calendar +agenda * && id)"`, `"Bash(lark-cli calendar +agenda $(whoami))"`, `"Bash(lark-cli calendar +agenda > /tmp/x)"`.
- `legacy_signal_execution_policy_json_without_allow_read_only_deserializes_empty` (Review Focus #1): deserialize a v5 JSON fixture lacking `allowReadOnly` into `SignalExecutionPolicy` and assert `policy.allow_read_only.is_empty()`.

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cargo test -p pi-daemon-kernel allow_read_only`
Expected: FAIL (compile error / unknown field `allowReadOnly` under `deny_unknown_fields`).

- [ ] **Step 3: Implement `allow_read_only` fields, fail-fast validator, and preset union merge**

- In `domains/daemon/kernel/src/signals/policy.rs`: add `#[serde(default, skip_serializing_if = "Vec::is_empty")] pub allow_read_only: Vec<String>` to `SignalExecutionPolicy`.
- In `domains/daemon/kernel/src/permissions/shell_classifier.rs`: widen visibility of `has_unquoted_shell_compound_ops`, `has_command_substitution`, `strip_safe_dev_null_redirections` to `pub(crate)` as needed.
- In `domains/daemon/kernel/src/signals/config.rs`:
  - Add `#[serde(default, skip_serializing_if = "Vec::is_empty")] pub allow_read_only: Vec<String>` to `SignalCeiling` (and `Default`) and `SignalCeilingOverlay`.
  - Implement `validate_signal_allow_readonly_rules(rules: &[String], context: &str) -> Result<Vec<String>, DaemonError>`:
    - Trim, reject empty, deduplicate preserving order, parse via `PermissionRule::parse`.
    - Reject forbidden canonical tool names (`write`, `edit`, `hashline_edit`, `apply_patch`, `codemode`, `schedule`, `outbox_send`, `wiki_note_save`, `workspace_enter`, `spawn_agent`, `send_message`, `followup_task`).
    - If `tool_pattern` contains `*` or `?`: allow only concrete MCP prefix patterns (`tool_pattern.starts_with("mcp__")`, split after `"mcp__"` into `<server>__<rest>` where `<server>` is non-empty and contains neither `*` nor `?`). Reject all other wildcard tool patterns (e.g., `*`, `mcp__*`).
    - For `bash` or `powershell`: require `Some(spec)`; reject if `spec` starts with `*` or `?`, or has unquoted compound ops, command substitution, or non-`/dev/null` redirection; extract first whitespace-delimited executable token (strip leading path segments if any, lowercase) and reject empty, wildcard-containing, or shell/meta-executors (`sh`, `bash`, `zsh`, `dash`, `fish`, `ksh`, `csh`, `tcsh`, `pwsh`, `powershell`, `cmd`, `cmd.exe`, `env`, `exec`, `eval`, `xargs`).
  - Call `validate_signal_allow_readonly_rules` in `validate_preset` and `build_validated_rule`, union preset + rule lists via `union_permission_rules`, and populate `allow_read_only` in `SignalRule::to_execution_policy` and `SignalConfig::test_rule`.
- Update existing `SignalExecutionPolicy` struct literals in `domains/daemon/kernel/src/permissions/tests.rs` and `domains/daemon/src/host/tests.rs` with `allow_read_only: Vec::new()`.

- [ ] **Step 4: Run `pi-daemon-kernel` tests to verify Task 1 passes**

Run: `cargo test -p pi-daemon-kernel signals::`
Expected: PASS (0 failures).

- [ ] **Step 5: Commit Task 1**

```bash
git add domains/daemon/kernel/src/signals/ domains/daemon/kernel/src/permissions/ domains/daemon/src/host/tests.rs
git commit -m "feat(daemon-kernel): add validated rule-level ceiling.allowReadOnly to signals.json"
```

---

### Task 2: `UnattendedPolicy` Step 6b Enforcement, Wakeup Prompt & CLI Surface

**Files:**
- Modify: `domains/daemon/kernel/src/permissions/rules.rs` (add `pub(super) fn match_allow_rules<'a>(rules: &'a [String], tool_name: &str, canonical_args: &Value) -> Option<&'a str>`)
- Modify: `domains/daemon/kernel/src/permissions/policy.rs` (evaluate Step 6b `sig.allow_read_only` after Step 6 high-risk guardrails and before Step 7 `Plan` / mode fallback)
- Modify: `domains/daemon/src/host/wakeup_prompt.rs` (render `- **Allow Read-Only**: ...` in signal header)
- Modify: `apps/pi-cli/src/commands/daemon_signals.rs` (show `Allow read-only` in `pi daemon signals test` and `allowReadOnly` count/summary in `list`)
- Test: `domains/daemon/kernel/src/permissions/tests.rs`
- Test: `domains/daemon/tests/daemon_signals.rs`
- Test: `apps/pi-cli/src/commands/daemon_signals.rs`

**Interfaces:**
- Consumes: `SignalExecutionPolicy.allow_read_only: Vec<String>`, `SignalCeiling.allow_read_only: Vec<String>` (from Task 1)
- Produces: Step 6b evaluation in `UnattendedPolicy::evaluate` allowing signal-blessed read-only commands/tools even under `OwnerPermissionMode::Plan` while strictly respecting Steps 2–6.

- [ ] **Step 1: Write failing tests across permissions unit, daemon signal E2E, and CLI**

- In `domains/daemon/kernel/src/permissions/tests.rs`:
  - `signal_allow_read_only_permits_blessed_cli_in_plan_mode_while_blocking_injection_and_high_risk` (Review Focus #2):
    - Under `Plan` + `allow_read_only: ["Bash(lark-cli calendar +agenda *)", "mcp__argos__*"]`:
      - `bash("lark-cli calendar +agenda")` and `bash("lark-cli calendar +agenda --days 1 2>/dev/null")` → `Allow`
      - `mcp__argos__query_metrics` → `Allow`
      - `bash("lark-cli calendar +create --summary x")` → `Deny`
      - `bash("lark-cli calendar +agenda && whoami")` → `Deny`
      - `bash("lark-cli calendar +agenda $(cat ~/.ssh/id_rsa)")` → `Deny`
      - `bash("lark-cli calendar +agenda > /tmp/out")` → `Deny`
      - `bash("lark-cli calendar +agenda --file ~/.ssh/id_rsa")` (hits Step 6 high-risk) → `Deny` (in `Plan`) / `DeferForApproval` (in `Default`)
      - `write("src/lib.rs")` and `wiki_note_save` → `Deny`
  - `signal_allow_read_only_never_overrides_global_or_signal_deny_and_ask`:
    - When `extra_deny` or global `permissions.deny` matches `Bash(lark-cli calendar +agenda *)` → `Deny`;
    - When `extra_ask` or global `permissions.ask` matches it under `Default` → `DeferForApproval` (and `Deny` under `Plan`).
- In `domains/daemon/tests/daemon_signals.rs`:
  - `signal_plan_mode_rule_executes_allow_read_only_bash_while_blocking_unblessed_and_chained_commands`: full `DaemonSessionRunner` E2E proving a `plan` rule with `allowReadOnly` executes a blessed read-only command, blocks an unblessed/chained command, renders `Allow Read-Only` in the signal wakeup prompt, and keeps global `permissions.allow` ignored.
- In `apps/pi-cli/src/commands/daemon_signals.rs`:
  - Assert `evaluate_signal_test_offline` preserves `allow_read_only` and CLI formatting displays it cleanly.

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cargo test -p pi-daemon-kernel signal_allow_read_only`
Expected: FAIL (`bash("lark-cli calendar +agenda")` denied in `plan` mode).

- [ ] **Step 3: Implement Step 6b policy evaluation, wakeup prompt header, and CLI output**

- In `domains/daemon/kernel/src/permissions/rules.rs`: add `pub(super) fn match_allow_rules<'a>(rules: &'a [String], tool_name: &str, canonical_args: &Value) -> Option<&'a str>` using `RuleMatchMode::Allow`, and have `PermissionRuleSet::match_allow` delegate to it.
- In `domains/daemon/kernel/src/permissions/policy.rs`:
  - Immediately after Step 6 (`detect_builtin_high_risk`, line ~504) and before Step 7 (`Plan` / mode fallback):
    ```rust
    // Step 6b: Explicit per-rule signal `allowReadOnly` rules (strictly after constitutional
    // guards, global/signal deny/ask, non-worktree write fence, and Step 6 high-risk guardrails).
    if let Some(ref sig) = self.signal_policy
        && !sig.allow_read_only.is_empty()
        && !is_mutating_file_tool(tool)
        && tool != "workspace_enter"
        && tool != "schedule"
        && tool != "outbox_send"
        && tool != "wiki_note_save"
        && tool != "codemode"
        && match_allow_rules(&sig.allow_read_only, tool, canonical_args).is_some()
    {
        return Decided(PolicyDecision::Allow);
    }
    ```
- In `domains/daemon/src/host/wakeup_prompt.rs`: in `render_signal_wake_prompt`, if `!policy.allow_read_only.is_empty()`, push `format!("- **Allow Read-Only**: `{}`", policy.allow_read_only.join("`, `"))`.
- In `apps/pi-cli/src/commands/daemon_signals.rs`: render `Allow read-only:` in `signals test` human output when non-empty and append `allow: <N>` in `format_rule_status_line` when `!rule.ceiling.allow_read_only.is_empty()`.

- [ ] **Step 4: Run tests to verify Task 2 passes**

Run: `cargo test -p pi-daemon-kernel permissions:: && cargo test -p pi-daemon --test daemon_signals && cargo test -p pi-cli daemon_signals`
Expected: PASS (0 failures).

- [ ] **Step 5: Commit Task 2**

```bash
git add domains/daemon/kernel/src/permissions/ domains/daemon/src/host/wakeup_prompt.rs domains/daemon/tests/daemon_signals.rs apps/pi-cli/src/commands/daemon_signals.rs
git commit -m "feat(daemon,cli): enforce signal allowReadOnly in UnattendedPolicy and surface in prompts/CLI"
```

---

### Task 3: Feishu Group Context Fallback & Bounded `ChatMemberNameCache`

**Files:**
- Create: `domains/daemon/plugins/channels/pi-plugin-feishu/src/members.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/thread_context.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/lib.rs`
- Test: `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`

**Interfaces:**
- Produces:
  - `pub(crate) struct ChatMemberNameCache` in `src/members.rs` with:
    - `pub(crate) fn new() -> Self`
    - `pub(crate) fn with_ttl(ttl: Duration, max_chats: usize) -> Self`
    - `pub(crate) fn record_mentions(&self, chat_id: &str, mentions: &[FeishuMention])`
    - `pub(crate) fn record_member_name(&self, chat_id: &str, open_id: &str, name: &str)`
    - `pub(crate) async fn resolve_name(&self, auth: &FeishuAuthClient, chat_id: &str, open_id: &str, timeout: Option<Duration>, signal: Option<&AbortSignal>) -> Option<String>`
    - `pub(crate) async fn warm_chat_members(&self, auth: &FeishuAuthClient, chat_id: &str, signal: Option<&AbortSignal>)`
  - `FeishuInboundRouter::with_member_cache(options: FeishuOptions, auth: FeishuAuthClient, attachments: FeishuAttachmentStore, members: ChatMemberNameCache) -> Self` (keeping `FeishuInboundRouter::new` backward compatible)
  - `fetch_thread_context_with_members(auth: &FeishuAuthClient, members: &ChatMemberNameCache, thread: &ThreadKey, limit: usize, signal: AbortSignal) -> Result<Vec<ThreadContextMessage>, ChannelDeliveryError>` (keeping `fetch_thread_context` delegating with a fresh cache)

- [ ] **Step 1: Write failing tests for group context fallback and member name resolution**

- In `domains/daemon/plugins/channels/pi-plugin-feishu/src/thread_context.rs`:
  - `standalone_top_level_group_message_falls_back_to_preceding_chat_messages_and_stops_early` (Review Focus #3): seed a mock chat with 6 top-level messages `[m1..m6]` (with `m6` being the standalone anchor with `root_id: None, parent_id: None`, plus a 2nd page that must NOT be fetched when `limit = 4` is already satisfied from page 1). Assert `fetch_thread_context(..., ThreadKey::thread("feishu", "oc_grp_1", "om_m6"), 4, ...)` returns `[m3, m4, m5, m6]` in chronological order and `message_hits == 1`.
  - `missing_top_level_anchor_returns_empty_without_leaking_unrelated_messages` (Review Focus #3): querying an unknown `om_missing` returns `vec![]`.
  - `thread_context_populates_sender_display_names_from_members_and_degrades_on_missing_scope` (Review Focus #4): mock `GET /open-apis/im/v1/chats/:chat_id/members` returning `ou_alice -> 爱丽丝` and `ou_bob -> 鲍勃` → assert `sender.display_name == Some("爱丽丝")`; then mock `403` / `99991672` → assert call still succeeds with `display_name == None` and a 2nd call makes 0 extra hits to `/members`.
- In `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`:
  - `watch_group_observed_signal_resolves_sender_display_name_and_respects_timeout` (Review Focus #4): verify `ObservedSignal.sender.display_name == Some("爱丽丝")` when `/members` responds promptly (and 2nd message hits cache with 0 extra `/members` HTTP calls); verify slow `/members` (>400ms, tested with shorter configurable timeout) degrades gracefully to `display_name == None` and still admits the envelope promptly.

- [ ] **Step 2: Run targeted tests to verify they fail**

Run: `cargo test -p pi-plugin-feishu standalone_top_level_group_message`
Expected: FAIL (only 1 message returned / missing `members` module).

- [ ] **Step 3: Implement `src/members.rs`, `thread_context.rs` fallback, `inbound.rs` name enrichment, and `lib.rs` wiring**

- Create `domains/daemon/plugins/channels/pi-plugin-feishu/src/members.rs`:
  - Implement `ChatMemberNameCache` (`Arc<StdMutex<CacheState>>` + `Arc<AsyncMutex<()>>` or per-chat fetch dedupe) with `DEFAULT_MEMBER_CACHE_TTL = 10 min`, `MAX_CACHED_CHATS = 64`, `MAX_MEMBER_PAGES = 2`, `INBOUND_MEMBER_LOOKUP_TIMEOUT = 400ms`.
  - Call `GET /open-apis/im/v1/chats/{chat_id}/members?member_id_type=open_id&page_size=100` (with `page_token` up to 2 pages); parse `data.items[].{ member_id, name }` into the chat map.
  - On scope/permission error (`http_status() == Some(403)` or `api_code() ∈ {99991671, 99991672, 99991679}`), set `permission_denied_until = Some(Instant::now() + ttl)` so subsequent lookups skip HTTP until TTL expires.
  - On `404`, transient network error, or timeout, degrade gracefully to `None` without failing message admission or `channel_thread_context`.
- Update `domains/daemon/plugins/channels/pi-plugin-feishu/src/thread_context.rs`:
  - Add `fetch_thread_context_with_members` and have `fetch_thread_context` delegate to it.
  - Passively record `mentions` into `members.record_mentions(container_id, &mentions)` while parsing history items; if `container_id_type == "chat"`, warm `members.warm_chat_members(auth, container_id, Some(&signal))` once before populating `sender.display_name`.
  - Track `chat_history: Vec<(String, ThreadContextMessage)>` and `standalone_anchor_idx: Option<usize>` when `filter_root_id.is_some()` and `container_id_type == "chat"`:
    - When `message_id == root_filter && root_id.is_none() && parent_id.is_none()`, record `standalone_anchor_idx = Some(idx)`.
    - Once `standalone_anchor_idx` is set and `chat_history.len() - idx >= limit` and `collected.len() == 1` (since `ByCreateTimeDesc` guarantees no replies to `root_filter` can appear on older pages), break pagination early.
    - After the pagination loop, if `collected.len() == 1`, `let Some(anchor_idx) = standalone_anchor_idx`, and `collected[0].external_message_id == root_filter`, replace `collected` with `chat_history[anchor_idx..(anchor_idx + limit).min(chat_history.len())]`'s messages, then reverse into oldest-to-newest chronological order.
- Update `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`:
  - Add `members: ChatMemberNameCache` and `member_lookup_timeout: Duration` to `RouterShared`; expose `FeishuInboundRouter::with_member_cache` (and test helper `with_member_lookup_timeout`).
  - In `handle_im_message_receive_v1` `is_watch_group` path: call `self.shared.members.record_mentions(&chat_id, &message.mentions)`; for human senders (`!identity.is_bot`), resolve `display_name` via `self.shared.members.resolve_name(&self.shared.auth, &chat_id, &principal.external_user_id, Some(self.shared.member_lookup_timeout), None).await` and attach `.with_display_name(name)` when `Some`.
- Update `domains/daemon/plugins/channels/pi-plugin-feishu/src/lib.rs`:
  - Declare `mod members;`, store `members: ChatMemberNameCache` on `FeishuChannelPlugin`, pass it into `FeishuInboundRouter::with_member_cache` and `thread_context::fetch_thread_context_with_members`.
- Add a `/open-apis/im/v1/chats/{chat_id}/members` route and an E2E assertion in `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs` verifying `ObservedSignal` sender display name + standalone top-level `channel_thread_context` fallback end-to-end.

- [ ] **Step 4: Run `pi-plugin-feishu` full test suite**

Run: `cargo test -p pi-plugin-feishu`
Expected: PASS (0 failures).

- [ ] **Step 5: Commit Task 3**

```bash
git add domains/daemon/plugins/channels/pi-plugin-feishu/
git commit -m "feat(feishu): add top-level group context fallback and cached member display names"
```

---

### Task 4: Docs Sync, Affected-Package Validation, Local Binary Rebuild & Live Config Cutover

**Files:**
- Modify: `docs/architecture.md` (document `ceiling.allowReadOnly` guardrails/evaluation order, Feishu top-level group context fallback, and `ChatMemberNameCache`)
- Modify: `apps/pi-cli/README.md` (document `allowReadOnly` in `signals.json` section and optional `im:chat.members:read` scope for sender display names)
- Local user config (outside repo, applied after local binary install): `~/.pi/agent/signals.json`, `~/.pi/agent/daemon/home/playbooks/mention-me-assist.md`

**Interfaces:**
- Consumes: Tasks 1–3 complete and committed on `feat/signal-readonly-allowlist`.

- [ ] **Step 1: Update `docs/architecture.md` and `apps/pi-cli/README.md`**

Document:
- `signals.json` `ceiling.allowReadOnly` fail-fast validation and Step 6b placement (after Steps 2–6, effective in `Plan`/`Default`/`Auto`, never inheriting global `permissions.allow`);
- `pi-plugin-feishu` standalone top-level `om_*` group-context fallback and `ChatMemberNameCache` (`im:chat.members:read` optional, graceful fallback to `ou_xxx`).

- [ ] **Step 2: Run full affected-package verification, clippy, fmt, dependency graph, and GitNexus change analysis**

Run:
```bash
cargo test -p pi --test dependency_graph
cargo test -p pi-daemon-kernel -p pi-daemon -p pi-plugin-feishu
cargo test -p pi-cli daemon_signals
cargo clippy -p pi-daemon-kernel -p pi-daemon -p pi-plugin-feishu -p pi-cli --all-targets -- -D warnings
cargo fmt --all -- --check
git diff --check
node .gitnexus/run.cjs detect-changes --scope all --repo .
```
Expected: All tests pass, 0 clippy warnings, fmt clean, `git diff --check` clean, GitNexus change report clean (`partial: false`, `truncated: false`).

- [ ] **Step 3: Commit docs**

```bash
git add docs/architecture.md apps/pi-cli/README.md
git commit -m "docs(daemon,feishu): document signal allowReadOnly and group context/member name resolution"
```

- [ ] **Step 4: Rebuild local `pi` artifact and upgrade live `launchd` daemon + `~/.pi/agent/signals.json`**

- Build/install updated local `pi` from the new code (or after merging if user prefers, without disturbing `/Users/bytedance/Documents/pi-rs` while the 89-task Harbor run is active — confirm install target first or build release binding in worktree / after check).
- Update `~/.pi/agent/signals.json` `test-group-mention-me` back to `permissionMode: "plan"` + `allowReadOnly: ["Bash(lark-cli calendar +agenda *)", "Bash(lark-cli task +get-my-tasks *)"]`, sync `~/.pi/agent/daemon/home/playbooks/mention-me-assist.md`, restart/reload `io.pi-rs.daemon`, and verify `pi daemon signals test`, `pi daemon signals list`, and `pi daemon doctor --online`.
