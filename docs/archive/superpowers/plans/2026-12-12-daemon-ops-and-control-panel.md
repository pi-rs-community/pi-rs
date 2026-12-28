# `pi-daemon` 7×24 常驻运维与交互式控制面板 Implementation Plan (Project A / Phase 3A)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver macOS `launchd` + Linux `systemd --user` OS service management, Feishu WebSocket sleep/network fast reconnect, unified redacted size-rotated `daemon.log` + `logs`/`doctor`, and a Channel ABI v4 zero-Token Feishu interactive Control Panel (`/panel`).

**Architecture:** Extend `crates/pi-plugin` (Channel ABI v3 → v4) with domain-neutral `ControlPanel` IR, synchronous `InboxReceipt.sync_reply`, `OutboundDelivery.control_panel`, and `ChannelRuntimeContext::log`; add SQLite v4 (`outbox_items.control_panel_json`), `DaemonLogWriter`, and owner-verified synchronous control dispatch in `domains/daemon/kernel`; implement the control panel state machine in `domains/daemon` backed by lightweight offline model catalog (`domains/coding`) and read-only schedule listing (`pi-plugin-schedule`); render Schema 2.0 interactive panels and fast WS reconnect/connectivity probing in `pi-plugin-feishu`; expose `service`, `logs`, and `doctor` in `apps/pi-cli`.

**Tech Stack:** Rust (edition 2024), Tokio, Rusqlite (bundled WAL), Reqwest + Rustls, Tokio-Tungstenite, Clap, Serde / Serde JSON, Feishu Open Platform Card Schema 2.0 (`select_static` + `column_set` callbacks), macOS `launchd` (`launchctl`), Linux `systemd --user` (`systemctl` / `loginctl`).

**Spec:** [docs/superpowers/specs/2026-12-12-daemon-ops-and-control-panel-design.md](../specs/2026-12-12-daemon-ops-and-control-panel-design.md)

## Global Constraints

- **Dependency boundaries (`AGENTS.md` + `crates/pi/tests/dependency_graph.rs`)**: `crates/pi-plugin` stays 100% vendor/network-neutral; `domains/daemon/kernel` MUST NOT depend on `pi-coding`, `pi-plugin-feishu`, or `pi-plugin-budget`; `domains/daemon/plugins/channels/pi-plugin-feishu` production `[dependencies]` MUST NOT depend on `pi-daemon`, `pi-daemon-kernel`, or `pi-coding`.
- **ABI & schema versions**: Bump `CHANNEL_PLUGIN_ABI_VERSION` from `3` to `4` while keeping `NATIVE_PLUGIN_ABI_VERSION = 45` unchanged. Bump SQLite `SCHEMA_VERSION` from `3` to `4` with idempotent migration. Keep `crates/pi-core`, `crates/pi-agent`, `crates/pi-session`, `domains/coding/settings`, and Pi v4 `.jsonl` unchanged.
- **No Feishu leakage into core**: Never place Feishu-specific JSON keys (`select_static`, `behaviors`, `open_id`, etc.) in `crates/pi-plugin` or `domains/daemon/kernel`.
- **3s Feishu WS ACK & zero-Token guarantee**: Control panel actions execute in-host at 0 LLM tokens under a `2.5s` timeout (async `tokio::spawn` for Dreaming), even at 100% `pi-plugin-budget` exhaustion.
- **Security & redaction**: Never write `FEISHU_APP_SECRET`, `PI_DAEMON_WEBHOOK_SECRET`, or `*_API_KEY` into `launchd` plist, `systemd` unit, `daemon.log`, `service-error.txt`, `doctor` output, or control cards. Enforce Unix `0600` and non-symlink checks on `daemon.log*`, `service-error.txt`, plist, and unit files.
- **Non-Owner & busy-thread safety**: Non-Owner clicks on any panel control return a warning toast with NO `card` field and zero state mutation. Busy threads (`!is_idle()`) reject model/workspace switches with a warning toast and keep the active run untouched.

## Review Focus

1. **Log rotation + partial/non-UTF-8 bytes during `pi daemon logs -f`**: Following `daemon.log` across size-triggered rotation (inode change / size shrink) must continue streaming new lines seamlessly without hanging on the unlinked fd or panicking on lossy bytes. *(Pinned in Task 7)*
2. **Cold/evicted thread vs busy thread during `/panel` model & workspace selection**: Switching model/workspace on a thread with no session yet or evicted by `idle_ttl` must NOT cold-boot MCP inside the `2.5s` callback; it must record a pending thread override applied on next wake, whereas a running thread must reject with a warning toast and `updated_panel: None`. *(Pinned in Task 3 & Task 5)*
3. **Feishu `select_static` payload shape (`event.action.option`) & non-Owner card safety**: Feishu delivers selected dropdown values in `event.action.option` (not `action.value.value`), and a non-Owner clicking a forwarded/group panel card must get `{ "toast": ... }` with NO `card` key. *(Pinned in Task 5)*
4. **Paths with spaces, XML special chars (`& < >`), symlinks, and ambient secrets in `pi daemon service install`**: Service templates for paths like `/Users/A & B/my pi` must escape cleanly for both plist XML and systemd `ExecStart`, refuse symlink targets, and omit ambient secret env vars (`FEISHU_APP_SECRET`, `OPENAI_API_KEY`, `PI_DAEMON_WEBHOOK_SECRET`). *(Pinned in Task 6)*
5. **macOS `--service-managed` fatal exit (`64`/`75`/`77`/`78`) vs healthy recovery**: Fatal exits must persist redacted diagnostics to `0600` `service-error.txt` and exit `0` so `launchd` does not spin-loop; `service status` and `doctor` must highlight it; and the next healthy startup must delete `service-error.txt`. *(Pinned in Task 6 & Task 7)*

## File Structure Map

- **Task 1 (`crates/pi-plugin`, `crates/pi-plugin-manager`)**:
  - Modify: `crates/pi-plugin/src/native.rs`, `crates/pi-plugin/src/channel/types.rs`, `crates/pi-plugin/src/channel/mod.rs`, `crates/pi-plugin/docs/native.md`, `crates/pi-plugin-manager/tests/native_fingerprint.rs`
  - Minimal match-exhaustiveness updates: `domains/daemon/src/host/{host_impl.rs, wakeup_prompt.rs}`, `domains/daemon/kernel/src/{inbox/mod.rs, outbox/mod.rs}`
- **Task 2 (`domains/daemon/kernel`)**:
  - Create: `domains/daemon/kernel/src/storage/log_writer.rs`
  - Modify: `domains/daemon/kernel/src/storage/{mod.rs, schema.rs, tests.rs}`, `domains/daemon/kernel/src/outbox/{mod.rs, dispatcher.rs, tests.rs}`, `domains/daemon/kernel/src/runtime/{mod.rs, tests.rs}`, `domains/daemon/kernel/src/lib.rs`
- **Task 3 (`domains/coding`, `pi-plugin-schedule`, `domains/daemon`)**:
  - Modify: `domains/coding/src/host/{disk_bridge.rs, mod.rs}`, `domains/coding/src/lib.rs`
  - Modify: `domains/coding/plugins/features/pi-plugin-schedule/src/{store.rs, lib.rs}`
  - Create: `domains/daemon/src/host/control_panel.rs`
  - Modify: `domains/daemon/src/host/{mod.rs, host_impl.rs, workspace_tool.rs, dreaming_runner.rs}`, `domains/daemon/src/lib.rs`
  - Test: `domains/daemon/tests/daemon_control_panel.rs`
- **Task 4 (`domains/daemon/plugins/channels/pi-plugin-feishu`)**:
  - Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/{ws_client.rs, outbound.rs, auth.rs, lib.rs}`
- **Task 5 (`domains/daemon/plugins/channels/pi-plugin-feishu`)**:
  - Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/{cards.rs, outbound.rs, inbound.rs, lib.rs}`
  - Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`
- **Task 6 (`apps/pi-cli`)**:
  - Create: `apps/pi-cli/src/commands/daemon_service.rs`
  - Modify: `apps/pi-cli/src/cli/args.rs`, `apps/pi-cli/src/commands/{mod.rs, daemon.rs}`
- **Task 7 (`apps/pi-cli`, docs)**:
  - Create: `apps/pi-cli/src/commands/daemon_ops.rs`
  - Modify: `apps/pi-cli/src/commands/{mod.rs, daemon.rs}`, `docs/architecture.md`, `apps/pi-cli/README.md`

---

### Task 1: Channel ABI v4 Contract & Touchpoint Log Sink (`crates/pi-plugin`, `crates/pi-plugin-manager`)

**Files:**
- Modify: `crates/pi-plugin/src/native.rs:75-92`
- Modify: `crates/pi-plugin/src/channel/types.rs:140-705,777-840`
- Modify: `crates/pi-plugin/src/channel/mod.rs`
- Modify: `crates/pi-plugin/docs/native.md`
- Modify: `crates/pi-plugin-manager/tests/native_fingerprint.rs:190-260`
- Modify (compile-clean match arms): `domains/daemon/src/host/host_impl.rs:315-375`, `domains/daemon/src/host/wakeup_prompt.rs:605-615`, `domains/daemon/kernel/src/outbox/mod.rs:139-268`

**Interfaces:**
- Consumes: Existing `OutboundButtonStyle`, `OutboundDelivery`, `InboxReceipt`, `ControlAction`, `ChannelCapabilities`, `ChannelRuntimeContext` in `crates/pi-plugin/src/channel/types.rs`.
- Produces:
  - `CHANNEL_PLUGIN_ABI_VERSION: u32 = 4` (with `NATIVE_PLUGIN_ABI_VERSION: u32 = 45` unchanged)
  - `ChannelCapabilities { live_progress, interactive_buttons, thread_context, attachments, control_panel }`
  - `ControlAction::{Interrupt, Steer { text }, AdoptSession { session_id }, Command { command }, PanelAction { action_id, value }}`
  - `ControlPanel`, `ControlPanelRow::{Buttons { label, buttons }, Select { action_id, label, placeholder, selected_value, options }}`, `ControlPanelButton`, `ControlSelectOption`, `ControlToastLevel::{Info, Success, Warning, Error}`, `ControlToast`, `ControlReply`
  - `InboxReceipt.sync_reply: Option<ControlReply>` and `InboxReceipt::with_sync_reply(self, reply: ControlReply) -> Self`
  - `OutboundDelivery.control_panel: Option<ControlPanel>` and `OutboundDelivery::with_control_panel(self, panel: ControlPanel) -> Self`
  - `ChannelLogLevel::{Error, Warn, Info, Debug}`, `trait ChannelLogSink: Send + Sync { fn log(&self, level: ChannelLogLevel, component: &str, message: &str); }`, `ChannelRuntimeContext::with_log_sink(self, sink: Arc<dyn ChannelLogSink>) -> Self`, and `ChannelRuntimeContext::log(&self, level: ChannelLogLevel, component: &str, message: &str)`

- [ ] **Step 1: Write failing unit tests in `crates/pi-plugin/src/channel/types.rs` and `crates/pi-plugin-manager/tests/native_fingerprint.rs`**

In `crates/pi-plugin/src/channel/types.rs` (`mod tests`), update the ABI assertion and add serialization + log sink tests:
```rust
#[test]
fn channel_abi_v4_control_panel_and_log_sink_contracts() {
    assert_eq!(crate::native::CHANNEL_PLUGIN_ABI_VERSION, 4);
    assert_eq!(crate::native::NATIVE_PLUGIN_ABI_VERSION, 45);

    let panel = ControlPanel {
        title: "Pi Control Panel".to_owned(),
        badge: Some("auto".to_owned()),
        summary_markdown: "Uptime 10s".to_owned(),
        rows: vec![
            ControlPanelRow::Buttons {
                label: Some("Mode".to_owned()),
                buttons: vec![ControlPanelButton {
                    action_id: "panel:mode".to_owned(),
                    value: Some("bypass".to_owned()),
                    label: "Bypass".to_owned(),
                    style: OutboundButtonStyle::Danger,
                    active: true,
                }],
            },
            ControlPanelRow::Select {
                action_id: "panel:model".to_owned(),
                label: Some("Model".to_owned()),
                placeholder: "Choose model".to_owned(),
                selected_value: Some("openai/gpt-5".to_owned()),
                options: vec![ControlSelectOption {
                    label: "openai/gpt-5".to_owned(),
                    value: "openai/gpt-5".to_owned(),
                }],
            },
        ],
    };

    let reply = ControlReply {
        toast: Some(ControlToast {
            level: ControlToastLevel::Success,
            message: "Switched".to_owned(),
        }),
        updated_panel: Some(panel.clone()),
        fallback_markdown: Some("fallback".to_owned()),
    };

    let receipt = InboxReceipt::accepted("rcpt-1").with_sync_reply(reply.clone());
    let roundtrip: InboxReceipt =
        serde_json::from_str(&serde_json::to_string(&receipt).unwrap()).unwrap();
    assert_eq!(roundtrip, receipt);

    let delivery = OutboundDelivery::new("d-1", ThreadKey::new("c", "u"), OutboundLevel::DirectReply, "fallback")
        .with_control_panel(panel);
    let d_roundtrip: OutboundDelivery =
        serde_json::from_str(&serde_json::to_string(&delivery).unwrap()).unwrap();
    assert_eq!(d_roundtrip, delivery);

    // Backward-compatible deserialization of v3 JSON without new optional fields
    let legacy_caps: ChannelCapabilities = serde_json::from_str("{}").unwrap();
    assert!(!legacy_caps.control_panel);

    // ChannelRuntimeContext::log is safe no-op without sink and forwards with sink across for_channel()
    let entries = Arc::new(std::sync::Mutex::new(Vec::new()));
    struct CaptureSink(Arc<std::sync::Mutex<Vec<(ChannelLogLevel, String, String)>>>);
    impl ChannelLogSink for CaptureSink {
        fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
            self.0.lock().unwrap().push((level, component.to_owned(), message.to_owned()));
        }
    }
    let bare = ChannelRuntimeContext::new(Arc::new(NoopInbox));
    bare.log(ChannelLogLevel::Info, "test", "noop");
    let ctx = bare
        .with_log_sink(Arc::new(CaptureSink(Arc::clone(&entries))))
        .for_channel(PluginId::new("p"), "feishu".to_owned(), 2);
    ctx.log(ChannelLogLevel::Warn, "feishu.ws", "reconnecting");
    assert_eq!(entries.lock().unwrap().as_slice(), &[(ChannelLogLevel::Warn, "feishu.ws".to_owned(), "reconnecting".to_owned())]);
}
```
Also verify `crates/pi-plugin-manager/tests/native_fingerprint.rs` explicitly tests rejecting `channel_abi_version == 3` when `CHANNEL_PLUGIN_ABI_VERSION == 4`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p pi-plugin --features native,channel channel_abi_v4_control_panel_and_log_sink_contracts`
Expected: FAIL to compile (`ControlPanel`, `ChannelLogSink`, `with_sync_reply` undefined; ABI still 3).

- [ ] **Step 3: Implement ABI v4 bump, `ControlPanel` IR, `ChannelLogSink`, and minimal downstream match arms**

- In `crates/pi-plugin/src/native.rs`: bump `pub const CHANNEL_PLUGIN_ABI_VERSION: u32 = 4;` and document ABI 4 additions in its doc comment (do NOT change `NATIVE_PLUGIN_ABI_VERSION`).
- In `crates/pi-plugin/src/channel/types.rs` & `channel/mod.rs`: add all new serde `camelCase` types with `#[serde(default, skip_serializing_if = ...)]` on optional fields, extend `ChannelCapabilities`, `ControlAction`, `InboxReceipt`, `OutboundDelivery`, and `ChannelRuntimeContext` (forwarding `log_sink` inside `for_channel`).
- Update `domains/daemon/src/host/{host_impl.rs, wakeup_prompt.rs}` and `domains/daemon/kernel/src/outbox/mod.rs` to handle the new fields/variants cleanly so workspace compiles.
- Update `crates/pi-plugin/docs/native.md` to document Channel ABI v4 (`ControlPanel`, `sync_reply`, `ChannelRuntimeContext::log`).

- [ ] **Step 4: Run tests and verify `feishu-cdylib` builds**

Run:
```bash
cargo test -p pi-plugin --all-features
cargo test -p pi-plugin-manager
cargo build -p pi-plugin-feishu --features native --example feishu-cdylib
cargo test -p pi --test dependency_graph
```
Expected: All PASS, `feishu-cdylib` builds cleanly with ABI 4 descriptor, `dependency_graph` PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/pi-plugin crates/pi-plugin-manager domains/daemon/kernel/src/outbox/mod.rs domains/daemon/src/host/host_impl.rs domains/daemon/src/host/wakeup_prompt.rs
git commit -m "feat(pi-plugin): bump Channel ABI to v4 with ControlPanel IR and ChannelLogSink"
```

---

### Task 2: SQLite v4 Outbox Migration, `DaemonLogWriter`, and Kernel Synchronous Control Dispatch (`domains/daemon/kernel`)

**Files:**
- Create: `domains/daemon/kernel/src/storage/log_writer.rs`
- Modify: `domains/daemon/kernel/src/storage/mod.rs`
- Modify: `domains/daemon/kernel/src/storage/schema.rs:1-246`
- Modify: `domains/daemon/kernel/src/storage/tests.rs`
- Modify: `domains/daemon/kernel/src/outbox/mod.rs`
- Modify: `domains/daemon/kernel/src/outbox/dispatcher.rs`
- Modify: `domains/daemon/kernel/src/outbox/tests.rs`
- Modify: `domains/daemon/kernel/src/runtime/mod.rs`
- Modify: `domains/daemon/kernel/src/runtime/tests.rs`
- Modify: `domains/daemon/kernel/src/lib.rs`

**Interfaces:**
- Consumes: Task 1's `ControlPanel`, `ControlAction::{Command, PanelAction}`, `ControlReply`, `ControlToast`, `ControlToastLevel`, `InboxReceipt::with_sync_reply`, `OutboundDelivery::control_panel`, `ChannelLogSink`, `ChannelLogLevel`, `ChannelRuntimeContext::with_log_sink`.
- Produces:
  - `SCHEMA_VERSION: i32 = 4` with `outbox_items.control_panel_json TEXT`
  - `OutboxRecord.control_panel: Option<ControlPanel>`, `OutboxEnqueueRequest.control_panel: Option<ControlPanel>` + `.with_control_panel(panel)`
  - `DaemonLogOptions { max_bytes: u64, max_archives: usize }` (default `10 * 1024 * 1024`, `3`)
  - `DaemonLogWriter`:
    - `DaemonLogWriter::open(dir: &PrivateDaemonDir, options: DaemonLogOptions) -> Result<Self, DaemonError>`
    - `DaemonLogWriter::register_secret(&self, secret: impl Into<String>)`
    - `DaemonLogWriter::write_entry(&self, level: ChannelLogLevel, component: &str, message: &str)`
    - `impl ChannelLogSink for DaemonLogWriter`
    - `pub fn redact_sensitive_text(message: &str, registered_secrets: &[String]) -> String`
  - `DaemonControlContext { pub started_at_ms: i64, pub channel_generation: u64, pub active_channels: Vec<String>, pub default_owner_route: Option<ThreadKey>, pub inbox_counts: InboxQueueCounts, pub outbox_counts: OutboxStatusCounts }`
  - `DaemonSessionHost::handle_control_action(&self, thread: &ThreadKey, action: ControlAction, ctx: &DaemonControlContext, now_ms: i64) -> Result<ControlReply, DaemonError>`
  - `DaemonEngineOptions.log_writer: Option<Arc<DaemonLogWriter>>`

- [ ] **Step 1: Write failing tests for SQLite v4 migration, `DaemonLogWriter` rotation/permissions/redaction, and synchronous control dispatch**

1. In `domains/daemon/kernel/src/storage/tests.rs`: test `migrate_v3_to_v4_adds_control_panel_json_idempotently` (create a v3 DB, open via `DaemonStore::open`, assert `schema_version() == 4` and `control_panel_json` column exists; reopen idempotently).
2. In `domains/daemon/kernel/src/outbox/tests.rs`: test `outbox_enqueue_and_dispatch_preserves_control_panel` (enqueue with `.with_control_panel(panel)`, dispatch via mock channel, assert delivered `OutboundDelivery.control_panel == Some(panel)`).
3. In `domains/daemon/kernel/src/storage/log_writer.rs` (`mod tests`):
   - `rotates_up_to_three_archives_with_0600_permissions`: use `max_bytes = 256, max_archives = 3`, write 20 lines, verify `daemon.log`, `daemon.log.1`, `daemon.log.2`, `daemon.log.3` exist, `daemon.log.4` does NOT exist, and on Unix all have mode `0o600`.
   - `rejects_symlink_log_path_and_archive`: create a symlink at `daemon.log` or `daemon.log.1`, assert `open` / rotation refuses without following symlink.
   - `redacts_registered_secrets_and_common_tokens`: verify registered `app_secret`, `Bearer tok_123`, `t-g104abc...`, `sk-proj-xyz...`, and `"app_secret":"..."` are all replaced with `<redacted>`.
4. In `domains/daemon/kernel/src/runtime/tests.rs`:
   - `non_owner_panel_action_and_command_are_ignored_with_zero_host_calls`
   - `owner_panel_action_returns_sync_reply_without_enqueuing_inbox_and_deduplicates_within_60s`
   - `owner_control_command_enqueues_outbox_panel_directly_without_inbox_claim`
   - `slow_control_action_times_out_within_2_5s_returning_warning_toast`

- [ ] **Step 2: Run kernel tests to verify they fail**

Run: `cargo test -p pi-daemon-kernel`
Expected: FAIL (missing `log_writer`, `SCHEMA_VERSION == 3`, missing `handle_control_action` and `control_panel`).

- [ ] **Step 3: Implement SQLite v4 migration, `DaemonLogWriter`, and synchronous `NotifyingInboxSink` control dispatch**

- `domains/daemon/kernel/src/storage/schema.rs`: bump `SCHEMA_VERSION = 4`, add `control_panel_json TEXT` to `SCHEMA_V1_DDL` `outbox_items` and add `if user_version < 4 && !table_has_column(&tx, "outbox_items", "control_panel_json")? { ALTER TABLE ... }`.
- `domains/daemon/kernel/src/outbox/mod.rs` & `dispatcher.rs`: persist/decode `control_panel_json` in `OUTBOX_SELECT_COLUMNS`, `insert_outbox_record_in_tx`, `decode_outbox_row`, `OutboxRecord::to_outbound_delivery`, and log retry/dead-letter transitions when an optional `Arc<DaemonLogWriter>` is attached.
- `domains/daemon/kernel/src/storage/log_writer.rs`: implement `DaemonLogWriter` using `O_NOFOLLOW` / `symlink_metadata` checks and `0o600` mode enforcement on open and rotation; serialize writes under a single `Mutex`; format UTC timestamps via `chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ")`; implement `redact_sensitive_text` (exact registered secrets + `Bearer `, `t-`, `sk-`, `cli_` secret patterns).
- `domains/daemon/kernel/src/runtime/mod.rs`:
  - Add `DaemonControlContext` and `DaemonSessionHost::handle_control_action`;
  - Add `log_writer: Option<Arc<DaemonLogWriter>>` to `DaemonEngineOptions`, pass it to `ChannelRuntimeContext::with_log_sink`, and emit `daemon.lifecycle` / `daemon.control` / `daemon.dream` audit logs;
  - In `NotifyingInboxSink::admit`, intercept `ControlAction::Command` and `ControlAction::PanelAction`:
    1. Verify Owner via `PairingService::is_owner` (non-owner → `Ok(InboxReceipt::ignored())`);
    2. Check 60s in-memory TTL `dedupe_key` map (bounded capacity, e.g. 512 entries); if duplicate, return `InboxReceipt { deduplicated: true, .. }`;
    3. Build `DaemonControlContext` from live engine state (`started_at_ms`, `channel_driver` gen/channels, `pairing.default_owner_route()`, `inbox.counts()`, `outbox.counts()`);
    4. Run `tokio::time::timeout(Duration::from_millis(2_500), host.handle_control_action(...))`; on timeout return warning toast `"控制指令处理超时，请稍后重试"`;
    5. For `PanelAction`, return `InboxReceipt::accepted(receipt_id).with_sync_reply(reply)`; for `Command`, enqueue a single `OutboundLevel::DirectReply` with `body = reply.fallback_markdown`, `control_panel = reply.updated_panel`, `reply_to_message_id`, wake `OutboxDispatcher`, and return `InboxReceipt::accepted(receipt_id)`.
  - Update pairing confirmation text to also mention `/panel` and `/help`.

- [ ] **Step 4: Run kernel tests**

Run: `cargo test -p pi-daemon-kernel`
Expected: PASS (all existing + new storage, log_writer, outbox, and runtime tests green).

- [ ] **Step 5: Commit**

```bash
git add domains/daemon/kernel
git commit -m "feat(daemon-kernel): add SQLite v4 control_panel column, DaemonLogWriter, and sync control dispatch"
```

---

### Task 3: Offline Model Catalog (`domains/coding`), Read-Only Schedule Listing (`pi-plugin-schedule`), and Control Panel State Machine (`domains/daemon`)

**Files:**
- Modify: `domains/coding/src/host/disk_bridge.rs`, `domains/coding/src/host/mod.rs`, `domains/coding/src/lib.rs`
- Modify: `domains/coding/plugins/features/pi-plugin-schedule/src/store.rs`, `domains/coding/plugins/features/pi-plugin-schedule/src/lib.rs`
- Create: `domains/daemon/src/host/control_panel.rs`
- Modify: `domains/daemon/src/host/mod.rs`, `domains/daemon/src/host/host_impl.rs`, `domains/daemon/src/host/workspace_tool.rs`, `domains/daemon/src/host/dreaming_runner.rs`, `domains/daemon/src/lib.rs`
- Create test: `domains/daemon/tests/daemon_control_panel.rs`

**Interfaces:**
- Consumes: Task 1–2 `ControlPanel`, `ControlAction::{Command, PanelAction}`, `ControlReply`, `DaemonControlContext`, `DaemonSessionHost::handle_control_action`, `BudgetService::status_report` / `footer_status_text`, `ApprovalService::list_pending_approvals`.
- Produces:
  - `pi_coding::OfflineModelCatalogEntry`, `pi_coding::OfflineModelCatalogSnapshot`, `pi_coding::load_offline_model_catalog(config: &Config) -> OfflineModelCatalogSnapshot` (zero MCP, zero network)
  - `pi_plugin_schedule::list_jobs(store_dir: &Path) -> pi_plugin_schedule::Result<Vec<Job>>` (read-only, no exclusive claim lock)
  - `DaemonSessionRunner::set_runtime_permission_mode(&self, mode: OwnerPermissionMode)`, `is_permission_mode_runtime_override(&self) -> bool`, `with_log_sink(self, sink: Arc<dyn ChannelLogSink>) -> Self`, and `reload_host()` restoring the baseline configured mode & resetting `runtime_mode_override` to `false`
  - Complete `DaemonSessionHost::handle_control_action` implementation in `domains/daemon/src/host/control_panel.rs` supporting:
    - Slash commands: `/panel`, `/status`, `/mode [m]`, `/model [p/m]`, `/workspace [name|clear]`, `/budget`, `/dream [force]`, `/approvals`, `/jobs`, `/help`
    - Panel actions: `panel:refresh`, `panel:view` (`main` | `budget` | `jobs_approvals`), `panel:mode` (`plan` | `default` | `acceptEdits` | `auto` | `dontAsk` | `bypass`), `panel:model` (`<provider>/<model_id>`), `panel:workspace` (`<preset>` | `__clear__`), `panel:dream` (`auto` | `force`)

- [ ] **Step 1: Write failing unit and integration tests**

1. In `domains/coding/src/host/disk_bridge.rs` (`#[cfg(test)]`): `load_offline_model_catalog_reads_models_json_without_network_or_mcp` (writes temp `<agent_dir>/models.json` + `settings.json` with `scopedModels`, asserts `load_offline_model_catalog` returns entries and `scoped_models` in `<50ms` offline).
2. In `domains/coding/plugins/features/pi-plugin-schedule/src/store.rs` (`#[cfg(test)]`): `list_jobs_reads_without_locking_and_returns_empty_when_missing`.
3. In `domains/daemon/tests/daemon_control_panel.rs`:
   - `panel_and_mode_buttons_switch_runtime_mode_and_reset_on_reload`: `/panel` returns 6 permission mode buttons, model & workspace selects, and utility buttons; clicking `panel:mode` (`bypass`, then `plan`) updates live `permission_mode()` immediately with `（运行时）` badge; `reload_host()` resets runtime override marker back to configured default.
   - `model_switch_handles_idle_cached_evicted_new_and_busy_threads` *(pins Review Focus #2)*:
     - Switching model on a brand-new or evicted thread stores a pending override without cold-booting a session and applies it via `set_model_with_hooks` on the next wake;
     - Switching model on an idle cached thread updates `.jsonl` immediately via `set_model_with_hooks`;
     - Switching model while a run is active on that thread returns `ControlToastLevel::Warning` with `updated_panel: None` and leaves the active run intact;
     - Selecting an unknown model returns `ControlToastLevel::Warning`.
   - `workspace_switch_updates_idle_and_cold_threads_and_rejects_busy_thread`: switches to preset (ReadOnly mode), clears with `__clear__`, rejects unknown preset or busy thread.
   - `budget_view_and_panel_work_at_100_percent_budget_exhaustion`: configure `budget.json` exhausted (`100%`), invoke `/panel`, `/budget`, and `panel:view` (`budget`), assert zero LLM calls and accurate budget summary without leaking secrets.
   - `jobs_approvals_view_lists_schedule_jobs_and_pending_approvals`: seed a schedule job and a pending approval, invoke `panel:view` (`jobs_approvals`) and verify both appear with `[← 返回主面板]`.
   - `dream_action_returns_synchronously_under_100ms_and_handles_no_activity_and_force`: `panel:dream` (`auto`) with no new activity returns instant 0-Token skip toast; `panel:dream` (`force`) spawns background `run_dream` and returns sync `"🧠 已启动后台 Dreaming 整理"` toast immediately.
   - `model_and_workspace_dropdowns_sort_and_cap_at_60_items`: seed > 65 models and > 65 workspace presets, assert current model first, `scopedModels` next, total `<= 60` (and workspace ends with `__clear__`).

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p pi-daemon --test daemon_control_panel`
Expected: FAIL to compile (`load_offline_model_catalog`, `list_jobs`, `control_panel` not yet implemented).

- [ ] **Step 3: Implement offline catalog helper, `list_jobs`, and `domains/daemon/src/host/control_panel.rs`**

- `domains/coding/src/host/disk_bridge.rs`: implement `load_offline_model_catalog(config: &Config)` by constructing a `SettingsManager::new(&config.agent_dir)` snapshot + `load_provider_catalog_config` with `.with_offline(true)`, running `BuiltinProviderSet::prepare(&catalog_config)` + `ModelsPlugin::load_with_transport(providers.model_options(&catalog_config), providers.transport())` (strictly skipping `refresh_openrouter` and `refresh_radius_catalogs` and zero MCP), collecting provider/model entries + `scoped_models` + default selection. Re-export from `domains/coding/src/lib.rs`.
- `domains/coding/plugins/features/pi-plugin-schedule/src/{store.rs, lib.rs}`: add `pub fn list_jobs(store_dir: &Path) -> Result<Vec<Job>>` reading `<store_dir>/jobs.json` read-only (returning `Ok(Vec::new())` on `NotFound`).
- `domains/daemon/src/host/mod.rs` & `workspace_tool.rs`:
  - Add `configured_permission_mode: RwLock<OwnerPermissionMode>` (baseline mode from startup / reload), `runtime_mode_override: AtomicBool` (set `true` by `set_runtime_permission_mode`; restored to baseline & cleared in `reload_host()`), `log_sink: Option<Arc<dyn ChannelLogSink>>`, `pending_model_overrides: Mutex<HashMap<ThreadKey, (String, String)>>`, `pending_workspace_overrides: Mutex<HashMap<ThreadKey, Option<String>>>`, and `set_thread_workspace_readonly(&self, thread: &ThreadKey, preset_name: Option<&str>)` helper;
  - In `acquire_session_for_thread`, apply any pending workspace override (persisting `.workspace.json` in `ReadOnly` mode or removing it on clear) and any pending model override (via `session.current().set_model_with_hooks(provider.into(), model_id.into()).await`, consuming the pending entry on success);
  - Expose `pub(super) fn list_workspace_presets(&self) -> BTreeMap<String, NamedWorkspacePreset>` combining `<agent_dir>/workspaces.json` and `self.extra_presets`.
- `domains/daemon/src/host/control_panel.rs`: implement slash parser + `handle_control_action` for all actions in Spec §5.4.2; ensure `panel:dream` performs `<100ms` pre-check (`dream_lock.try_lock()`, incremental transcript scan when `!force`) and spawns background `run_dream` with a concise completion Outbox message to `thread`.
- Wire `DaemonSessionHost::handle_control_action` in `domains/daemon/src/host/host_impl.rs` and reset `runtime_mode_override` inside `reload_host()`.

- [ ] **Step 4: Run tests**

Run:
```bash
cargo test -p pi-coding load_offline_model_catalog
cargo test -p pi-plugin-schedule list_jobs
cargo test -p pi-daemon
```
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add domains/coding domains/daemon
git commit -m "feat(daemon,coding,schedule): add offline model catalog, read-only jobs listing, and host control panel"
```

---

### Task 4: Feishu WS Sleep/Network Fast Reconnect, Connectivity Probe, and Structured Logging (`pi-plugin-feishu`)

**Files:**
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/ws_client.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/outbound.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/auth.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/lib.rs`

**Interfaces:**
- Consumes: Task 1's `ChannelRuntimeContext::log` & `ChannelLogLevel`.
- Produces:
  - `FeishuWsHeartbeatOptions` (crate-internal configurable `wake_check_interval = 5s`, `wake_jump_threshold = 15s`, `pong_timeout = 15s`, plus injectable wall-clock closure for deterministic tests)
  - `pub struct FeishuProbeStep { pub name: String, pub ok: bool, pub latency_ms: u64, pub detail: String }`
  - `pub struct FeishuProbeReport { pub ok: bool, pub base_url: String, pub bot_open_id: Option<String>, pub steps: Vec<FeishuProbeStep> }`
  - `pub async fn probe_connectivity(options: &FeishuOptions, cancel: AbortSignal) -> FeishuProbeReport` (redacted; never returns `app_secret` or `tenant_access_token`)

- [ ] **Step 1: Write failing tests in `ws_client.rs` and `lib.rs`**

1. In `domains/daemon/plugins/channels/pi-plugin-feishu/src/ws_client.rs` (`mod tests`):
   - `pong_timeout_triggers_early_reconnect_and_refetches_endpoint`: Mock WS server sets `PingInterval = 10.0` (10s, so `2 * PingInterval = 20s`), configure `pong_timeout = 80ms`, drop client ping without sending pong; assert client disconnects, logs `[feishu.ws]`, and re-requests `/callback/ws/endpoint` in `< 1s` (proving it does NOT wait 20s).
   - `wall_clock_jump_triggers_immediate_probe_ping_and_reconnect_when_unanswered`: Inject a mock wall-clock advancing `+30s` on the 2nd check with `wake_check_interval = 20ms`, `wake_jump_threshold = 15s`, `pong_timeout = 80ms`, `PingInterval = 60.0`; assert client immediately sends a probe `ping` frame, logs `"wall-clock jump detected; probing connection"`, and reconnects if unanswered within `80ms`.
   - `valid_data_frame_clears_pending_pong_deadline`: Verify receiving a `pong` or valid data frame clears `pong_deadline` and keeps the connection alive.
2. In `domains/daemon/plugins/channels/pi-plugin-feishu/src/lib.rs` (`mod tests`):
   - `probe_connectivity_reports_token_bot_info_and_ws_endpoint_without_leaking_secrets`: Against a local mock HTTP server implementing `/open-apis/auth/v3/tenant_access_token/internal`, `/open-apis/bot/v3/info`, and `/callback/ws/endpoint`, assert `report.ok == true`, `report.bot_open_id == Some("ou_bot_probe")`, 3 steps with latencies, and serialized JSON contains neither `app_secret` nor `t-mock-token`.
   - `probe_connectivity_reports_missing_scope_or_auth_failure_cleanly`: Return API error on `/bot/v3/info`, assert `report.ok == false` with actionable detail and zero secret leakage.

- [ ] **Step 2: Run Feishu plugin unit tests to verify they fail**

Run: `cargo test -p pi-plugin-feishu pong_timeout_triggers_early_reconnect`
Expected: FAIL (new heartbeat options and `probe_connectivity` do not exist yet).

- [ ] **Step 3: Implement WS sleep/pong fast reconnect, `ChannelRuntimeContext::log` instrumentation, and `probe_connectivity`**

- In `ws_client.rs`:
  - Add `WsHeartbeatOptions` and pass an optional `ChannelRuntimeContext` (or `Arc<dyn ChannelLogSink>`) into `run_feishu_ws_loop` / `run_ws_session`;
  - Maintain `last_wall_clock: SystemTime`, `wake_tick` interval (`5s`), and `pong_deadline: Option<Instant>`;
  - On `wake_tick`: compute elapsed wall clock; if `> wake_jump_threshold` (15s), emit `Warn` log `[feishu.ws] wall-clock jump detected; probing connection`, send `build_ping_frame(service_id)`, and arm `pong_deadline = Some(Instant::now() + pong_timeout.min(ping_interval))`; update `last_wall_clock`;
  - On regular `ping_sleep`: send ping and arm `pong_deadline = Some(Instant::now() + pong_timeout.min(ping_interval))`;
  - Add `pong_timeout_sleep` arm to `tokio::select!`: on expiry log `[feishu.ws] ping pong timeout; reconnecting`, send close frame, return `SessionExit::Reconnect`;
  - Clear `pong_deadline = None` on `MESSAGE_TYPE_PONG` or any decoded `FRAME_METHOD_DATA` frame;
  - Log connect, reconnect, and graceful cancel drain events.
- In `outbound.rs`: hold optional `Arc<dyn ChannelLogSink>` (wired when `start()` receives `ChannelRuntimeContext`) and log CardKit→PATCH fallbacks, rate-limit retries (`429`/`99991400`), `230071`/`230072` fallback, and permanent errors (using `auth.redact_text`).
- In `lib.rs` (using `auth.rs` + `ws_client::fetch_ws_endpoint`): implement `pub async fn probe_connectivity(options: &FeishuOptions, cancel: AbortSignal) -> FeishuProbeReport` probing (1) `tenant_access_token`, (2) `bot/v3/info` (extracting `bot_open_id`), and (3) `/callback/ws/endpoint`, redacting all errors via `FeishuAuthClient::redact_text`.

- [ ] **Step 4: Run Feishu plugin unit tests**

Run: `cargo test -p pi-plugin-feishu --lib`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add domains/daemon/plugins/channels/pi-plugin-feishu/src
git commit -m "feat(feishu): add WS sleep/pong fast reconnect, connectivity probe, and ChannelLogSink logging"
```

---

### Task 5: Feishu Schema 2.0 Control Panel Rendering, Command/Callback Routing, and Mock E2E (`pi-plugin-feishu`, `domains/daemon`)

**Files:**
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/lib.rs` (`capabilities().control_panel = true`)
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/cards.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/outbound.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/src/inbound.rs`
- Modify: `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`

**Interfaces:**
- Consumes: Task 1–4 `ControlPanel`, `ControlPanelRow`, `ControlAction::{Command, PanelAction}`, `InboxReceipt.sync_reply`, `OutboundDelivery.control_panel`, `DaemonSessionRunner::handle_control_action`.
- Produces:
  - `FeishuChannelPlugin::capabilities().control_panel == true`
  - `cards::build_control_panel_card_json(thread: &ThreadKey, panel: &ControlPanel) -> Value` (Schema 2.0 `column_set` 3-up button rows + `select_static` dropdowns with `behaviors: [{ "type": "callback", "value": { "kind": "panel", ... } }]`)
  - Inbound text/post slash shortcuts (`/panel`, `/status`, `/mode`, `/model`, `/workspace`, `/budget`, `/dream`, `/approvals`, `/jobs`, `/help`) → `ControlAction::Command`
  - Inbound `card.action.trigger` with `kind == "panel"` reading `event.action.option` (for `select_static`) or `action.value.value` (for buttons) → `ControlAction::PanelAction`, returning `{ "toast": ..., "card"?: { "type": "raw", "data": ... } }` synchronously

- [ ] **Step 1: Write failing unit tests in `cards.rs`, `inbound.rs`, `outbound.rs`, and full offline Mock Feishu E2E tests in `feishu_mock_e2e.rs`**

1. In `cards.rs` (`mod tests`): `build_control_panel_card_json_renders_schema_2_column_set_and_select_static` — assert `schema == "2.0"`, `config.update_multi == true`, 6 buttons split into 2 `column_set` rows of 3 columns, active button has `type == "primary"` and `"✓ "` prefix, `select_static` has `initial_option`, `placeholder`, `options`, and `behaviors[0].value.kind == "panel"`.
2. In `inbound.rs` (`mod tests`):
   - `parse_control_shortcut_recognizes_all_panel_slash_commands_and_preserves_stop_adopt` (tests `/panel`, `/STATUS`, `/mode bypass`, `/model openai/gpt-5`, `/workspace pi-rs`, `/budget`, `/dream force`, `/approvals`, `/jobs`, `/help`, `/stop`, `/adopt sess-1`, and ensures normal `/unknown` still goes to `Prompt`).
   - `panel_card_callback_extracts_select_static_option_and_returns_in_place_card_update` *(pins Review Focus #3)*: simulate Feishu `card.action.trigger` with `event.action.option = "openai/gpt-5"` and `action.value = { "kind": "panel", "action_id": "panel:model", ... }`; mock `InboxSink` returns `sync_reply` with toast + updated panel; assert returned WS ACK JSON has both `toast` and `card.data.schema == "2.0"`.
   - `panel_card_callback_with_toast_only_omits_card_field` *(pins Review Focus #2 & #3)*: mock returns `sync_reply` with `updated_panel: None` (busy thread) or `InboxReceipt::ignored()` (non-Owner); assert WS ACK JSON has `toast` and `data_json.get("card").is_none()`.
3. In `outbound.rs` (`mod tests`): `deliver_control_panel_sends_single_schema_2_card_without_streaming`.
4. In `domains/daemon/plugins/channels/pi-plugin-feishu/tests/feishu_mock_e2e.rs`:
   - `feishu_mock_e2e_control_panel_full_lifecycle`: Drive a real `DaemonEngine` + `DaemonSessionRunner` + `FeishuChannelPlugin` against the mock Feishu HTTP/WS server with a scripted provider (asserting `0` LLM calls for all control panel flows):
     1. Owner sends `/panel` → receives Schema 2.0 interactive panel card (`0` LLM calls);
     2. Owner clicks `panel:mode` (`bypass` then `auto`) → receives `<3s` sync toast + in-place updated card, subsequent tool call obeys new mode;
     3. Owner selects model & workspace via `select_static` (`event.action.option`) → receives `<3s` sync toast + updated card; while a scripted run is in flight, clicking model/workspace switch returns warning toast with NO `card` field and does not disrupt the run;
     4. With budget exhausted at `100%`, `/panel`, `/budget`, and clicking `panel:view` (`budget`) still respond immediately;
     5. Clicking `panel:dream` (`auto`) returns `<3s` sync response without blocking WS ACK;
     6. Non-Owner clicking any panel button or dropdown returns warning toast with NO `card` field and zero state change.

- [ ] **Step 2: Run Feishu tests to verify they fail**

Run: `cargo test -p pi-plugin-feishu build_control_panel_card_json`
Expected: FAIL (`build_control_panel_card_json` undefined).

- [ ] **Step 3: Implement Schema 2.0 control panel rendering, outbound delivery branch, and inbound slash/callback routing**

- `lib.rs`: set `control_panel: true` in `FeishuChannelPlugin::capabilities()`.
- `cards.rs`: implement `build_control_panel_card_json(thread: &ThreadKey, panel: &ControlPanel) -> Value` using Schema 2.0 `markdown`, `hr`, `column_set` (chunked at 3 buttons per row with `flex_mode: "bisect"` / weighted columns), and `select_static` (`placeholder`, `initial_option`, `options`, `behaviors: [{ "type": "callback", "value": ... }]`).
- `outbound.rs`: in `deliver()`, when `delivery.control_panel.as_ref()` is `Some(panel)`, send a single standalone interactive card built by `build_control_panel_card_json(&delivery.target, panel)` (no CardKit streaming session, no Markdown chunking).
- `inbound.rs`:
  - Update `parse_control_shortcut` to keep `/stop` and `/adopt` unchanged and map `/panel`, `/status`, `/mode`, `/model`, `/workspace`, `/budget`, `/dream`, `/approvals`, `/jobs`, `/help` (matching exact command token or `<cmd> <args>`, case-insensitive) to `ControlAction::Command { command }`;
  - Update `FeishuCardAction` deserialization to include `#[serde(default)] option: Option<String>`;
  - In `handle_card_action_trigger`, add `"panel"` match arm: extract `action_id` and `value = action.option.or_else(|| action_value.get("value").and_then(Value::as_str).map(str::to_owned))`, admit `ControlAction::PanelAction { action_id, value }`, and map `InboxReceipt.sync_reply` to `{ "toast": ..., "card"?: ... }` (omitting `"card"` whenever `updated_panel.is_none()` or `receipt.ignored`).

- [ ] **Step 4: Run Feishu unit tests, Mock E2E, and `feishu-cdylib` build**

Run:
```bash
cargo test -p pi-plugin-feishu
cargo build -p pi-plugin-feishu --features native --example feishu-cdylib
cargo test -p pi --test dependency_graph
```
Expected: All PASS (zero `pi-daemon`/`pi-coding` in `pi-plugin-feishu` production deps).

- [ ] **Step 5: Commit**

```bash
git add domains/daemon/plugins/channels/pi-plugin-feishu
git commit -m "feat(feishu): render Schema 2.0 ControlPanel cards and route slash/callback panel actions"
```

---

### Task 6: Dual-Platform OS Service Management (`launchd` + `systemd --user`) and `--service-managed` Lifecycle (`apps/pi-cli`)

**Files:**
- Create: `apps/pi-cli/src/commands/daemon_service.rs`
- Modify: `apps/pi-cli/src/cli/args.rs`
- Modify: `apps/pi-cli/src/commands/mod.rs`
- Modify: `apps/pi-cli/src/commands/daemon.rs`

**Interfaces:**
- Consumes: `DaemonIpcClient`, `PrivateDaemonDir`, `EXIT_FATAL_STORAGE` (`78`), `EXIT_ALREADY_RUNNING` (`75`), `EXIT_INSECURE_PATH` (`77`), `EXIT_INVALID_INPUT` (`64`), `DaemonLogWriter` (from Task 2).
- Produces:
  - CLI subcommands:
    - `pi daemon service install [--permission-mode <m>] [--idle-ttl-ms <ms>] [--json]`
    - `pi daemon service uninstall [--json]`
    - `pi daemon service start [--json]`
    - `pi daemon service restart [--json]`
    - `pi daemon service status [--json]`
    - `pi daemon start [--direct] ...` (auto-delegates to installed OS service unless `--direct`)
    - `pi daemon run --service-managed` (hidden/internal flag for `launchd`)
  - Pure testable functions in `apps/pi-cli/src/commands/daemon_service.rs`:
    - `ServiceSpec::for_agent_dir(agent_dir: &Path, default_agent_dir: Option<&Path>) -> ServiceSpec` (produces macOS label `io.pi-rs.daemon[.8hex]` + plist path, Linux unit `pi-daemon[-8hex].service` + unit path)
    - `render_launchd_plist(params: &ServiceInstallParams) -> String`
    - `render_systemd_unit(params: &ServiceInstallParams) -> String`
    - `write_private_service_file(path: &Path, contents: &str) -> Result<(), String>` (non-symlink, `0600`)
    - `service_error_path(agent_dir: &Path) -> PathBuf`, `write_service_error(...)`, `read_service_error(...)`, `clear_service_error(...)`
    - `handle_service_managed_exit(agent_dir: &Path, err: &DaemonError, secrets: &[String]) -> i32` (writes redacted `service-error.txt` and returns `0` for `64`/`75`/`77`/`78` on macOS, preserving crash restarts on transient/panic exits)

- [ ] **Step 1: Write failing unit tests in `apps/pi-cli/src/commands/daemon_service.rs`**

1. `service_spec_uses_canonical_name_for_default_and_8_hex_hash_for_custom_agent_dir`: verify default `~/.pi/agent` → `io.pi-rs.daemon` / `pi-daemon.service`, custom dir → `io.pi-rs.daemon.<8hex>` / `pi-daemon-<8hex>.service`, and two distinct custom dirs never collide.
2. `render_launchd_plist_escapes_xml_paths_with_spaces_and_never_embeds_secrets` *(pins Review Focus #4)*: pass executable & agent dir containing spaces and `& < >`, pass ambient env map containing `PATH`, `HOME`, `LANG`, `FEISHU_APP_SECRET=sec123`, `PI_DAEMON_WEBHOOK_SECRET=wh123`, `OPENAI_API_KEY=sk-abc`; assert generated plist includes `--service-managed`, `<key>ThrottleInterval</key><integer>30</integer>`, `<key>SuccessfulExit</key><false/>`, escaped `&amp;`, and contains NONE of `sec123`, `wh123`, `sk-abc`, `FEISHU_APP_SECRET`, `PI_DAEMON_WEBHOOK_SECRET`, `OPENAI_API_KEY`.
3. `render_systemd_unit_quotes_paths_with_spaces_includes_restart_prevent_exit_status_and_omits_secrets` *(pins Review Focus #4)*: assert `RestartPreventExitStatus=64 75 77 78`, `Restart=on-failure`, `RestartSec=3`, properly quoted `ExecStart=` for paths with spaces, and zero secret env vars.
4. `write_private_service_file_refuses_symlinks_and_sets_0600` *(pins Review Focus #4)*.
5. `service_managed_fatal_exit_writes_redacted_service_error_and_exits_zero_then_clears_on_recovery` *(pins Review Focus #5)*: assert exit codes `64`, `75`, `77`, `78` write redacted `0600` `service-error.txt` and return `0` under `--service-managed` (for macOS launchd), while transient error returns non-zero; assert `clear_service_error` removes `service-error.txt`.
6. `parse_linger_status_detects_no_and_emits_loginctl_hint`: test `"Linger=no\n"` → warns with `loginctl enable-linger <user>`, `"Linger=yes\n"` → ok.
7. `cli_parses_daemon_service_subcommands_and_start_direct_and_run_service_managed`.

- [ ] **Step 2: Run CLI unit tests to verify they fail**

Run: `cargo test -p pi-cli daemon_service`
Expected: FAIL (`daemon_service` module and CLI variants not yet added).

- [ ] **Step 3: Implement `daemon_service.rs` and wire single-writer startup + OS service delegation in `daemon.rs`**

- Add `DaemonCommand::Service { command: DaemonServiceCommand }`, `DaemonCommand::Start { direct, .. }`, and `DaemonCommand::Run { service_managed, .. }` in `apps/pi-cli/src/cli/args.rs`.
- Create `apps/pi-cli/src/commands/daemon_service.rs` implementing:
  - `ServiceSpec`, XML-safe `render_launchd_plist`, systemd-quoted `render_systemd_unit`, `0600` non-symlink atomic write, `service-error.txt` read/write/clear;
  - `run_service_install`: detect running unmanaged daemon via `DaemonIpcClient::status` → gracefully `client.stop()` and wait up to 5s for `daemon.lock` release; detect if `FEISHU_APP_SECRET` env var is relied upon and print recommendation to use `0600` `channels.json`; install plist + `launchctl bootout` + `launchctl bootstrap` on macOS, or unit + `systemctl --user daemon-reload` + `enable --now` + `loginctl show-user` Linger warning (graceful unit-only fallback if no systemd user D-Bus) on Linux;
  - `run_service_start`, `run_service_restart`, `run_service_uninstall`, `run_service_status` (surfacing installed path, binary match, running PID, `Linger` on Linux, and `service-error.txt` if present).
- Update `apps/pi-cli/src/commands/daemon.rs`:
  - In `run_start`: if `!direct` and an OS service is installed for `config.agent_dir`, delegate to `daemon_service::run_service_start` instead of spawning an unmanaged child;
  - When `run_start` does spawn a direct child, stop passing open `daemon.log` FDs as child stdout/stderr — instead attach child stderr to a bounded pipe read during the startup wait loop (capturing early-exit/panic diagnostics for the user) and drop it once `daemon.sock` is ready, ensuring `DaemonLogWriter` inside `run_single_daemon_worker` is the **sole writer/rotator** of `daemon.log`;
  - In `run_single_daemon_worker`: initialize `Arc<DaemonLogWriter>`, register known secrets (`channels.json` `app_secret`, `webhook_secret`), wire into both `DaemonSessionRunner::with_log_sink` and `DaemonEngineOptions.log_writer`, clear `service-error.txt` upon successful `DaemonEngine::bind_with_dir`, and in `run_foreground` apply `handle_service_managed_exit` when `service_managed == true` on macOS.

- [ ] **Step 4: Run CLI tests**

Run: `cargo test -p pi-cli daemon`
Expected: All PASS (including existing daemon CLI tests + all new `daemon_service` tests).

- [ ] **Step 5: Commit**

```bash
git add apps/pi-cli/src/cli/args.rs apps/pi-cli/src/commands/mod.rs apps/pi-cli/src/commands/daemon.rs apps/pi-cli/src/commands/daemon_service.rs
git commit -m "feat(pi-cli): add launchd and systemd --user daemon service management and single-writer logging"
```

---

### Task 7: `pi daemon logs`, `pi daemon doctor [--online] [--json]`, Docs, and Full Workspace Verification

**Files:**
- Create: `apps/pi-cli/src/commands/daemon_ops.rs`
- Modify: `apps/pi-cli/src/cli/args.rs` (`DaemonCommand::Logs`, `DaemonCommand::Doctor`)
- Modify: `apps/pi-cli/src/commands/mod.rs`
- Modify: `apps/pi-cli/src/commands/daemon.rs`
- Modify: `docs/architecture.md`
- Modify: `apps/pi-cli/README.md`

**Interfaces:**
- Consumes: Task 2 `DaemonLogWriter`, Task 3 `pi_coding::load_offline_model_catalog`, Task 4 `pi_plugin_feishu::probe_connectivity`, Task 6 `daemon_service::inspect_service_status` & `read_service_error`, `DaemonIpcClient`, `DaemonStore`, `BudgetService`.
- Produces:
  - `pi daemon logs [-n <lines>] [-f|--follow]` (default `100` lines; inode + byte-offset rotation-aware tailing)
  - `pi daemon doctor [--online] [--json]` returning structured `DoctorReport { overall: CheckLevel, checks: Vec<DoctorCheck> }` covering all 7 offline checks + optional `--online` Feishu probe, exit code `0` when no `Fail`, `1` when any check is `Fail`.

- [ ] **Step 1: Write failing tests in `apps/pi-cli/src/commands/daemon_ops.rs`**

1. `tail_last_n_lines_handles_missing_empty_and_multibyte_utf8_logs`
2. `follow_log_stream_continues_seamlessly_across_rotation_and_truncation` *(pins Review Focus #1)*: spawn a writer task using `DaemonLogWriter` with tiny `max_bytes = 128` that rotates `daemon.log` 3 times while `follow_log_stream` reads into a buffer (also include a line with invalid UTF-8 bytes to verify lossy non-panicking handling); assert every post-rotation line is emitted without hanging.
3. `doctor_offline_reports_all_7_checks_and_surfaces_service_error_and_budget_thresholds` *(pins Review Focus #5)*:
   - Run `collect_doctor_report(agent_dir, config, false)` against a temp agent dir with valid `0700` daemon dir, `0600` `channels.json`, valid SQLite `state.db`, `models.json`, `budget.json` at `85%` (assert `Warn`), and a `service-error.txt` (assert `Fail` or `Warn` mentioning the error);
   - Assert exactly 7 offline check IDs (`permissions`, `channels_config`, `state_db`, `budget`, `models`, `os_service`, `runtime_process`), valid JSON serialization, and ZERO occurrence of `app_secret` anywhere in JSON or rendered text.
4. `doctor_online_probes_mock_feishu_and_returns_bot_open_id_redacted`: configure `channels.json` pointing `domain` to a local mock Feishu server, run `collect_doctor_report(..., true)`, assert `feishu_online` check is `Pass`, contains `ou_bot_doctor`, and never contains `app_secret` or `tenant_access_token`.

- [ ] **Step 2: Run CLI tests to verify they fail**

Run: `cargo test -p pi-cli daemon_ops`
Expected: FAIL (`daemon_ops` module not yet implemented).

- [ ] **Step 3: Implement `daemon_ops.rs`, wire CLI commands, and update docs**

- Add `DaemonCommand::Logs { lines: usize, follow: bool }` (`-n`, default `100`, `-f`/`--follow`) and `DaemonCommand::Doctor { online: bool, json: bool }` to `apps/pi-cli/src/cli/args.rs` and dispatch from `apps/pi-cli/src/commands/daemon.rs`.
- Implement `apps/pi-cli/src/commands/daemon_ops.rs`:
  - `read_last_n_lines(path: &Path, lines: usize)` (lossy UTF-8, bounded tail read);
  - `follow_log_stream(path: &Path, initial_lines: usize, out: &mut dyn Write, cancel: AbortSignal)` polling every 150ms, tracking `(dev, ino)` (Unix) and `offset` so file rename/rotation or truncation reopens `path` cleanly from offset 0;
  - `collect_doctor_report(config: &pi_coding::Config, online: bool)`: executes all 7 offline checks in `<1s` (never touching network):
    1. `permissions`: `<agent_dir>/daemon` (`0700`), `daemon/home` (`0700`), `daemon.log` (`0600`);
    2. `channels_config`: `channels.json` existence, non-symlink, `0600`, valid JSON, `appSecret`/`appSecretEnv` resolvable (never echoing plaintext);
    3. `state_db`: SQLite `PRAGMA quick_check`, `schema_version`, paired owners count;
    4. `budget`: validate `budget.json` / `budget.db` if present, report cycle usage (`>= 80%` → `Warn`, `>= 100%` → `Warn` noting circuit breaker);
    5. `models`: `pi_coding::load_offline_model_catalog(config)` verifying default model & diagnostics;
    6. `os_service`: `daemon_service::inspect_service_status(...)` (installed, binary path exists & matches current exe, Linux `Linger`, `service-error.txt`);
    7. `runtime_process`: `DaemonIpcClient::status()` (PID, uptime, active channels, pending approvals, dead letters);
    8. Optional `--online`: `pi_plugin_feishu::probe_connectivity(&feishu_opts, cancel)`.
- Update `docs/architecture.md` (Channel ABI v4, SQLite v4, `DaemonLogWriter`, synchronous control panel path, OS service lifecycle) and `apps/pi-cli/README.md` (document `pi daemon service`, `logs`, `doctor`, and Feishu `/panel` + slash shortcuts).

- [ ] **Step 4: Run targeted CLI tests, then full workspace gates (required because public Channel ABI & SQLite schema changed)**

Run:
```bash
cargo test -p pi-cli daemon_ops
cargo build -p pi-plugin-feishu --features native --example feishu-cdylib
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
git diff --check
```
Expected: All commands exit `0` with zero warnings and zero test failures.

- [ ] **Step 5: Commit**

```bash
git add apps/pi-cli docs/architecture.md apps/pi-cli/README.md
git commit -m "feat(pi-cli): add pi daemon logs, doctor, and Project A documentation"
```
