# pi-daemon

`pi-daemon` is the Always-On Daemon domain crate (`domains/daemon`).

It builds on the domain-neutral persistence and channel SPI crates [`pi-daemon-store`](store/Cargo.toml)
(`storage`, `inbox`, `signals`, `memory`, `outbox`, and `remote_auth` backed by `<agent_dir>/daemon/state.db`)
and [`pi-channel-sdk`](channel-sdk/Cargo.toml), composing them with [`pi-coding`](../coding/Cargo.toml) and
[`pi-plugin-memory`](../../plugins/features/pi-plugin-memory/Cargo.toml) under `host/` (**public
exports** vs crate-internal components):

- **Public:** `DaemonSessionRunner` (plus backward-compatible `CodingDaemonSessionRunner` type alias, `ActiveDaemonSessionInfo`, `DaemonClaimOutcome`, `DEFAULT_DAEMON_SESSION_IDLE_TTL`) implementing `DaemonSessionHost`, alongside Wiki Dreaming status and action helpers (`DreamRunRequest`, `WikiDreamActionResult`, `WikiDreamStatusSnapshot`, `build_wiki_status_snapshot`, `apply_staging_run_in_store`, `discard_staging_run_in_store`, `rollback_wiki_in_store`)
- **Public:** `CodingTimerSource` bridging `<agent_dir>/schedule` and trusted `<repo>/.pi/schedule` stores into `GlobalTimerTicker`
- **Public:** `ManagedWorktreeService`, `ManagedWorktree`, `WorkspaceEnterTool` (`WORKSPACE_ENTER_TOOL_NAME`), and `WorkspaceEnterMode` for lazy `read_only` / `isolated_worktree` repository access
- **Internal (`host/persona`):** initializes `0700`/`0600` `<agent_dir>/daemon/home` (`instructions.md` and optional `playbooks/`) via public `DaemonHomeMemory`, sanitizes read-only `SOUL.md`/`USER.md` + frozen `instructions.md` into the session prefix, and disables `pi-plugin-memory`'s `"hermes"` provider in Daemon sessions while `WikiMemoryStore` (`<agent_dir>/memory/wiki-store/`, auto-migrating legacy `daemon/home/{index.md, notes/}` losslessly into `rev-000001`) owns shared Always-On Wiki knowledge
- **Internal (`host/wakeup_prompt`):** `DaemonSessionPlugin` & `DaemonLiveApprovalGatePlugin` reshaping the base system prompt into a lean Always-On prefix (stripping TUI `<docs>` wakeup tax & static `<cwd>`, freezing the `<daemon_runtime>` three-outcomes contract ahead of `<soul>`/`<user_profile>`/`<daemon_instructions>`), assembling per-wake context (`## Active Wake Context`, read-only Wiki `index.md` <= `maxIndexBytes`, pending `inbox-notes/`, SQLite 48h `reported` ledger + `TaskCheckpoint`, and `<untrusted_signal>` fences / signal playbooks), registering `outbox_send`, `checkpoint_save`, `wiki_note_save`, and `channel_thread_context`, and forwarding live progress events
- **Internal (`host/tool_fence`):** `DaemonBoundTool`, `DaemonDynamicScheduleTool`, `DaemonDynamicThreadContextTool`, `DaemonDynamicWikiNoteSaveTool`, and `check_daemon_tool_confinement` for live workspace/root rebinding, read-only published Wiki mounts (readable even in `read_only` workspaces), `wiki_note_save` policy gating (disabled in `Plan` mode and untrusted signal wakes), and constitutional write protection for `instructions.md`, `signals.json`, and `playbooks/**`
- **Internal (`host/dreaming_runner`, exposed via `DaemonSessionRunner`):** thin Daemon adapter over `pi-plugin-memory`'s `DreamService` (`DaemonDreamHostFactory`, `DaemonDreamObserver`, `AutoDreamGate`), delegating Three-Gate scheduling, unified `<store_dir>/dream-state.json` persistence, and zero-shell Map-Reduce execution to `pi-plugin-memory` while owning daemon-only side effects (`BudgetService` cooldown integration, >7d `task_checkpoints` pruning, Feishu `/panel` Digest & Review approval cards, and Dreaming/Wiki IPC actions)
- **Internal (`host/control_panel` & `host/risk_classifier`):** synchronous zero-Token `/panel` and slash-command execution (`handle_control_action`), plus optional fail-closed `DaemonLlmRiskClassifier` (`AsyncRiskClassifier`) for ambiguous `Auto`-mode side effects

First-party Always-On Daemon plugins live under `plugins/` inside this domain:

- [`plugins/channels/pi-plugin-feishu`](plugins/channels/pi-plugin-feishu/Cargo.toml): pure-Rust Feishu/Lark `ChannelPlugin` (outbound WebSocket `pbbp2`, passive `watch_groups` `ObservedSignal` observation, Schema 2.0 `/panel` & approval cards, CardKit v1 streaming + `PATCH` fallback, and attachment delivery)
- [`plugins/features/pi-plugin-schedule`](plugins/features/pi-plugin-schedule/Cargo.toml): persistent cron/interval/once job scheduler backed by `jiff` IANA timezones and owned 5-field POSIX cron matching

`domains/coding` (`pi-coding`) stays completely decoupled from `pi-daemon` and `pi-daemon-store` (enforced by [`crates/pi/tests/integration/dependency_graph.rs`](../../crates/pi/tests/integration/dependency_graph.rs)).
