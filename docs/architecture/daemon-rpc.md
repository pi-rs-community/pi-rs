# Daemon, RPC v2, ACP & Remote Gateway

## Protocol & Hosting Crates

| Crate | Purpose |
| --- | --- |
| `crates/pi-rpc` | Versioned JSON-RPC / NDJSON protocol (`v2` framing + `schemars` schema export), bidirectional session command/event bridge over stdin/stdout, Unix sockets, or WebSockets |
| `crates/pi-acp` | Agent Client Protocol (ACP) adapter driving `Session` via `EventRingBuffer` lossless cursors, including NAPI `js_host` extension support |
| `domains/daemon` (`pi-daemon`) | Always-on multi-session supervisor hosting Unix domain socket IPC (`daemon.sock`), optional remote WSS gateway (`/v1/ws`), pairing/device auth, proactive signal router, scheduled jobs, and `ChannelPlugin` adapters |
| `domains/daemon/store` (`pi-daemon-store`) | SQLite-backed daemon state store (`<agent_dir>/daemon/state.db`) for durable inbox/outbox, paired devices, remote WS tickets/blobs, signal state, approvals, and channel cursors |
| `domains/daemon/channel-sdk` (`pi-channel-sdk`) | `ChannelPlugin` SPI for messaging platforms (e.g. `domains/daemon/plugins/channels/pi-plugin-feishu`) |

## Unified Transport & Remote Attach

- **Same Runtime Everywhere:** `pi daemon run` creates sessions through `ProductSessionFactory`
  (identical to `pi` CLI) with `LeaseHolderKind::Daemon` and optional NAPI `js_host` wiring when
  launched through `packages/pi` with JS/TS extensions configured.
- **Live Remote TUI Attach (`pi attach`):** `pi-tui-runtime` communicates over `SessionPort`.
  Local CLI sessions implement `LocalSessionPort`; remote daemon and WSS gateway sessions implement
  `RpcClientSessionPort` over `daemon.sock` or `WSS /v1/ws`, rendering identical Markdown, Tidy,
  Starline, approval prompts, and tool presentation cards.
- **Backpressure & Isolation:** Every attached RPC/ACP/WS client subscribes to the session's
  `EventRingBuffer` with an independent `SessionEventCursor`. Slow remote WebSocket clients apply
  bounded backpressure or drop cleanly without leaking file descriptors or blocking local turns.

## Native-First Daemon Subcommands

One-shot control commands (`pi daemon status/stop/reload/pair/devices/handoff/worktree/dream/logs/doctor/signals`,
`pi daemon pair --device [--role owner|approver|observer] [--allow-admin-pair]`,
`pi daemon service install/start/restart/status/uninstall`, `pi approve`, `pi reject`) fast-path
directly to the opt-in `pi-daemon` native Rust binary without starting Node.js, while long-running
`pi daemon run` / `pi daemon start` activates NAPI `js_host` only when JS/TS extensions are configured.
