# Session Spine & Storage Architecture

## Crate Responsibilities

| Crate | Purpose |
| --- | --- |
| `crates/pi-session-core` | Storage-agnostic Pi v4 wire schema (`SessionHeader`, `SessionMutation`, `SessionRecord`, `SessionEntry`), in-memory tree/lane `SessionState`, `SessionJournal` & `SessionRepository` traits, and v4 JSONL codec |
| `crates/pi-session` | Live `Session` / `SessionManager` lifecycle, `EventRingBuffer` fanout, durable queues, compaction orchestration, generation transitions, fork/branch navigation, and crash-safe recovery reduction |
| `crates/pi-session-store` | Local persistence adapters: `sqlite` feature for the primary WAL-backed SQLite repository (`<agent_dir>/sessions.db`), atomic writer leases (`LeaseHolderKind::{Cli, Rpc, Daemon}`), isolated child sessions, and lazy one-time auto-import of legacy `.jsonl` sessions; `jsonl` (default feature) for local `.jsonl` Pi v4 journals (`SyncPolicy::{Strict, Boundary}`), torn-tail repair, atomic fork staging, and non-destructive v1/v2/v3 session import |

## Storage & Materialization Invariants

1. **Lazy First-Response Materialization:** Creating a `Session` keeps state in memory until the
   first user or assistant message (`message_end`). Quitting before prompting or running shell-only
   commands leaves no empty resume entry on disk.
2. **Primary SQLite Repository + JSONL Interop:** `ProductSessionFactory::sqlite_session_repository`
   opens `<agent_dir>/sessions.db` in WAL mode with lease enforcement (`LeaseHolderKind`) and runs a
   one-time import of legacy `<agent_dir>/sessions/**/*.jsonl` files. Explicit `.jsonl` locators
   continue to open directly via `pi-session-store`'s `jsonl` adapter for Pi v4 interchange and `/export` / `/import`.
3. **Tree & Lane Semantics:** Every entry records `(id, seq, parent_id, lane)` so branches, forks,
   and subagent isolated sessions (`isolated_parent_key`) remain cleanly separated. `SessionState`
   repairs dangling assistant tool calls before every provider request.
4. **Compaction:** Compaction commits a `CompactionEntry` checkpoint (`summary`,
   `first_kept_entry_id`, `retained_tail`, `tokens_before`) without mutating historical entries,
   preserving full replay auditability and fast branch tail projection.

## `EventRingBuffer` Fanout

`crates/pi-session/src/ring_buffer.rs` provides one 4,096-slot bounded circular buffer storing
`Arc<SessionStreamEvent>`:

- **`CursorDeliveryMode::LosslessBackpressured { high_watermark }`:** Used by `pi-rpc`, `pi-acp`,
  `--json`, and programmatic SDK subscribers. Never drops events; applies async backpressure when
  slow consumers reach `high_watermark` and preserves startup overflow across generation reloads.
- **`CursorDeliveryMode::LossyUiReset`:** Used by interactive TUI frontends. Never stalls the agent
  loop; if lapped beyond 4,096 events, fast-forwards to head and delivers
  `SessionStreamUpdate::Reset { snapshot }` with the latest immutable `Arc<AgentSessionSnapshot>`.
