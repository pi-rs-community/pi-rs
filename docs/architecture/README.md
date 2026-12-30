# pi-rs 2.0 Architecture Overview

`pi-rs` is a plugin-first, generation-based Rust implementation of the Pi coding agent platform.
Every frontend mode—interactive fullscreen TUI (`pi`), one-shot `--print`, NDJSON (`--json`),
bidirectional stdin/stdout RPC (`--mode rpc`), Agent Client Protocol (`--acp`), and the
always-on multi-channel daemon (`pi daemon` + `pi attach`)—executes against the same core runtime
and session spine.

## Modular Architecture Guides

| Document | Scope |
| --- | --- |
| [Engine & Contracts](engine.md) | `pi-core`, `pi-plugin`, `pi-agent`, `pi-shell`, `StreamAssembler`, `ShellLexer`, generation swaps |
| [Session & Storage](session.md) | `pi-session-core`, `pi-session`, `pi-session-store` (`sqlite` WAL + leases & `jsonl` Pi v4 codec), compaction |
| [Daemon, RPC v2 & ACP](daemon-rpc.md) | `pi-rpc` v2 framing, `EventRingBuffer` cursors, `pi-daemon`, `pi-acp`, channel plugins, remote attach |
| [TUI & Rendering](tui.md) | `pi-tui-sdk`, `pi-tui-kit`, `pi-markdown`, `pi-tui-runtime`, `apps/pi-cli`, `Presentation` IR, `Tidy`/`Starline` |
| [Plugins, JS Host & Memory](plugins.md) | Stable C-ABI v1 (`pi-plugin-abi`), slimmed NAPI JS host, `WorkspaceGenerationCache`, Wiki + Hermes memory, `session-search`, lazy `skills` |
| [ADR 0001: pi-rs 2.0 Platform Architecture](../adr/0001-pi-rs-2.0-platform-architecture.md) | Rationale and trade-offs for the 2.0 platform overhaul |

## Layered Dependency Topology

Dependencies strictly point inward—zero upward edges from core crates into products or frontends,
enforced automatically by `crates/pi/tests/integration/dependency_graph.rs` and `deny.toml`:

```text
Frontends & Binaries
  apps/pi-cli (thin terminal shell), apps/pi-daemon (opt-in daemon CLI), apps/pi-eval (eval CLI), apps/pi-launcher
  bindings/pi-napi + packages/pi (optional Node/NAPI JS/TS extension host)
        │
        ▼
Product Domains
  domains/coding (pi-coding: workspace, settings, WorkspaceGenerationCache, coding tools, mux)
  domains/daemon (pi-daemon: state.db store, channel SDK, Feishu/schedule/gateway/WSS attach)
        │
        ▼
Shared TUI, Evaluation & Protocol Layers
  crates/pi-tui-runtime, crates/pi-tui-kit, crates/pi-markdown, crates/pi-tui-sdk
  crates/pi-rpc (v2 framing), crates/pi-acp, crates/pi-mcp, crates/pi-eval
        │
        ▼
Plugin Ecosystem & Hosts
  crates/pi-plugin-abi (Stable C-ABI v1), crates/pi-plugin-manager, crates/pi-js-plugin
  plugins/providers/* (pi-provider-catalog, pi-wire-openai, pi-wire-anthropic, pi-wire-cloud)
  plugins/features/*  (pi-plugin-memory, pi-plugin-session-search, pi-plugin-skills,
                       pi-plugin-prompts, pi-plugin-subagents, pi-plugin-mcp,
                       pi-plugin-budget, pi-plugin-tool-search)
  plugins/tui/*       (pi-plugin-tidy, pi-plugin-starline)
        │
        ▼
Core Platform & Session Spine
  crates/pi (domain-neutral SDK facade) + crates/pi-macros
  crates/pi-session + crates/pi-session-store (`sqlite`, `jsonl`) + crates/pi-session-core
  crates/pi-agent (AgentEngine, StreamAssembler, ShellLexer, permission policy)
  crates/pi-provider-core (HttpTransport, ReqwestTransport, ModelRuntime)
  crates/pi-plugin (Plugin, Tool, Command, Presentation IR, FrozenRegistries)
  crates/pi-core (foundational types, messages, JSON RawValue, AbortSignal, frontmatter)
```

## Core Architectural Invariants

1. **Immutable Generations & Atomic Swap:** Plugins, tools, commands, providers, and system prompts
   are constructed into an immutable `RuntimeGeneration` backed by `FrozenRegistries`. `/reload`
   builds and validates a complete candidate generation before swapping via `ArcSwap`; any failure
   rolls back cleanly with zero live-state mutation.
2. **Unified `EventRingBuffer` Fanout:** A single bounded `EventRingBuffer` serves both lossless
   backpressured protocol streams (`pi-rpc`, `pi-acp`, `--json`) and lossy snapshot-resetting TUI
   cursors with zero per-subscriber event cloning.
3. **Zero-Overhead Native Fast Path:** Native `pi` checks `javascript_host_required()` at startup.
   When no JS/TS extensions are configured, execution stays 100% pure Rust (0 Node processes, 0 V8
   RSS); when JS extensions are active, native `pi` hands off via `exec` into Node + `pi-napi`.
4. **Stable C-ABI v1 External Plugins:** External binary plugins export `pi_plugin_vtable_v1` via
   `crates/pi-plugin-abi` (`#[repr(C)]` vtables, allocator-owned `COwnedBuffer`, `FfiFuture`,
   `catch_unwind` isolation, lazy guest Tokio runtime, content-hashed `/reload` staging), replacing
   exact compiler-fingerprint Rust-ABI lock-in.
5. **SQLite-First Persistence with Pi v4 JSONL Interop:** `<agent_dir>/sessions.db` (WAL mode with
   writer leases) is the primary local session repository with lazy one-time auto-import of legacy
   `.jsonl` files, while `pi-session-store`'s `jsonl` feature preserves full Pi v4 `.jsonl` import/export fidelity.
6. **Modular First-Class Memory & Lazy Skills:** Both Wiki (default) and slimmed Hermes (`hermes`
   feature, `<= 6k` prod LOC, zero `rusqlite`) live in `pi-plugin-memory`, sharing the `RegexSet`
   `MemorySecurityScanner` and orthogonal `pi-plugin-session-search` (SQLite FTS5 indexing only
   top-level non-isolated sessions where `isolated_parent_key IS NULL`). `pi-plugin-skills` reads
   only the 4 KiB frontmatter prefix at discovery, lazy-loads Markdown bodies on demand, and shares
   `WorkspaceGenerationCache` with `ProductSessionFactory`.

## Quality & Verification Gates

- **Zero Flake Masking:** `.config/nextest.toml` enforces `retries = 0` globally.
- **2D Terminal Conformance:** `conformance/legacy-pi-core/drivers/pty_driver.py` requires `pyte`
  and answers DA1/DSR/OSC color queries to assert rendered terminal cells rather than stripped ANSI.
- **Continuous Parser Fuzzing:** `proptest` suites and `fuzz/` `libFuzzer` targets guard VT input
  decoding, Markdown/LaTeX/Mermaid parsing, `ShellLexer`, and Pi v4 JSONL decoding.
- **Allocation & Latency Budgets:** `pi-bench` installs `CountingAlloc` (`GlobalAlloc`) and gates
  benchmarks against `crates/pi-bench/budgets.json` via `scripts/check-bench-budgets.py`.
