# Pi Rust core architecture

## Scope

`codex/agent` owns the agent runtime, plugins, CLI/TUI, Node host, and evaluation tooling.
`codex/desktop` builds on that branch and adds `apps/orbit` and `apps/pi-desktop`. Desktop-specific
paths and architecture described below refer to the desktop branch. Shared Rust presentation
values and plugin hooks remain runtime contracts; the desktop branch retains those crates as
local dependencies. Runtime updates flow from `codex/agent` into `codex/desktop`.

The current product is a plugin-first Rust coding agent with one `SessionManager` / `Session`
Interface behind interactive TUI, print, Pi-compatible NDJSON, and stdin/stdout RPC modes. Both the
standalone binary and the Node extension host delegate interactive terminal ownership to the
Ratatui frontend in `apps/pi-cli`.
Its core implements the deterministic:

```text
prompt -> provider stream -> assistant message -> tool calls -> tool results -> next turn
```

HTTP providers, production tools, model/resource discovery, resumable sessions, compaction,
project trust, native dynamic-library loading, and terminal presentation are outer modules around
that core. A Node/NAPI host adds Pi-compatible JavaScript and TypeScript extensions while Rust owns
session/runtime and terminal presentation. Interrupted operations are reducer-reconciled without
implicitly replaying external side effects. Signed/OCI native-plugin distribution remains an open
product seam.

## Domain composition

The reusable framework and the Coding product share one Agent loop, Plugin/ProviderPlugin contract,
`SessionManager`, and generation transaction. `crates/pi` exposes both the fluent Rig-style `Client` / `Catalog` / `Agent` API (with `#[pi::tool]`
via `crates/pi-macros`) and the lower-level `AgentHarness` / `AgentHarnessBuilder` /
`GenerationBuilder` for explicit model, prompt, tool, provider, and dynamic session-generation
composition. It exposes no Project or Workspace APIs on its top-level surface and has no dependency on `pi-coding`,
settings/resource discovery, native package discovery, or Coding-specific filesystem/shell plugins
(`pi` with `default-features = false` pulls zero `plugins/*` crates). Creating
an embedded harness does not read `.pi`, AGENTS.md, skills, credentials, or environment model defaults.
The caller chooses plugin factories and session options. Each session binds its own generation
capabilities, preserves its internal environment snapshot, and retains current/restored model and tool selections.

`AgentHarnessBuilder` owns its configuration and implements `SessionGenerationFactory` directly.
`build(self)` moves it into `SessionManager`, while `AgentHarness::from_factory(...)` and
`GenerationBuilder` allow dynamic domain hosts (such as `domains/coding`) to construct candidate
runtime generations through the same `pi` SDK seam rather than depending directly on lower-level
`pi-agent`, `pi-runtime`, `pi-session`, or `pi-provider-catalog` crates. This is a deliberate Rust
composition choice; the shared generation preparation, activation, rollback, and session-binding
contract is unchanged.

For a fresh SDK session, a configured `SessionOptions.initial_model` request is resolved through
InitialModelRequest before the initial runtime model is recorded. Resume still resolves against the
saved model, isolated sessions retain their supplied initial state, and reload retains the live model.
An absent options-level request preserves the model supplied to AgentHarness::builder. This keeps
domain model/settings selection out of catalog loading and avoids recording a bootstrap fallback.

`domains/coding` is the `pi-coding` crate, built directly on `crates/pi` (`AgentHarness::from_factory`
and `GenerationBuilder`). It owns `Pi`, `Config`, `Features`, `ProductSessionFactory`, configured
providers/tools, project trust, local discovery, memory and subagent wiring, and prepared package
activation. Coding domain value types and session/plugin extensions (`WorkspaceSpec`,
`WorkspaceSnapshot`, `CodingHostContext`, Pi v4 `"cwd"` / `"pi-rs.workspace"` codecs,
`CodingContextExt`, `SessionHeaderWorkspaceExt`, `CreateSessionOptionsWorkspaceExt`) live in
`domains/coding/workspace` (`pi-workspace`), shared local filesystem path/diff/mutation helpers live
in `domains/coding/tool-support` (`pi-tool-support`), and Coding-specific plugins (including
`pi-plugin-workspace` for multi-root
workspaces, `<agent_dir>/workspaces.json` workspace arrays or `{"$schema", "workspaces"}` documents
with inline per-preset `settings`, interactive `/workspace` switching, symlink-safe root confinement,
and tiered SDK toolsets; local filesystem/shell tools
`pi-plugin-{read,write,edit,hashline-edit,grep,find,ls,bash,powershell}`, where `grep` skips `.git/`
directories by default unless the search `path` explicitly targets `.git` — a deliberate Rust
performance divergence from legacy Pi's unpruned traversal; `pi-plugin-codemode`;
`pi-plugin-memory-hermes`; `pi-plugin-schedule`; and `pi-plugin-session-transfer`) live colocated
under `domains/coding/plugins/`. CLI, Desktop and the Coding eval harness use this entry point.
Rust embedders of the old product SDK migrate `pi_sdk::{Pi, Config}` to `pi_coding::{Pi, Config}`;
the generic SDK does not import the Coding crate as a compatibility facade.
Cross-domain providers and generic orchestration features remain independently reusable under `plugins/`. Pure
programmable credential ports and single-flight OAuth orchestration (`crates/pi-provider`),
data-driven built-in LLM catalog assembly and auth readiness (`plugins/providers/pi-provider-catalog`),
trait-backed MCP plugin and session supervision (`plugins/features/pi-plugin-mcp`, backed by `crates/pi-mcp`), multimodal
tool-result image normalization (`plugins/features/pi-plugin-tool-images`), and the single-crate
Rig-style programmable SDK (`crates/pi` + `crates/pi-macros`) accept values and traits
without filesystem paths, `memory`/`disk` mode flags, or implicit ambient environment reads.
`domains/coding` acts as the workspace disk shell (`auth::file_store`, `host::disk_bridge`),
loading `auth.json`, `models.json`, `models-store.json`, `<agent_dir>/workspaces.json`,
`~/.codex`, `.pi/mcp.json`, and process environment values,
idempotently syncing `<agent_dir>/schemas/{settings,workspaces}.schema.json` for local `$schema` references,
and feeding them into `crates/pi` without introducing dependencies into `GENERIC_PACKAGES`. Coding prompt assembly and project resource discovery live in the private
`domains/coding/src/prompt/` subsystem; the former `pi-prompt` and `pi-resources` crates have been
removed. Resolved per-generation settings and diagnostics live in private
`host::settings::GenerationSettings` rather than caller-owned `Config`. `pi-settings` remains an independent crate under `domains/coding/settings` so the
CLI and JS package manager can share the current settings format without depending on the entire
Coding product. Its package name and public API are unchanged.

`pi-runtime::SystemPrompt` accepts final text or an injected `SystemPromptFactory`. Preparation
runs once per candidate generation with the immutable domain-neutral `Environment` and returns a
renderer plus diagnostics/inspection metadata. Rendering receives that immutable `Environment` and
currently active ToolSpecs; tool-selection changes,
including state restoration, rerender those frozen inputs before publication. Restoring the same
selection reuses the prepared prompt and inspection data. Failed preparation/rendering preserves
the previous generation/selection. Final text stays exact while tools can change independently.
`pi::AgentHarnessBuilder::system_prompt` exposes this same prompt contract for domain-specific
composition. Default tool selection is resolved after registration and before the first render;
explicit selections preserve their order. `SessionGenerationRequest::restored_configuration`
previews the effective tool selection through the same read-only recovery plan later used to
repair the journal. It includes accepted deferred writes and distinguishes an older log without
a selection from an explicitly empty selection. The SDK reconciles removed tools and configured
additions before rendering a resumed or reloaded session; rejected prompts do not apply those
recovery writes. Fresh isolated sessions use their inherited selection. Generic harnesses still
perform no implicit resource discovery.
Coding's private `prompt::CodingSystemPrompt` adapts its resource and prompt builders at this seam.
It follows current Pi's section rendering, `AGENTS.*`/`CLAUDE.*` context discovery, native path display outside `<cwd>`, and serialized options; plugin prompt hooks remain
run-local. Section-capable plugins (`pi-plugin-memory` `memory`, `pi-plugin-mcp` `mcp_servers`, `pi-plugin-workspace` `workspace`, and parent-session `pi-plugin-subagents` `subagents`) mutate `options.sections` so their blocks participate in structured `SystemMessage.sections` diffing without forcing a head rewrite; `WikiMemoryPlugin` freezes its rendered `<memory>` snapshot per `session_id` across mid-session `wiki_note_save` writes (invalidated on `session_start`, `session_compact`, `session_shutdown`, `/reload`, and `/dream apply|rollback|run`) so saving notes does not bust the prompt-cache prefix. Non-persisted session-stable suffixes (such as `HermesMemoryPlugin`'s frozen core memory) attach via `RunSystemPrompt::with_transient_suffix` and project onto the leading `Message::System` without collapsing mid-conversation section or tool deltas; per-turn dynamic transient blocks (Hermes external prefetch via `with_transient_turn_section` and Daemon per-wake context via `with_transient_turn_suffix`) project into a non-persisted mid-conversation `Message::System` anchored before the current turn's user message so `messages[0]`, top-level `tools`, prior turns, and intra-turn tool loops stay prefix-cacheable; head transforms (assigned child-subagent profiles, Daemon static prefix reshaping) and explicit forced prompts preserve mid-conversation tool-declaration deltas rather than folding later `tools_added`/`tools_removed` back into `messages[0]`. `ToolNamespace.instructions` stays out of the system prompt. `scripts/sync-prompt-conformance.mjs` executes the local TypeScript oracle to capture
10 tool declarations and 16 prompt scenarios. The checked-in fixture is exercised by Coding's
`prompt::oracle_tests` without requiring Node during Cargo tests. Installation-specific documentation
paths are normalized, not pointed at the upstream distribution. An explicit forced prompt bypasses
primary section rendering while still diffing underlying valid `transcript_sections` into the session transcript; a controller's run-local text replacement also updates the run prompt
state and clears transient overlays so neither the next loadout render nor trailing hooks can silently undo it. This is not a new plugin lifecycle or a
claim that optional Rust product extensions or every provider request are identical to Pi.

`crates/pi/tests/dependency_graph.rs` enforces the production dependency boundary for
`pi-core`, `pi-plugin`, `pi-agent`, `pi-runtime`, `pi-session-core`, `pi-session`, `pi-eval`, and `pi` (verifying zero
`domains/apps/bindings/packages` edges under `--all-features`, zero `plugins/` edges under
`--no-default-features`, zero `same-file`/`tempfile`/`pi-session-jsonl` edges in `pi-session-core`,
and zero `same-file`/`pi-session-jsonl` or direct `tempfile` edges in `pi-session`). It walks Cargo's
resolved normal/build dependency graph with all features and targets, rejecting direct or
transitive dependencies into repository `domains/`, `apps/`, `plugins/`, `bindings/`, or
`packages/`. A second rule automatically includes every workspace package under `crates/` and
rejects direct or transitive dependencies on `pi-coding` or `pi-coding-eval`, including paths
starting at a crate's own dev dependencies. Downstream packages' dev dependencies are not built
by that crate and are excluded from traversal. Dev-only fixtures are otherwise permitted. The
guard runs in both the workspace suite and `scripts/test-core.sh` and reports the dependency path
when an edge violates either rule.

`pi-session` owns operation admission, cancellation, event ordering and persistence/compaction
cut points; it delegates durable v4 history/reducer state to the zero-disk `pi-session-core` crate
and re-exports its public history API at the `pi_session` crate root. Optional local `.jsonl` file
persistence lives in its own adapter crate (`crates/pi-session-jsonl`, crate `pi-session-jsonl`).
`EntryAppendOrigin` is transient event provenance: automatic agent persistence and configuration
updates remain visible to native observers/history while the Pi RPC projector omits their redundant
`entry_appended` frames. Explicit custom/context appends keep that notification. Provenance is not
stored in v4 records and is not inferred from command names or entry payload types.
`SessionOptions` selects a shell executor and compaction policy. Defaults have no
product-specific disk discovery or shell execution. Prompt-cache diagnostics (`pi_session_core::cache_stats`: `detect_cache_miss`, `compute_cache_waste`, `CacheMissTracker`) and the session-scoped background `CacheWarmer` (`pi_session::runtime::cache_warmer`, matching `legacy/pi` economics: 90% TTL delay with a 10s expiry margin, `$0.05` minimum expected savings, 60m streaming / 30m idle safety horizons, `max_output_tokens = Some(1)`, `ProviderCallContext::with_disable_continuation(true)`, persisted as `UsageAttribution::Adjustment` with `details.kind = "cache_warm"`) live inside `pi-session-core` and `pi-session`; bare SDK `SessionOptions::default()` defaults `cache_warming` to `Off`, while `pi-settings` / `pi-coding` default global-only `cacheWarming` to `"idle"`, expose optional `cacheRetention`, and gate interactive TUI notices behind `notices.{cacheMisses,cacheWarming}` (both `false` by default).
shell executor and use `GenericCompactionPolicy`; `domains/coding/src/session` supplies
`CodingShellExecutor` and `CodingCompactionPolicy`, including shell defaults, Coding summary text,
and read/write/edit tracking. The shell request/result types and old `bashExecution` projections
remain readable for Pi wire compatibility. Shell execution still records the submitted command,
respects the session operation gate and does not materialize a new log before a user or assistant message.
Coding selects `pi_shell::execute_user_shell` for user-shell execution. Its private capture policy
applies Pi's streaming ANSI/control/interlinear and carriage-return sanitization before callbacks,
tail capture, and full-output persistence; rolling user buffers count UTF-16 units. Built-in bash
and PowerShell tools keep raw capture. Both paths settle independent UTF-8 decoders for stdout and
stderr. This selection does not add a mode to the generic shell request or change session wire data.
`FileOperations` remains a compatibility hook value; generic compaction does not interpret coding
tool names. Existing lazy JSONL persistence, recovery, shared mutation sequencing and native plugin
contracts are unchanged.

`examples/order-agent` is a deterministic non-Coding consumer: it registers an order lookup tool
and a scripted provider through the generic SDK. SDK integration tests exercise tool continuation,
capability binding, resume, preserved model/workspace/tool selection, failed reload rollback and
absence of implicit Coding resources. It needs no model credentials or network.

## Session modules

Session persistence and execution are split across three crates so generic SDK hosts can run
completely diskless or plug in arbitrary storage backends (SQLite, Postgres, S3, CBOR, in-memory)
without pulling local `.jsonl` file I/O:

1. **`crates/pi-session-core`** (`pi-session-core`): pure zero-disk, zero-tokio v4 `SessionState`
   (`validate` → `ValidatedBatch` → `apply`, `has_conversation`), `SessionDocument`,
   `SessionMutation`, pure v4 JSONL codec, context projection, recovery reducer, async
   `SessionJournal` (`materialize(&mut self, header, backlog)`, `append(&mut self, batch)`),
   `LoadedSessionJournal`, `OpenedJournal`, `StagedJournal`, `StagedPublicationGuard`,
   `SessionLocation`, async `SessionRepository`, and `InMemorySessionRepository`. Zero `std::fs`,
   `same-file`, `tempfile`, or `tokio` in `[dependencies]`.
2. **`crates/pi-session`** (`pi-session`): domain-neutral, zero-disk session runtime and lifecycle
   (`SessionStore`, crate-private `Generation`, read-only `GenerationHandle` / `WeakGenerationHandle`,
   `SessionManager`, `SessionManagerError`, `Session`, `WeakSession`, grouped borrow handles
   `SessionConfig` / `SessionQueue` / `SessionNavigation` / `SessionCompaction` /
   `IsolatedSessions`, `RepositorySessionFactory`, `PiPluginContext`), re-exporting
   `pi-session-core` at the `pi_session` crate root. Zero `runtime/` → `management/` coupling
   (enforced by `tests/module_boundaries.rs`).
3. **`crates/pi-session-jsonl`** (`pi-session-jsonl`): optional local `.jsonl` adapter crate
   owning async `JsonlJournal`, `JournalWriter`, async `JsonlSessionRepo` (implementing
   `SessionRepository` via `tokio::task::spawn_blocking`), async `stage_session_import` returning
   `pi_session_core::StagedJournal`, and `same_file` handle verification (zero `as_any`).

```mermaid
flowchart TD
    Frontends["CLI / TUI / RPC / ACP / Desktop / SDK"] --> Management
    Jsonl["crates/pi-session-jsonl<br/>JsonlJournal / JsonlSessionRepo / stage_session_import"] --> SessionCore
    subgraph Session["pi-session (zero-disk)"]
        Adapter["Plugin Adapter<br/>PiPluginContext · plugin/"] --> Management
        Adapter --> Runtime
        Management["Session Management<br/>SessionManager / Session / Grouped Handles<br/>management/"] --> Runtime
        Management --> SessionCore
        Runtime["Session Runtime<br/>SessionStore / Generation (pub(crate)) / GenerationHandle · runtime/"] --> SessionCore
    end
    SessionCore["pi-session-core (zero-disk, zero-tokio)<br/>SessionState / SessionJournal / SessionRepository / codec / reducer"] --> Core["pi-core / pi-utils"]
    Runtime --> Agent["PiRuntime / Agent<br/>immutable generations and Agent loop"]
```

| Crate / Module | Owns | Does not own |
| --- | --- | --- |
| `pi-session-core` | pure v4 `SessionState` / `ValidatedBatch` & codec, one mutation sequence, trees/lanes, queries, context projection, isolated provenance, pure recovery reduction, async `SessionJournal` & `SessionRepository` / `OpenedJournal` / `StagedJournal` / `StagedPublicationGuard` ports, `SessionLocation`, `InMemorySessionRepository` | local `.jsonl` filesystem I/O, Tokio runtime, Agent execution, plugin capability contracts, shell execution |
| `pi-session` Runtime | cancel-safe write-ahead async `SessionStore`, crate-private `Generation` (`LifecyclePhase`, `SessionLifecycle`, `RunFlags`, `SessionConfigState`), read-only `GenerationHandle` / `WeakGenerationHandle`, one generation's input, activity, queues, delivery, retry, provider-delegated error classification, compaction, context activation, configuration, semantic events | `management/` imports, generation replacement, managed child ownership, product discovery/defaults, `.jsonl` I/O |
| `pi-session` Management | `SessionManager` / `Session` / `WeakSession`, grouped borrow handles (`SessionConfig`, `SessionQueue`, `SessionNavigation`, `SessionCompaction`, `IsolatedSessions`), unique active storage keys, generation preparation/publication, `RepositorySessionFactory`, isolated child lifetime, cross-generation observation | transcript reduction, input delivery policy, terminal/UI rendering, `.jsonl` path layout |
| `pi-session` Plugin Adapter | generation-bound native/JS capabilities (`PiPluginContext`, `PluginContextBinding`), async journal/model write & read adaptation, typed/wire conversion | durable state, run admission and timing, a second runtime lifecycle |
| `crates/pi-session-jsonl` | async `JsonlJournal` (`spawn_blocking`), async `JsonlSessionRepo`, local `.jsonl` file open/create/fork/read helpers, `stage_session_import` returning `StagedJournal` | generic runtime/session loop, non-file backends |

`Generation` is crate-private (`pub(crate) struct Generation`) behind the single public `Session`
handle (plus read-only `GenerationHandle` / `WeakGenerationHandle` for pre-activation observer
binding); there is no separate public runtime session type or `SessionRuntime` wrapper around
`PiRuntime`. The crate-private `SessionSlot` owns the current `Generation` plus its factory.
`SessionGenerationFactory` (with optional `session_repository()`) remains the injected product
seam, implemented by the generic SDK (`AgentHarnessBuilder`, optionally configured with
`.session_repository(...)`) and Coding composition (`ProductSessionFactory` wired to
`pi-session-jsonl`). Runtime initial/restored configuration values (`SessionOptions`,
`SessionInitialState`, `SessionInitialModelSource`, `SessionPersistenceConfig`) live in
`runtime/options`, and `crates/pi-session/tests/module_boundaries.rs` enforces zero `runtime/` →
`management/` coupling; Session Runtime dispatches only `pi-plugin` contracts.

Pure history types and async storage ports live in `crates/pi-session-core`, which depends only on
`pi-core` and `pi-utils` (zero `std::fs`, zero `same-file`, zero `tempfile`, zero `tokio`), and
`pi-session` re-exports its public surface.

Native v4 `.jsonl` import staging lives in `crates/pi-session-jsonl`. `stage_session_import`
creates an exclusive destination, copies the source byte-for-byte, validates the created handle as
v4 storage, and returns a `pi_session_core::StagedJournal` rollback owner (carrying a
`StagedPublicationGuard` with zero `as_any` downcasting). The source is opened read-only. Dropping
an uncommitted stage or its `StagedPublicationGuard` retires the staged `JsonlJournal` writer,
checks `same_file::Handle` identity, and removes only the filesystem identity created by that
stage. The session-transfer plugin splits `staged.into_parts()` into `(OpenedJournal,
StagedPublicationGuard)`, constructs `SessionStore::from_opened`, and wraps the store and guard as an
erased `PreparedSessionSwitch`, so managed replacement reuses the exact validated `SessionStore`,
performs the last fallible identity check before lifecycle transition, publishes, and commits
afterward.
`SessionStore` is the cancel-safe, write-ahead, non-blocking-read async owner of mutable history
(wrapping pure `SessionState` and an optional `Box<dyn SessionJournal>`), `SessionHistory` is its
read-only view, and `SessionDocument` is a complete history snapshot. Direct storage operations
return `HistoryError`; runtime and managed operations use `SessionError` with explicit
variant-preserving conversion. `ForkPosition` is a shared `pi-core` value re-exported through its
existing plugin/session paths. These are Rust Interface changes, with no v4 schema or plugin-wire
change.

Internal historical context queries have typed Session owners: crate-private
`Generation::context_usage` combines the active model window with default-history checkpoint
accounting, while `SessionHistory::context_entries` selects the default context-bearing records
from a shared journal snapshot. Both retain the built-in history view rather than running
generation-specific transforms or projectors. Historical usage can remain unknown after edits or
compaction and is separate from configured `context_messages` and the latest-request
`context_budget`. The Plugin Adapter delegates these queries and only converts errors and
serializes entry values; the internal queries preserve the original History errors and do not
expand the public Rust Interface.

`Session::observe()` captures a generation and initial snapshot, then returns `SessionUpdate`:
`Event` carries `(epoch, revision)` and a product event; `Reset` carries the same cursor, a full
snapshot and either `Replacement` or `Lagged`. A replacement increments the epoch even on reload
of the same session ID. Revisions are monotonic within an epoch and can have gaps from direct
snapshot refreshes. Event revision assignment and broadcast publication share one lock.
Run-bearing events also carry the originating durable run ID in their envelope, set by the
publisher rather than read from the current generation at delivery. Stream and tool deltas
remain correlated by stream/call. RPC and NDJSON project the captured ID as `runId` on run
events, and TUI settlement selects only the summary for that run.
The observer prefers a published replacement over queued old-generation events and filters
revisions already represented by its subscription/reset snapshot. It uses the existing watch
channel without a forwarding task or another transcript reducer. Closing the managed handle wakes
observers, drains final events and ends the stream even while callers retain a `Session`.

Lag recovery restores current state; it cannot replay missed transient notices/errors. TUI and
Desktop rehydrate their presentation. RPC instead installs a generation-bound synchronous
`SessionEventObserver` through `PreparedSessionGeneration::bind_generation` and
`GenerationHandle::observe_events`. It projects into one ordered
writer at publication time and does not forward the lossy broadcast or maintain a replay cache.
Agent execution awaits actual observer/writer acknowledgement; command responses fence prior
synchronous publications, while prompt receipts enqueue at the runtime's preflight callback.
Arbitrary synchronous extension/startup bursts retain legacy-style queuing, not a hard memory
bound. Current-thread runtimes remain supported; no blocking I/O or terminal policy enters Session.
Observer callbacks run outside hub and owning mutation locks. Queue mutations defer observer
dispatch across their state/Agent queue locks while retaining the original snapshot, revision,
persistence and enqueue cut points. Reentrant/concurrent publications retain revision order.
Normal retirement freezes further observer publications and fences accepted synchronous callbacks
before closing leases; it does not await external stdout flush. Forced runtime cancellation/drop
releases leases without pretending dropped publications were delivered. The existing manager's
complete-on-drop replacement transaction remains distinct from cancelling a direct runtime shutdown. Desktop's own message refresh
keeps the observation cursor unchanged: covered message deltas can be skipped while pending
lifecycle, error and notice events are still projected. ACP and print (along with NDJSON) use
cross-generation `Session::observe()` to follow stale-generation replacements, while
`Session::subscribe_run()` remains available for generation-pinned consumers.

Plugin message delivery is planned and admitted by Session Runtime. It distinguishes durable-run
acceptance from activity idleness, queues before-settle continuations, carries image attachments
through text preprocessing, and takes the activity gate when an asynchronous custom append must
wait. Background deliveries retain their originating generation and report failures as semantic
plugin notices. The Plugin Adapter only converts capability options and errors.

The decomposition preserves lazy first-conversation-message materialization, shared in-memory logs across
reload, shutdown-hook checkpoint writes, ordered lifecycle hooks, and assistant/tool-result
pairing before the next provider request. History performs pure interrupted-state reduction;
Session Runtime applies accepted recovery writes. It does not replay external tool side effects.

`SessionStore` decouples pure v4 `SessionState` / `ValidatedBatch` history and reducer state from
external storage via the async `SessionJournal` trait (`location`, `is_materialized`,
`modified_at_ms`, `materialize(&mut self, header, backlog)`, `append(&mut self, batch, durability)`,
`sync(&mut self)`) and async
`SessionRepository` (`list`, `create`, `open`, `read_document`, `fork`, `create_child`,
`open_child`, `validate_child_locator`, `import`, `normalize_locator`, `delete`). Commits validate
under a brief read lock, execute write-ahead async journal I/O on the store's Tokio executor (so
caller cancellation never leaves external storage ahead of memory, and write failures roll back
without advancing in-memory state), then apply the `ValidatedBatch` infallibly under a brief write
lock; synchronous reads acquire only the `RwLock` read guard and never block on I/O. Without an
attached journal (`SessionPersistenceConfig::Ephemeral` via `CreateSessionOptions::ephemeral()` or
`CreateSessionOptions::without_persistence()`, exposed by the CLI as `--no-session`), sessions run
purely in memory with `SessionLocation::Ephemeral` and no file path or disk/memory boolean.
`InMemorySessionRepository` provides a full zero-disk async reference repository;
`pi-session-jsonl::JsonlJournal` and `JsonlSessionRepo` implement Pi's deferred local `.jsonl` file
storage in `crates/pi-session-jsonl` via `tokio::task::spawn_blocking`; server embedders can attach
custom SQLite/Postgres/S3/CBOR `SessionJournal` and `SessionRepository` implementations via
`CreateSessionOptions::journal(...)`, `CreateSessionOptions::repository()`, and
`AgentHarnessBuilder::session_repository(...)` (or `RepositorySessionFactory`).
New-session replacements, reloads and forks preserve non-persistent mode. Explicitly opening saved
history selects its persistent journal. A deferred persistent draft still cannot be forked until it
materializes on its first user or assistant message (`SessionState::has_conversation`).

Cross-domain plugins likewise avoid dual memory/disk enums or fake path sentinels:
- `pi-plugin-mcp` abstracts OAuth credential storage behind `McpCredentialRepository`
  (`InMemoryMcpCredentialRepository` and `FileMcpCredentialRepository`, wired via
  `McpOAuthCredentialStore::from_repository`).
- `pi-plugin-skills` (`SkillOrigin::{Inline, File}`) and `pi-plugin-prompts`
  (`PromptTemplateOrigin::{Inline, File}`) distinguish programmatic inline resources from local
  files via typed enums instead of empty `PathBuf`s.
- `pi-plugin-subagents` (`SubagentProfileOrigin::{Programmatic, File}`), `pi-plugin-models`
  (`ModelsPluginOptions.path: Option<PathBuf>`), and `pi-runtime` (`ResourceDiagnostic` with
  optional `path` and `source`) represent programmatic diagnostics and sources without fake
  `"<programmatic>"` paths.

## Environment and Workspace

Core crates (`pi-core`, `pi-plugin`, `pi-agent`, `pi-runtime`, `pi-session`, `pi`) are strictly
domain-neutral and carry no filesystem `cwd`, `WorkspaceSpec`, `agent_dir`, or `project_trusted`
concepts. Instead:

- `pi-core::Environment` is an immutable, extensible generation environment carrying both open JSON
  `metadata` (`BTreeMap<String, Arc<RawValue>>`, readable across native `cdylib` and JavaScript
  boundaries) and zero-cost in-process typed `extensions` (`TypeMap`).
- `PrepareContext`, execution contexts (`ToolContext`, `CommandContext`, `AgentPluginContext`,
  `InputContext`, `SessionPluginContext`, `ProviderPluginContext`, `ProviderCallContext`),
  `SessionCatalog`, `PromptContext`, and `SystemPromptFactory::prepare` propagate `&Environment`
  (`env()`). Native plugins use **ABI 49** (`PluginCreateV49`, `PluginCreateTuiV49`,
  `ProviderPluginCreateV49`, and `ChannelPluginCreateV49`), adding first-class cooperative task
  suspension (`SuspendHandle`, `SuspendSignal`, `SuspendReason`, `SuspendKind`, `ToolCallSuspend`,
  `ToolCallPatch::suspend`, `ActivityStatus::{Suspending, Suspended}`, `IsolatedSessionStop`,
  `EphemeralSessionStatus::Suspended`, and `SessionContextAccess::{suspend,
  suspend_isolated_session, suspend_isolated_session_turn, continue_isolated_session}`).
- `SessionHeader` keeps durable Pi v4 compatibility through an open `extra: BTreeMap<String, Arc<RawValue>>`
  top-level wire-field map (preserving unknown wire fields losslessly while emitting no `"cwd"` for
  pure non-Coding SDK sessions). `SessionGenerationFactory::allocate_new_session` externalizes
  new-session storage target and header allocation (mirroring `SessionJournal` / `SessionRepository`).

In the Coding domain, the execution model is `WorkspaceSpec → Session → Generation`:
`pi-workspace` (`domains/coding/workspace`, re-exported by `pi-plugin-workspace` and `pi-coding`)
owns validated `WorkspaceRootId`, `WorkspaceRoot`, `WorkspaceSpec`, immutable `WorkspaceSnapshot`,
`CodingHostContext` (`agent_dir`, `project_trusted`), `CodingContextExt`, `SessionHeaderWorkspaceExt`,
`CreateSessionOptionsWorkspaceExt`, and the `"pi-rs.workspace"` / `"cwd"` codecs. A spec contains
multiple named roots, a primary-root reference, and an execution directory within that primary root.
Root provenance describes externally managed directories or managed worktrees; it never grants
permission to delete them. Workspace is a value, with no independent ID, registry, handoff lifecycle,
or automatic worktree cleanup.

`pi-plugin-workspace` (`domains/coding/plugins/features/pi-plugin-workspace`) owns `WorkspacePlugin`
(`pi.workspace`), `<agent_dir>/workspaces.json` workspace arrays (including optional per-preset
`description`, cross-repo `instructions`/`instructionsFile`, per-root `description`, and inline
`settings` objects; when a workspace preset is active, `<cwd>/.pi/settings.json` is skipped and only `Global < Workspace` is merged), symlink-safe root confinement, repository context discovery (both eager SDK mode and Coding-host just-in-time lazy `AGENTS.md`/`CLAUDE.md` injection via `tool_result` on first access to a supplemental root, reset on `session_compact`), tiered SDK toolsets, and the
`/workspace` command. Native v4 headers retain `"cwd"` as a top-level wire field (via
`SessionHeader.extra`) and store the complete versioned spec in `metadata["pi-rs.workspace"]`;
runtime-only host facts (`"pi-rs.agent-dir"`, `"pi-rs.project-trusted"`) live strictly on
`Environment` and are never persisted into durable `.jsonl` headers. Only missing workspace metadata
falls back to `"cwd"`; invalid metadata or a mismatched execution directory is rejected.
`ProductSessionFactory::allocate_new_session` handles `/workspace` transitions by decoding
`"pi-rs.workspace"` and `"pi-rs.workspace-preset"` from `NewSessionOptions.metadata`, setting fresh
header metadata and `"cwd"`, and allocating the new `.jsonl` inside the target preset's configured
`settings.sessionDir` (when set) or `<agent_dir>/sessions/--workspace-<encoded-name>--/` via
`JsonlSessionRepo`. CLI startup (`--workspace`, `--session-id`) and TUI `/resume` use that same
preset bucket and isolate sessions per workspace preset while keeping `All` cross-workspace.

`AgentHarnessBuilder` projects durable `header_metadata` into `Environment` metadata one-way on
every generation. `PiRuntime` propagates `Environment` through `PluginContextEpoch`, `AgentLoop`,
`ToolScheduler`, `SystemPromptFactory`, and native `PrepareContext`. JavaScript callbacks and
context queries project `workspace`, `cwd`, and `projectTrusted` from `Environment` metadata without
requiring a dependency on `pi-workspace`.

Ordinary reload rebuilds resources from the session's saved spec. Managed isolated sessions and
ephemeral Agents inherit it; same-directory new-session replacements retain it, while an explicit
different cwd creates a single-root environment. Schedules save their workspace and only claim work
from a session with that environment. For multi-root sessions, SDK's factory-backed workspace
prompt plugin contributes only the working directory, root names and paths, and the relative-path
rule through `before_agent_start` (writing `options.sections["workspace"]` in section-capable Coding prompts and falling back to string concatenation for `SystemPrompt::Final`), without mutating reusable base prompts. Values are quoted;
root identities, ownership, resource-loading policy, and filesystem-permission claims are omitted.
The complete WorkspaceSpec remains available to the runtime and plugins.
Settings, context, skills, MCP, and native plugin discovery still start at the execution directory;
supplemental roots do not merge resources automatically. Relative tool paths resolve only from that
directory. Absolute, home-relative, and parent-relative tool paths remain permitted by existing Pi
path rules and OS permissions; roots are not a filesystem sandbox. Snapshots freeze descriptions,
not file contents.

Desktop migrates legacy one-path records to SDK Projects while preserving IDs and UI settings.
Its Add workspace panel creates one Local Project from a name, one or more directories, and a
primary directory. Native creation validates and canonicalizes every directory, deduplicates aliases,
and persists the complete Project before publishing its UI association; an association write failure
rolls back the unpublished Project. This deliberately extends Pi's cwd-only creation entry point.
The sidebar's Edit workspace panel updates that same Project; existing roots retain their IDs and
provenance, and changing the primary root resets the default execution directory to that root.
UI names are projected from the authoritative Project. The Projects settings editor also
adds/removes directory associations and selects a primary root.
Worktree project adapters replace the actual Git source root, retain all other roots, make the
worktree the child's primary root, and record its provenance. Desktop's existing Git association
continues to select that source repository even when the parent Project's primary root changes.
Removing a Project association preserves directory contents and detaches child UI records; the
explicit worktree-delete operation continues to own physical deletion. Draft sessions are keyed by
Project identity, refreshed transactionally when roots change, and claimed under the same lock.
Composer text is independent of that refresh. Session listings use saved Project associations;
legacy cwd matching requires an exact match to a root of only one Project, including supplemental
roots after a primary-root change. File browsing, terminal startup, and session
inspection resolve existing conversations from their saved environment.

Desktop file listings return that complete environment plus root-relative file references
(`rootId`, `path`). The file panel selects a root, while completion searches all roots and
labels each multi-root result with its directory name. Mentions and snippets use absolute paths
for multi-root sessions or when execution is below the root; single-root cwd-relative mentions
retain their existing form. File previews resolve root IDs against the selected session's saved
spec, and file-list caches discard responses from previous selections. Missing or unreadable
roots report scan errors while available roots remain browsable. Desktop preview containment is
unchanged and does not change agent filesystem-tool permissions. Git status includes its actual
repository directory so modified-file filtering never matches another root by relative path alone.

Desktop Git inventory also resolves the selected conversation's saved spec. Each checkout exposes
its canonical workdir, per-worktree git directory, common directory, and associated root IDs.
Multiple roots in one checkout share an inventory entry; linked worktrees remain distinct even when
they share a common directory. Containing repositories are discovered automatically; nested
repositories require an explicit depth-limited scan. Unavailable roots report individual errors.
Legacy `gitRoot` may seed the initial selection only when it belongs to this environment.

Git selection is view state and never edits Project roots, execution cwd, or `gitRoot`. Git and
GitHub IPC requests carry a session and explicit checkout target; native resolution validates that
target against the saved spec and current Git metadata before passing a fixed workdir to Git
mechanics. Unqualified legacy requests reject ambiguous multi-checkout environments. Initialization
uses a root identity and rejects a root that has since become a checkout until inventory refresh.
Commit-message generation runs in the selected checkout. UI caches include the environment and
checkout, and per-visit tokens discard results after selection changes, including A→B→A. Multi-step
commit/push operations retain their captured target while their UI updates expire on a new visit.
The legacy worktree apply action is exposed only on the legacy child Project's own checkout.

Desktop managed worktree creation prepares a durable native plan before changing Git. The preview
captures the source session's WorkspaceSpec, actual checkout membership, new branches, pinned commit
IDs, destination paths, and resulting roots. Roots within one checkout share one new worktree;
separate linked worktrees remain separate members even when they share a Git common directory.
`pi-plugin-workspace::realize_worktrees` preserves root identities and checkout-relative offsets,
including an execution directory below a root. Unselected roots keep their original paths. When
the source cwd is not selected, an explicit execution root is required. Nested repositories must
be explicit Project roots before isolation; lexical containment alone never relocates a root.
The mapped directories must exist in the chosen commits. Source uncommitted changes are not copied.

The Desktop `worktree_groups` module owns a versioned journal in `managed-worktrees/<project-id>.json`.
This is a resource ownership record, not a second Workspace registry. Preparation writes only
metadata. Execution loads that record under a nonblocking OS lock, revalidates the source and
destinations, and journals each member before creating it. The child SDK Project and UI association
are published after all members exist. The source setup script is captured at preparation; optional
AGENTS.md copying does not overwrite tracked destination files. This new creation flow requires
new branches; linked members in the same repository require different branches. Branches survive
worktree cleanup, including failed creation, so commits remain recoverable.
The operation guard explicitly unlocks on drop, so descriptors inherited during concurrent process
launch cannot prolong a finished operation's lock.

Interrupted creation and cleanup remain listed across restarts. Cleanup validates all member
identities, Git registrations, locks, and tracked/untracked/ignored changes before deleting any
member. An explicit discard action may remove changed files, but cannot bypass identity or lock
checks. Deletion uses the recorded Git common directories and works without the parent Project;
it never infers ownership from root provenance, deletes shared roots, or falls back to recursive
directory removal. Progress is persisted so partial cleanup can be retried. Removing a Project
association alone retains the journal and filesystem contents; unresolved delivery attempts must
first be resolved so their recovery entry point remains available. Managed groups do not use legacy
whole-workspace branch rename or apply actions; checkout-scoped Git operations remain available.

Managed worktree delivery has a read-only overview and commit merge preview. Its checkout identities
come from the group's ownership journal and are validated against the selected session's saved
workspace. The original checkout recorded during creation is the destination; editing the parent
Project cannot retarget delivery. Each member exposes its current HEAD, local target branches,
working-directory changes, and availability independently. Shared roots are never merge members.
Preview resolves an explicit local target branch and pins both commit IDs. Incoming commits are
those reachable from the worktree HEAD but not the target, rather than every commit since creation.
The changed-file view compares the merge base to the worktree HEAD.

Commit mergeability and checkout readiness are distinct results. Divergent tree merges use a
private in-memory object database, leaving the real refs, index, object database, and working files
untouched. Conflicts, fast-forwards, already-integrated commits, unrelated histories, and unsupported
merge semantics are explicit outcomes. Custom Git attributes/drivers and multiple merge bases are
reported conservatively; bounded result lists indicate truncation. The preview separately reports
target-branch mismatch, unfinished Git operations, locks, target working changes, and possible
ignored-file collisions. Source uncommitted files are displayed but excluded from the commit
comparison. Branch movement during inspection rejects the snapshot. The UI expires previous
results when the session, repository, or target changes. Preview remains read-only; an explicit
execution request carries a fresh attempt ID, selected checkout and branch, and the displayed
source and target commit IDs. Native execution revalidates the saved session workspace, ownership,
both commits, checkout readiness, and supported Git semantics before saving an attempt.

Delivery executes one checkout per request. Group locks and a lock keyed by the canonical Git
common directory serialize this product's delivery operations, including separate groups sharing
a repository. Unresolved attempts in another group block a new delivery into that repository.
The first attempt upgrades the ownership journal to version 2; version 1 records remain readable,
while older binaries reject version 2 instead of dropping recovery metadata. Attempt IDs are
idempotent: repeating a request observes the saved attempt rather than applying it again.

The in-process Git implementation supports fast-forward and conflict-free two-parent merges.
It saves the prepared result commit before changing files, locks HEAD, the target branch and the
index, rechecks the target under those locks, and uses safe checkout without removing untracked or
ignored files. The index lock spans checkout, atomic publication of the prepared index, and branch
update, so concurrent staging cannot be accepted and then overwritten. It advances the branch only
after the complete index and working directory match the prepared result. Hooks, signing,
attributes, filters, submodules, sparse checkouts and other
unsupported configured semantics are reported as blockers rather than silently bypassed. No Git
subprocess outlives the native operation, and no force reset or automatic abort is used.

Recovery classifies a persisted attempt as completed, unchanged, ready to finish, or needing
inspection. Refreshing this state does not rerun checkout or merge. An explicit finish action may
advance the original branch only when its old commit is unchanged and all planned files are already
present; it revalidates under the same Git reference locks. Partial writes, changed branches,
unavailable objects and leftover Git locks remain visible for manual inspection. Git and filesystem
updates are not an atomic transaction; a journal retained across interruption is the recovery
authority. Unresolved attempts block both physical cleanup (including force discard) and detaching
the managed Project. Physical cleanup holds the same repository locks and also checks other groups'
unresolved attempts, preserving a managed checkout that is another group's delivery destination.
Successful delivery in one repository is never rolled back because another repository fails.

This is a deliberate Rust product extension. The current local TypeScript Pi session manager uses
v3 headers without this metadata extension; the Pi-compatible v3 RPC projection remains unchanged.

```text
crates/pi-core                  messages, models, tool data and shared Pi v4 wire values
crates/pi-plugin                Plugin/ProviderPlugin/ChannelPlugin contracts, prepare factories,
                                capabilities, registries, drivers and ModelRuntime
domains/daemon/kernel             domain-neutral Always-On daemon kernel (`PrivateDaemonDir`, SQLite WAL
                                `state.db`, Inbox/Timers/Signals/Memory & Dreaming/Permissions/Outbox,
                                `daemon.sock` IPC, supervisor)
domains/daemon                    Always-On daemon Coding host composition (`DaemonSessionRunner`,
                                `workspace_enter`, worktrees, Lean Wakeup, `dreaming_runner`, signal playbooks)
domains/daemon/plugins/channels/pi-plugin-feishu
                                pure-Rust Feishu/Lark ChannelPlugin (WSS pbbp2, watch_groups passive signals, CardKit v1 + PATCH fallback, attachments)
crates/pi-agent                 Agent façade, AgentLoop, StreamAssembler, ToolScheduler
crates/pi-runtime               plugin registration and Agent construction
crates/pi-provider              vendor-neutral HTTP transport, SSE framing, and programmable credential stores
crates/pi-media                 multimodal byte processing; image detection, conversion and inline limits
crates/pi-utils                 policy-free shared mechanics, namespaced by concept
crates/pi-session-core          pure zero-disk, zero-tokio Pi v4 SessionState, codec, reducer, and async SessionJournal / SessionRepository ports
crates/pi-session               zero-disk async SessionStore, Session / SessionManager / grouped handles, and generation lifecycle
crates/pi-session-jsonl         optional local .jsonl async JsonlJournal, JsonlSessionRepo, and stage_session_import adapter
crates/pi-macros                #[pi::tool] typed JSON-schema tool proc-macro
crates/pi                       single-crate Rig-style programmable SDK (Client, Catalog, Agent, AgentHarness)
domains/coding                 headless Coding product composition ({host,auth,prompt,generation,session})
domains/coding/plugins/core/pi-plugin-{read,write,edit,bash,powershell,grep,find,ls}
                                Coding core filesystem and local shell tool plugins
domains/coding/plugins/features/pi-plugin-workspace
                                WorkspacePlugin (`pi.workspace`), Project/worktree mapping, and locked ProjectStore
domains/coding/plugins/features/pi-plugin-{hashline-edit,codemode,memory-hermes,schedule,session-transfer}
                                Coding feature plugins: hashline edit, sandboxed script runtime, local memory, cron schedules, and session transfer
plugins/features/pi-plugin-memory
                                Domain-neutral immutable read-only Wiki memory library (`WikiMemoryStore`, `wiki_note_save`, two-phase `cursors.json`, staging verification & diff), three-phase zero-shell Dreaming engine (`run_wiki_dream`, `DreamService`, `DreamHostFactory`, `DreamOutcomeObserver`, `.dream.lock`, unified `<store_dir>/dream-state.json`), and `WikiMemoryPlugin` (`/dream` command + completions and session-lifecycle Auto-Dream)
domains/coding/src/prompt      private Coding prompt assembly, rendering, and project context discovery
domains/coding/settings        pi-settings: current-format documents, snapshots, and safe writes
domains/coding/eval            pi-coding-eval: Coding eval configuration and isolated product preparation
crates/pi-telemetry             typed Pi AI/harness span schemas and sink adapters
crates/pi-eval                  domain-neutral eval cases, session execution, plugin overlays, graders,
                                artifacts and paired comparison data
crates/pi-bench                 deterministic, test-only performance workloads and provenance-rich JSON reports
crates/pi-rpc                   Pi JSON projector and stdin/stdout RPC adapter
crates/pi-acp                   official stable-v1 ACP adapter and ACP session policy
crates/pi-mcp                   domain-neutral MCP protocol, transports, OAuth, config, supervision, and `McpToolSet` projection
apps/pi-desktop                experimental Tauri/React shell with a Pi-to-thread event Adapter
apps/pi-cli/src/{cli,commands,modes} CLI schema/bootstrap, non-session subcommands (`pi memory` local-only, `pi daemon` IPC), and frontend mode runners (including interactive `modes/attach.rs`)
apps/pi-cli/src/tui/{platform,model,ui,commands,controller,host,event_loop.rs}
                                layered pure-Ratatui interactive TUI shell (terminal/input/clipboard/keybindings, decomposed App model, layout/view/modals, unified command router, controllers, ABI v3 Ratatui plugin & JS extension hosts)
apps/pi-cli/src/markdown       TUI-owned incremental Markdown parsing (`IncrementalParser` + `StreamingMarkdownCache`), streaming repair, highlighting, and Ratatui rendering
plugins/tui/pi-tui-support     shared helper library for first-party TUI plugins (atomic JSON settings store, git branch probe, token/duration formatting, diff context extraction)
plugins/tui/pi-plugin-{tidy,starline}
                                first-party Ratatui ABI v3 TUI plugins (transcript chrome/folding/split diffs and Starship-style clickable footer/popovers)
crates/pi-plugin-macros         static plugin preparation, agent hook-interest derivation, and native exports
crates/pi-plugin-manager        native loading, installation/reconciliation, and optional authoring tools
crates/pi-js-package-manager     Pi-compatible JS discovery and npm/git orchestration
crates/pi-js-plugin             JS wire DTOs plus unified Plugin and independent ProviderPlugin adapters
bindings/pi-napi                NAPI-RS boundary between Node callbacks and the Rust product
packages/pi                     Node launcher, jiti extension loader, and callback host
crates/pi-test-support          deterministic scripted providers and tools for tests
apps/pi-eval                    eval CLI and the first-party eval case catalog
plugins/providers/pi-plugin-openai        OpenAI provider plus reusable Responses wire support
plugins/providers/pi-plugin-anthropic     Anthropic Messages, Claude Code mode, provider, and catalog
plugins/providers/pi-plugin-xai           xAI Responses provider and Grok catalog
plugins/providers/pi-plugin-google        Google Generative AI provider and Gemini catalog
plugins/providers/pi-plugin-models        models.json catalog, routing, and request-time config
plugins/providers/pi-provider-catalog     domain-neutral built-in LLM catalog, live refresh, and auth check
plugins/features/pi-plugin-mcp
                                first-party MCP plugin (`McpLibrary`, `/mcp`, `tool_search` fallback) plus session-scoped supervision, credential snapshots, and dynamic JS overlays
plugins/features/pi-plugin-tool-images
                                multimodal tool-result image conversion and inline model-profile resizing
plugins/features/pi-plugin-{prompts,skills}
                                generation-local prompt-template and skill discovery/inline injection
plugins/features/pi-plugin-subagents
                                profiled delegation and bounded recursive child-session policy
plugins/features/pi-plugin-budget
                                human-centered spend budget gate (`budget.json`, SQLite WAL `budget.db`, `/budget`)
crates/pi-tool-support           shared path validation, argument, and truncation helpers
e2e/                            in-process runtime acceptance and frontend example resources
domains/coding/src/host/trust   product trust policy, resource gating, and persistence
apps/pi-cli/src/tui/platform/terminal.rs
                                terminal project-trust prompt and raw/fullscreen lifecycle Adapter
```

Dependencies point inward:

```text
pi-plugin            -> pi-core + pi-plugin-macros
pi-agent             -> pi-core + pi-plugin
pi-provider          -> pi-core + pi-plugin
pi-media             -> pi-core + image codecs
pi-utils             -> standard library; serde + YAML decoding behind its `frontmatter` feature
pi-session-core      -> pi-core + pi-utils (zero-disk, zero-tokio)
pi-session           -> pi-core + pi-plugin + pi-runtime + pi-session-core
pi-session-jsonl     -> pi-session-core + tokio + same-file + tempfile
pi-daemon-kernel     -> pi-core + pi-plugin (channel) + pi-utils + rusqlite (bundled WAL) + fs2 + axum
pi-daemon            -> pi-daemon-kernel + pi + pi-coding + domains/coding/plugins/*
pi-settings          -> serde JSON + filesystem persistence only
pi                   -> pi-session + pi-runtime + pi-core + pi-plugin + pi-provider + optional generic plugins
pi-coding            -> pi + pi-session + pi-settings + pi-runtime + domains/coding/plugins/* + plugin loaders
pi-rpc               -> pi-agent + pi-core + pi-session
pi-mcp               -> pi-core + pi-plugin (contracts) + pi-shell + Pi-owned MCP protocol/transports + rmcp OAuth
pi-plugin-mcp        -> pi-mcp + pi-core + pi-plugin + pi-plugin-tool-search + pi-session + pi-provider + pi-provider-catalog + pi-js-plugin
pi-acp               -> pi-agent + pi-core + pi-plugin + pi-mcp + pi-session + official ACP SDK
pi-plugin-openai     -> pi-core + pi-plugin + pi-provider
pi-plugin-anthropic  -> pi-core + pi-plugin + pi-provider
pi-plugin-xai        -> pi-core + pi-plugin + pi-provider + pi-plugin-openai::responses
pi-plugin-google     -> pi-core + pi-plugin + pi-provider
pi-tool-support      -> pi-core + pi-plugin
production tools     -> pi-core + pi-plugin + pi-tool-support
pi-plugin-read       -> pi-media (shared image normalization)
plugins/features/pi-plugin-skills
                     -> pi-core + pi-plugin (skill discovery, prompt contribution, explicit invocation)
plugins/features/pi-plugin-subagents
                     -> pi-core + pi-plugin + pi-plugin-skills
                        (profiled delegation, collaboration, and durable child-session recovery)
domains/coding/plugins/features/pi-plugin-memory-hermes
                     -> pi-plugin + filesystem locking
                        (default bounded, file-backed curated memory provider)
plugins/providers/pi-plugin-models
                     -> pi-core + pi-plugin + pi-plugin-openai (credential-blind catalog and routing)
other plugins/*      -> pi-core + pi-plugin
pi-runtime           -> pi-core + pi-plugin + pi-agent
apps/pi-cli          -> pi-coding + pi-rpc + pi-acp + terminal and Markdown adapters (optional `daemon` feature adds pi-daemon + pi-plugin-feishu)
                        + pi-media (attachments) + pi-tool-support (Pi read-path semantics)
apps/pi-desktop      -> pi-coding + pi-coding::projects + pi-session + Tauri
pi-plugin-manager    -> pi-plugin (native) + pi-runtime + dynamic loading, HTTP/filesystem installation
                        + optional Cargo/GitHub authoring tools
pi-js-package-manager -> filesystem + npm/git process adapters (no Node dependency)
pi-js-plugin         -> pi-core + pi-plugin (no Node or terminal dependency)
pi-bench             -> pi-agent + pi-runtime + pi-session + pi-core + pi-plugin + pi-test-support (test-only)
pi-eval              -> pi-session + pi-core + pi-plugin + pi-utils
pi-coding-eval       -> pi-eval + pi-coding + pi-js-plugin
apps/pi-eval         -> pi-coding-eval + pi-eval + pi-coding + pi-js-plugin
bindings/pi-napi     -> pi-js-plugin + apps/pi-cli + apps/pi-eval + NAPI-RS
packages/pi          -> Node + jiti + platform pi-napi artifact
```

`apps/pi-cli/src/markdown` is a private frontend module rather than a reusable crate. It owns the
Ratatui-specific incremental Markdown adapter (`IncrementalParser` + `StreamingMarkdownCache`) used
by `pi-cli`; no crate under `crates/` or plugin may depend on it. Settled top-level Markdown blocks
are parsed and rendered once across streaming deltas while mending applies strictly to the volatile
tail block. Keeping parsing, streaming repair, highlighting, and rendering behind its small `render`
interface gives the supported TUI locality without moving terminal presentation into the core
layers.

The standalone Rust TUI deliberately adopts the Codex CLI 0.149 interaction shell while retaining
Pi runtime and command semantics. Its composer is persistent application state; command and skill
completion renders directly below it, queued input previews render above it, and focused model,
settings, or resume selectors temporarily replace the composer through a per-frame `ModalStack`
(`ModalFrame { view, selection, selector }`) that preserves parent selection, scroll offset, and
filter query across nested push/pop transitions and restores the unchanged composer draft on close.
The frontend is pure Ratatui (no `tuirealm` dependency; `SelectionList` owns stateful list
selection directly) organized into seven explicit layers under `apps/pi-cli/src/tui/`:
- `platform/`: terminal setup, raw input decoding (including pre-coalesced Unix `MouseMoved`),
  clipboard (`ClipboardWriter` / `SystemClipboard`), keybindings (`KeybindingsManager`), and
  system/OSC appearance probes (`UiPalette`);
- `model/`: `App` decomposed into seven lifecycle-scoped sub-structs (`SessionMirror`,
  `TranscriptModel`, `ComposerState`, `ModalStack`, `ViewportState`, `HostUiState`, `RenderCaches`),
  semantic `AppMessage` / `App::update`, versioned `TranscriptStore` / `TranscriptMetaStore`,
  wrapped-line `search`, and non-blocking `spawn_blocking` `session_catalog` / workspace scanning
  with stale `request_id` cancellation;
- `ui/`: split `view/` (`layout`, `draw`, `startup_header`, `rich_items`, `exit_ansi`),
  split `diff/` (`inline`, `split`), split `bottom_pane/` (`filter`, `input`, `render`),
  width-aware `layout_cache` (split `transcript_ui_revision` vs `chrome_ui_revision` so chrome/modal
  updates never invalidate transcript layout caches), themes, `presentation`, `tool_renderers`,
  `text_selection`, and `components` (`ComposerInput`, `SelectionList`);
- `commands/`: unified built-in slash-command `registry`, completion queries, async `effects`, and
  a single `router` (`CommandDispatchSource`) ensuring picker confirmations and plugin
  `TuiEffect::RunCommand` never clobber unsent composer drafts or pollute `InputHistory`;
- `controller/`: split `keys`, `actions`, and `mouse` routing with unified focus precedence for
  keyboard, bracketed paste, and overlay occlusion (`occlude_graphics`);
- `host/`: Ratatui ABI v3 bridge (`ratatui_host`) and JS/native `extensions` surface;
- `event_loop.rs`: async Tokio event loop, `PostEventContext` post-event sync, synchronized
  updates, and 120Hz frame pacing (with a thin `tui/mod.rs` facade).

`apps/pi-cli/src/tui/` stays domain- and plugin-agnostic: `/dream` and lifecycle-managed Auto-Dream
live in `pi-plugin-memory`'s `WikiMemoryPlugin` (composed in `domains/coding` with
`CodingDreamHostFactory` whenever `features.memory` is enabled and `memory.json` selects
`provider: "wiki"`), with zero `pi-daemon` IPC forwarding in local CLI/TUI sessions; pre-execution
edit diff previews flow through the injected `ToolPreviewProvider` trait; subscription badge checks
use `auth::is_oauth_authenticated`; and Git branch refreshes run with 2s debouncing on tool
completion without tool-name switches.
`apps/pi-cli/src/modes/attach.rs` reuses the same TUI primitives (`ComposerInput`, `InputHistory`,
`UiPalette`/`Theme`, per-entry cached transcript layout + `StreamingMarkdownCache`, live
`ThinkingDelta` rendering, `ScreenTextSurface`/`ScreenSelection`, `SystemClipboard`,
`ScrollInputNormalizer`, `KeybindingsManager`, animated working spinner, synchronized updates, and
IME cursor sync) for live `daemon.sock` consoles and `--takeover` handoffs.
Both editor and startup submissions defer the working indicator for slash commands until agent
events arrive, matching Pi's separation of command handling from agent execution. Ordinary prompts
retain immediate feedback; image-bearing startup input follows the prompt path. Command dispatch
does not clear or restart progress for an already-running agent, and compaction and shell work keep
their own event-driven status.

Fullscreen text selection is a TUI-owned deep Module. `ScreenTextSurface::capture(buffer)` accepts
only the complete final Ratatui buffer, hiding cell-width normalization, wide-character continuation
cells, coordinate clamping, text extraction, and highlight painting behind that Interface. The view
paints selection after every other widget, including focused bottom views and the project-trust
screen, so no caller can accidentally restrict copying to the transcript. The controller routes
fullscreen mouse gestures through this Module and emits a clipboard write when a non-empty drag is
released. This avoids depending on `Cmd+C` / `Ctrl+Shift+C`, which terminal emulators commonly
consume instead of forwarding to fullscreen applications; forwarded shortcuts remain available for
re-copy and stay distinct from `Ctrl+C`. Animation ticks pause while a selection is active.
Main-screen mode never enables mouse capture and leaves visible-text selection to the terminal.
Semantic `/copy` remains independent and copies the last completed assistant message. The
fullscreen transcript scrollbar matches `legacy/pi` geometry, `auto`/`always`/`hidden` visibility,
and pointer scrubbing, with three deliberate divergences: `fullscreenScrollbar` defaults to
`"hidden"` (unlike `legacy/pi`'s `"auto"` default) so framed cards and transcript content span the
full terminal width symmetrically out of the box; when enabled, scrollbar cells paint right-aligned
1/8-cell hairlines (`▕`, widening to `▐` on hover/drag) flush against the terminal grid's rightmost
edge; and `auto` mode reserves that rightmost column without drawing a full-height track (showing
only the floating `▕` / `▐` thumb while scrolling, while `always` draws the full track and `hidden`
reclaims full width) so right-edge card borders remain intact and unbroken at all times.

`pi-media` owns provider-neutral multimodal byte processing. Its first Module, `image`, owns
magic-byte detection, BMP normalization, PNG/JPEG encoding selection, dimension/base64-size limits,
EXIF orientation and processing hints behind `process_image(bytes, policy)`. At each size it tries
PNG and the configured JPEG quality, then Pi's additional quality steps before shrinking again.
`pi-core::ImageContent` remains the message contract. The read tool and CLI use that Interface on
blocking workers; filesystem paths, settings, clipboard I/O, and terminal state remain with their
owning Adapters. `read` obtains `inputLimits.images.resize` from the current generation's model
capability on each call, falling back to its configured/default policy only when no model resize
profile exists. An empty profile intentionally selects Pi defaults. Decode/conversion/size failures
produce successful text-only omission results, not failed tool calls. Video/audio Modules and message
contracts are future work; Rust and Photon encoder bytes/pixels are not claimed to be identical.

Coding also installs a private, factory-backed tool-result image normalizer after extension
result modifiers. `pi-media::image::normalize_tool_result_images` owns block normalization;
Coding supplies the generation's `images.autoResize` setting and the current model's resize
profile. Successful conversions/resizes preserve surrounding block order and insert their
notes immediately after the image. Failed processing preserves the original image, matching
Pi's generic tool-result policy rather than the read tool's text-only omission policy. Existing
structured output is preserved when normalized display content is patched. The hook awaits
its blocking image work before the scheduler's final event, history, and next provider request.
This is Coding composition using the existing ordered hook/factory seams, not image policy in
the generic Agent/Session runtime or a new session wire format. Generic SDK and private
ephemeral Agents do not acquire implicit Coding hooks.

CLI startup prepares text and image attachments into `SessionInput`, preserved through TUI,
print and NDJSON submission. As in current Pi's `cli/file-processor.ts` and `cli/initial-message.ts`,
stdin precedes file markup and the prompt; image detection uses bytes rather than extensions,
empty files are skipped, and processing failures become inline omission notices. File paths use
Pi's shared read-path resolution. Startup resolves project trust before reading effective
`images.autoResize`; `images.blockImages` remains request-time runtime policy.

The clipboard Module retains its small `ClipboardWriter::set_text` Interface. Its system Adapter
uses the native clipboard first for local sessions, PowerShell as the WSL fallback, and tmux then
bounded OSC 52 for terminal-mediated copying. SSH deliberately skips the remote native clipboard so
copied text reaches the user's local terminal.
Its separate asynchronous read Interface supports local native image/text paste through `Ctrl+V`.

The standard `edit` and `write` tools share a realpath-keyed mutation queue in `pi-tool-support`.
Queued operations stay ordered through caller cancellation and retain their slot until in-flight I/O
settles. Direct writes follow symlinks and preserve hard links, with no undeclared 10 MiB ceiling.
Editing splices only matched ranges back into the original text; fuzzy matching does not normalize
untouched lines, and mixed line endings survive. These are Pi-compatible filesystem semantics, not
an atomic-replacement or sandbox guarantee. Optional hashline editing retains its separate stale
snapshot checks and remains opt-in.
The reviewed [built-in tool conformance inventory](tool-test-conformance.md) ties the current
legacy tool/support test definitions to executable Rust regressions. Cargo checks the frozen
references without a Node or legacy checkout; the optional source-oracle check detects drift,
including shared fixture changes. Definition counts are not a substitute for behavioral assertions
or platform execution. Dedicated macOS/Windows tool jobs complement the full workspace CI gate.

Matching current Pi's interactive mode, RGBA pixels become a temporary PNG and its path is inserted
at the composer cursor; later tool reads process that image through `pi-media`. These files remain
available after exit for saved path references. Pending reads never insert into a replaced session,
changed draft or focused selector. SSH has no native-read Adapter; terminal text/path paste and
startup `@file` remain available. Native clipboard availability is platform/session dependent.

`packages/pi` does not own a terminal frontend. Its product executable creates the JavaScript extension
host and invokes the NAPI `runPi` entry; interactive, print, JSON, RPC, piped-input, and plugin-management
arguments are forwarded unchanged. Its separate `pi-eval` executable reuses that host and invokes
`runPiEval`, so model-backed extension cases exercise the same Jiti loader and callback Adapter rather
than a test-only JavaScript implementation. This keeps extension callbacks in Node without allowing Node
and Rust to compete for raw mode, stdout, editor state, or transcript projection.

Evaluation has three owners. `crates/pi-eval` owns `EvalRunner`, domain-neutral cases and variants,
step execution, timeout/abort cleanup, observations, grading, artifacts and comparisons.
`domains/coding/eval` is the independent `pi-coding-eval` crate, which owns `CodingEvalHarness`,
Coding case options and variants, and isolated Coding product preparation. `apps/pi-eval` owns the
CLI, first-party case catalog and result presentation. `pi-coding` has no dependency on either eval
crate. This is a deliberate Rust architecture choice; it does not introduce a new Pi runtime or
plugin lifecycle.

`EvalRunner::run` creates a temporary workspace and session path, copies a fixture, and invokes a
caller-supplied preparation function once. `PreparedEvalTarget` supplies an existing
`SessionManager`, provider/model report labels, explicit template bindings and an optional
fallible prompt transform. The preparer applies `EvalRunContext::active_tools` before the first
prompt render. The runner owns session creation and shutdown, including cleanup after execution
errors. After preparation, a cleanup task retains the workspace, manager and active operation;
caller cancellation aborts and joins the operation, then completes the same shutdown future
before releasing the workspace. Cancelling while shutdown hooks run does not restart or skip
those hooks. The runner never discovers `.pi` resources or constructs a Coding product. Fixture
and snapshot directory exclusions are explicit runner configuration with no default Coding exclusions.
Case-local Rust `Plugin` factories and prompt capture use `SessionGenerationOverlay`, preserving
factory-backed reload without serializing executable code. Deterministic tests prepare a non-Coding
`pi::AgentHarness` through this same Interface.

`CodingEvalHarness` prepares `pi-coding::Pi` in print presentation mode. It creates the isolated
home/agent directory, copies credential and model bootstrap files, disables memory and MCP discovery,
configures the shell environment and initial tools, and supplies `workspace`, `agent_dir` and `home`
template bindings. It explicitly excludes `.git`, `node_modules` and `target` from fixture copying
and workspace observations. Its optional `JsPluginHost`, extension discovery, native plugin paths
and Pi-documentation prompt treatment stay in this domain Adapter. Real native plugin evaluation
stays on the product loader path: explicit libraries/manifests flow through `Config::native_plugins`,
while trusted project manifests under `.pi/plugins` are rediscovered on reload. The eval layer does
not load dynamic libraries itself. Existing CLI options and artifact schema version 1 remain intact.
The documentation treatment removes only the built-in documentation section, preserving appended
instructions and project context before and after reload.

Comparative evals pair observations by eval set, case identity, and repetition. Correctness lift is based
only on pairs with completed, scored observations; token, latency, and estimated-cost deltas use the same
eligible pairs. Missing, duplicate, errored, and unscored runs remain explicit diagnostics rather than
being converted to failures or zero-valued telemetry. Native session JSONL and normalized observations
are retained per run, while invocation-level `report.json` and `report.txt` are derived artifacts.
Provider-authoring cases validate the reloaded catalog and make a direct completion against a
case-owned loopback fixture through the ordinary models.json provider route. The probe is a transient
native agent plugin, while protocol selection, request-time authentication, transport, SSE decoding,
and usage accounting remain owned by the production provider generation.
The separate native-provider case builds a test-only version-locked `cdylib`, supplies its artifact
as an explicit product plugin, reloads the generation, and probes its success and failure streams
through `SessionContext::complete`. The fixture implements the ordinary SDK `ProviderPlugin` and
`Provider` interfaces; eval adds no provider lifecycle or streaming protocol of its own.

`scripts/pi-dev` is the source-checkout Adapter for that same Interface; `scripts/pi-eval-dev` selects
the eval entry while reusing its build and binding resolution. The shared script incrementally builds
`pi-napi` for Rust's current host target and passes the resulting absolute library path through
`PI_RS_NATIVE_BINDING` before starting the TypeScript host. It never relies on copied package
artifacts, so an older `packages/pi/pi-napi.*.node` cannot shadow the current Rust generation. The
standalone Rust Adapter remains native-only. Before constructing a session, it asks the
`pi-js-package-manager` Module whether the trusted/discovered configuration can require JavaScript;
an active requirement fails with an actionable launcher message unless the user explicitly disabled
discovery. This probe is read-only and never installs or updates a package.

All frontend adapters enter the product through `pi-coding`, whose `Pi` Module owns the shared
product composition and exposes the session manager. It selects first-party components, adapts
settings into owner-defined options, connects cross-plugin capabilities and coordinates prepared
product activation. Domain parsing and validation belong to their owning crates; inner crates must
not depend on `pi-coding::Config`. In particular, the composition layer retains the complete
package/provider activation transaction rather than splitting commits across domain loaders.
Inside `domains/coding`, private `generation` owns generation preparation, trust-before-discovery,
context binding and `PreparedProductActivation`; `composition` owns first-party selection,
ordered Plugin/ProviderPlugin registrations, cross-plugin wiring and active-tool policy.
Its private borrowed `GenerationComponents` view contains only already-prepared native, JavaScript,
MCP, memory and subagent components. Hermes implements `Plugin::prepare`; the product
prepares it once before Skills wiring and retains that same instance for both callback families.
Every candidate product generation repeats preparation through `ProductSessionFactory`. Runtime context
is required (tests supply an explicitly unavailable context); overlays, dynamic catalog candidates, settings and
activation guards are not component fields. `BuiltinProviderSet` prepares the shared HTTP transport
before reading credentials, retaining error precedence, and supplies it to both built-ins and
`ModelsPlugin`. Codex credential/transport overrides are test-only provider preparation inputs,
not runtime-build options. These helpers do not start or commit another generation lifecycle.
Private `configuration` maps snapshots and explicit selections into owner-defined options;
`runtime_inventory` derives product labels from resolved/loaded metadata without loading code.
Their tests follow those responsibilities, with lifecycle/rollback tests retained at the factory
and frontend-facing handoff tests using the Coding product entry point. These Modules retain
the same generation and registration lifecycle.
`Config::features` is a typed, host-captured ceiling for first-party memory, subagents, scheduling,
skills, prompt templates, and session-transfer plugins. `SettingsValues::features` supplies the
generation-local selection from the deep merge of global and trusted-project `settings.json`.
The host ceiling permits every feature; settings default hashline, memory, subagents and schedule
to disabled, while skills, prompt templates and session transfer remain enabled. Coding configuration
intersects the two without mutating the host ceiling, so settings cannot re-enable a host-disabled
feature and removing a settings override can
re-enable an allowed feature on reload. Generation construction gates complete agent/session
registrations and initialization, so disabled memory never loads its provider and disabled scheduling
never starts its worker. Each managed session replacement/reload rereads settings; existing sessions
retain their generation until explicitly replaced. A failed candidate leaves the previous generation
active. Neither the ceiling nor the resolved selection is serialized into session history or mutated
in live registries; disabling a feature does not delete its persisted data. Providers, core tools,
explicit native/JS/MCP plugins, general context resources, and read-only skill-file management remain
independent. This is deliberate pi-rs composition policy, not Cargo dependency pruning or a plugin
security boundary. In particular disabling `features.skills` or `features.promptTemplates` removes the built-in plugin completely, whereas `--no-skills` (`-ns`) and `--no-prompt-templates` (`-np`) match legacy Pi's automatic-discovery suppression by skipping default directories, `settings.skills`/`settings.prompts`, configured packages (and Hermes managed skill roots), while retaining explicit `--skill`/`--prompt-template`, `-e` package, and extension `resources_discover` resources.
Coding's factory-backed `FeaturesPlugin` always registers `/features [global|project]`, even when
every optional feature is disabled. The command selects a settings scope and edits allowed flags
through ordinary native `UiComponent` / `Select` nodes; the TUI owns rendering and keyboard state.
The editor observes selection changes to target its `Space` shortcut. Space toggles the focused
flag, Enter submits the complete draft, and Escape discards it; no extra save row is needed.
Project scope requires the generation's existing trust decision. The editor shows global defaults
or the project's effective selection, preserves the host ceiling, and submits only changed flags
to `SettingsManager::patch_features`. Cancellation and an unchanged selection do not write or
reload. A successful save uses the existing command-session reload capability and the replacement
context for its notice. If reload fails, the saved selection remains available for a retry while
the old generation stays active. This command is a deliberate pi-rs addition; legacy Pi has no
corresponding feature-selection command.
Reload requests include the previous generation's registered tool names, including inactive tools.
Coding separates ordinary built-in base tool selection (`defaultTools`, defaulting to `read`, `bash`,
`edit`, and `write`; `[]` selects no base tools and ignores feature-owned tool names) from first-party
feature activation (`features`, which independently appends enabled feature default tools in canonical
order) and non-first-party direct plugin tools. `Config::selected_tools` (`--tools`) and
`Config::disable_tools` (`--no-tools`) take precedence for the run without registering disabled
features. On reload, Coding combines the registration snapshot with a `LiveRuntimeScopeId`-scoped,
activation-committed `defaultTools` baseline so newly enabled feature tools and base tools newly added
to `defaultTools` activate through `additional_active_tools` (rolling back cleanly if reload fails),
previously deselected in-session tools stay disabled unless newly added to `defaultTools`, and managed
children never gain new tool permissions.
Plugin activation may select an already permitted entry point such as codemode. Other restore
paths retain the saved tool selection and existing plugin-tool activation policy.
Beneath that interface, `SessionManager` and `Session` remain responsible for session behavior.
`SessionManager` owns the runtime factory, manager shutdown, and a private table of active handles.
`Session` is the single cloneable per-frontend handle (with grouped borrow handles `config()`,
`queue()`, `navigation()`, `compaction()`, and `children()`) for current-session operations, events,
and new/resume/fork/reload transitions. There is deliberately no public `SessionRegistry`:
duplicate-key checks and handle bookkeeping are implementation details of `SessionManager`.
`SessionSlot` and `Generation` are crate-private implementation details of the lower-level runtime
and replacement transaction inside each `Session`; frontend adapters cannot bypass the managed
interface, and runtime failures use the shared public `SessionError` / `SessionManagerError`
vocabulary.
`pi-session-core` owns pure v4 state (`SessionState` / `ValidatedBatch`), shared mutation
sequencing, validation, state projection, pure recovery reduction, and async `SessionJournal` /
`SessionRepository` ports. `pi-session` re-exports `pi-session-core` at the `pi_session` crate
root alongside its async `SessionStore` owner. `SessionTransferPlugin` retains only
command policy and a thin compatibility adapter around the codec and `pi-session-jsonl`.
TUI, Desktop, print, NDJSON, and ACP use cross-generation `Session::observe()` to follow
stale-generation replacements, RPC uses `GenerationHandle::observe_events` for zero-lag synchronous
projection, and `Session::subscribe_run()` remains available for generation-pinned consumers. This
keeps generation changes behind one interface while preventing a single in-flight submission from
crossing generations.

`apps/pi-desktop` is an experimental desktop Adapter that provides workspace, thread, Git, file,
terminal, and conversation presentation on top of the in-process `pi-coding` / `SessionManager`
/ `Session` interface. CLI and desktop do not assemble independent provider, tool, skill, or
prompt runtimes; those product defaults belong to `pi-coding`.
`PiRuntimeState` owns native sessions, the Desktop session catalog owns create/open/fork/archive/unarchive/delete
discovery, and one projection Module translates Pi lifecycle events into the UI's `thread/*`,
`turn/*`, and `item/*` vocabulary. The Adapter emits that vocabulary through its own `pi-event`
channel; there is no external app-server protocol or child-process boundary. Registered
workspaces are immediately usable by path; the Adapter has no per-workspace connection lifecycle.
Tool projections preserve canonical tool identity, arguments, structured result details and
cumulative partial results. Tool-result image blocks are projected as image data URLs in live
updates and restored snapshots, alongside the text output and structured details. The frontend
preserves these images through item normalization, keeps their previews outside collapsed tool
groups, and uses the shared image viewer. Desktop renders native tool results and displayed custom
plugin messages through app-owned components. Subagent controls remain native commands, with ownership checked by
the plugin. Directly opened child sessions show saved history and a separate inherited-context
snapshot; presentation does not own live agent execution state.
Desktop session creation delegates path construction to `JsonlSessionRepo`, so its project-scoped
`<timestamp>_<session-id>.jsonl` filename, v4 header ID, and projected frontend thread ID share one
identity just as they do in Pi.
Desktop separates history inspection from runtime restoration. `pi_read_thread` returns the
existing live snapshot or projects saved native history in a blocking task, without constructing a
generation, invoking plugins, subscribing to events or repairing the journal. ID discovery and
isolated-parent lookup read only JSONL headers. Ordinary saved conversations use native
`pi_session_jsonl::read_jsonl_transcript` (backed by `pi_session_core::decode_jsonl_transcript_bytes`): JSON syntax, headers, mutation envelopes, sequence and tree/lane
references pass through the shared reader and validator, while opaque `custom.data` is scanned
without materializing its JSON tree. Native isolated-context/origin data, displayed custom messages,
message wire extensions, context edits and compaction data remain available to the built-in context
projection. `SessionTranscript` carries the main branch, its already-built context, name/header and
all-branch billed usage; it does not expose an operation log or promise complete extension state.
The reader avoids constructing/cloning a full `SessionDocument`, and Desktop reuses the projected
context and branch for token estimates and message identities. Isolated-child presentation retains
the complete-document path for provenance matching. Runtime resume, recovery, plugin projectors and
export still use complete history. This read projection is an additive Rust Interface, not a new
wire format; original JSONL files and extension state remain unchanged.
The frontend requests this preview alongside `pi_resume_thread`, which retains generation preparation
and subscription ownership. Only an untouched preview is automatically replaced by the ready runtime;
live updates, explicit replacements and newer requests invalidate stale hydration. Runtime failures
leave saved history visible with a transient error. This is a deliberate Desktop presentation choice,
not a change to Pi v4 persistence, runtime generation activation or MCP connection ownership.
Archive and unarchive preserve that project-relative path and companion session tree. An unarchive
event includes a freshly projected summary from the restored JSONL so the desktop rebuilds the
title, model, message count, and timestamps instead of publishing an empty thread placeholder.
Session listing batches requested Projects in one blocking task and scans session paths once per
batch. A shared index caches parsed JSONL summaries by path, modification time and file size, pruning
removed paths and refreshing changed files. Stored Project IDs own association; legacy cwd fallback
uses the shared unambiguous Project resolution rule. The frontend does not re-filter those results
against the Project's current directories. Both active and archived listings use keyset cursors bound
to Project, archive state and sort key, with session IDs breaking timestamp ties. Creation order uses
the v4 header timestamp; activity order uses the file modification time. This changes no session wire
format or persistence rule. Superseded frontend requests are discarded, and older pages merge with
current state so concurrent new sessions survive pagination.
The model selector reads the generation-local catalogue from `pi-coding` and sends the exact
provider/model identity back to `Session` (`config().set_model(...)`); thinking selection is constrained by that model's
declared levels and persisted through the session configuration entries. The Adapter exposes no
synthetic read-only, on-request, or full-access mode because filesystem and shell tools follow Pi's
operating-system permission boundary.
AI commit-message generation runs through a disposable Pi session and removes that session after
collecting the response. The desktop has no account-login, hosted-usage, approval, review,
remote-daemon, or external agent-configuration compatibility layer. Its only application-level
infrastructure integrations are the app-owned updater/release-notes flow and Sentry.
Desktop thread snapshots include `command_specs()` from the selected `Session::catalog()`;
command/skill discovery never constructs a throwaway session. On entering a workspace without a
selected thread, Desktop prepares one managed in-memory draft via `pi_start_thread(prepareOnly)`.
Desktop serializes draft preparation per workspace and reuses that handle for command, skill,
and model discovery. Preparation returns a snapshot without publishing `thread/started` or
selecting a visible thread. The first normal `pi_start_thread` claims the prepared handle, so
completion and execution use the same generation; background prompt sessions remain separate.
Both the workspace home input and the conversation composer receive its registered commands
and skills. The existing first-conversation persistence rule keeps an unused draft out of
resume history. Closing/reopening the app rebuilds drafts through the normal runtime factory;
no new runtime lifecycle or command registry is introduced. The Desktop Adapter retains
case-insensitive exact-name priority for `/compact` and `/reload` and reserves `/prompts:*` for
custom-prompt expansion. Completion and dispatch share that priority, hiding conflicting runtime
names while the composer displays a visible collision warning. The imported Fast toggle and its
unused service-tier state have been removed.
All other runtime commands pass through `Session::prompt` once, including transformation and
input hooks; Tauri returns the real handled/queued/completed receipt rather than fabricating an
in-progress turn. Product events continue streaming while the IPC call awaits completion. Handled
receipts do not require AgentStart/Settled and cannot stall local queue draining. Plugin notices
are transient severity-bearing Desktop transcript entries, not persisted/provider messages.
Long-lived Desktop forwarders use `Session::observe()`.
After a replacement they observe the reset snapshot and publish `thread/replaced`
with that subscription's snapshot and the same session's command catalog. The frontend refreshes
history, status, commands, and selected identity together, including reloads that preserve the
JSONL ID. Initial create/resume snapshots also carry commands; no separate catalog IPC or
catalog event listener is needed. This is a deliberate Rust Desktop observation policy, not a Pi
wire/schema change: intermediate generations may be coalesced, and transient plugin notices sent
before the new event subscription is installed are not replayed. Displayed notices survive a
same-ID reload. Failed preparation publishes no change and leaves the old subscription intact.
Historical tool calls/results use their persisted names, arguments and result metadata even when the
original plugin is unavailable. Displayed custom plugin messages retain their type label and use a
generic Markdown/image presentation independent of plugin availability; hidden custom messages stay
hidden. These records are never treated as newly submitted user messages or re-executed tools.
The model selector reads the explicitly selected thread's existing generation, or the managed
workspace draft when no thread is selected. It refreshes after `thread/replaced` and explicit draft
reloads; request/context checks discard stale responses after selection or generation changes.
Catalog reads wait for an already requested resume without opening another session.
Model configuration writes require a successfully loaded catalog for the selected workspace and
thread. Selected-session refresh treats the native current model as authoritative, so a previous
thread's preferences or a stale response cannot undo reload's preserved model selection.
Desktop introduces no generation FIFO or activation observer bookkeeping; it consumes the
manager-published replacement exactly like the other frontends. Dropping the managed handle closes its watch and stops the forwarder;
no liveness polling is needed. Snapshot revisions delimit subsequent events so history captured
at subscription time is not displayed twice. When subscription starts during an active response,
the forwarder also refreshes the completed snapshot on settlement so a missed message-start event
cannot hide that response's final content.
Desktop submission receipts only reconcile optimistic status while their synchronous status
revision is still owned; later lifecycle events or submissions win even before React renders.
Submitted attachments are consumed before awaiting IPC, so a completed turn cannot clear the
next draft's images. Store/forwarder keys
identify managed handles separately from replaceable JSONL IDs: an old saved ID can be reopened,
but is never silently routed to a different current session. Failed replacement publishes no swap
and keeps the old subscription/catalog. Only native registered commands are supported; Desktop
keeps legacy Pi JavaScript runtime extension discovery/hosting disabled and does not emulate TUI
widgets, argument completion callbacks, interactive dialogs, or CLI-only frontend commands.
Desktop image attachments are decoded from data URLs by the Adapter and enter the same
`SessionInput` Interface as text; prompt, steer, and follow-up processing preserve those images
through input hooks, durable queue records, and provider projection.

### Desktop presentation

Desktop uses app-owned components for tool results and displayed custom plugin messages.
The React desktop SDK, extension discovery/reload, custom views, widget publisher and dedicated
presentation IPC (including live child-view observation) have been removed. This is a deliberate
Desktop product change; Rust embedding through `pi`, native plugin execution and Pi's terminal
presentation interfaces remain separate.

Subagent results use the ordinary tool/custom-message transcript. The native plugin still registers
`subagents:interrupt` and `subagents:followup`, validates direct-child ownership and processes those
commands through the existing session prompt pipeline. Opening a child session reads its saved
transcript and read-only inherited context snapshot. No presentation code owns execution state.

Saved `pi.ui.widget` custom records remain opaque journal data and are not rewritten, rendered or
used to authorize commands. Subagents no longer publish those records; their native recovery
checkpoints and ownership restoration continue through the existing runtime.

`pi-rpc` is one external protocol-adapter Module above this session Interface. Its Pi JSON
projector is the single erasure seam for both `--json` and Pi RPC: it emits the coding-agent v3
header, delta-only assistant updates, exact tool metadata/results, committed v4 entry identity, and
optional-field omission without exposing Rust revision envelopes or `Debug` strings. The RPC
adapter owns strict LF-delimited input, command correlation, synchronized stdout, session
replacement subscription, queue/model/thinking/compaction/retry/shell/session commands, and a
narrow injected HTML-export callback. A `toolcall_end` update serializes the tagged tool-call
content block, including `type: "toolCall"` and its optional metadata, rather than erasing the tag
by serializing only the inner `ToolCall` value.

Rust RPC also exposes `navigate_tree` and `set_label` as deliberate product commands for headless
session management. They delegate to `Session::navigation()` checkout, summarized checkout and label
mutation, preserving the existing operation gate, plugin hooks, v4 journal writes and product
events. Current-format conformance drives the Legacy product through its extension command context
and both Rust frontends through these native commands. Each endpoint opens and mutates its own
current session format.

The RPC adapter reports the intended persistent `sessionFile` before lazy materialization so a
client can retain one stable resume path. In-memory sessions omit it. Session Runtime's
`prompt_with_receipt` reports successful preparation as `Started`, `Queued` or `Handled`;
`Started` follows durable-run admission and precedes provider execution. The prompt future still
owns full settlement. RPC returns the corresponding disposition without waiting for that future,
and reports preflight errors as failed command responses. Cancelling a request before its receipt
cancels the pending prompt task; admitted work follows normal session cancellation and shutdown.
RPC input carries `InputSource::Rpc` through commands, input hooks and queue preprocessing.
Extension commands and input hooks run before active-run admission rejects a prompt without a
streaming behavior. Explicit `steer` and `follow_up` requests reject extension commands and can
queue while idle. Idle queue entries retain their live delivery mode and use v4 `nextRun` storage
until the next explicit prompt binds them to its run. Unconsumed live steer/follow-up input keeps
that admission intent across abort/error; settlement itself never restarts the Agent. Reopening
history and explicit `NextRun` input preserve their separate explicit recovery boundary.
`abort` waits for session idleness before its successful response.

Stdio RPC installs its semantic dialog bridge before session startup and keeps reading correlated
UI responses while startup or command hooks await them. `confirm`, `select`, `input`, `editor`
and `notify` use Pi's `extension_ui_request` wire methods. Typed `UiNotification` also carries
status updates, text widgets, titles and editor replacement through `setStatus`, `setWidget`,
`setTitle` and `set_editor_text`. Optional notification levels, dialog placeholders and editor
prefills retain omission separately from empty text. `pi-plugin` owns typed
`UiDialogRequest`/`UiDialogResponse` and notification capabilities, `pi-session` binds them to the frontend, and
`pi-rpc` owns their wire projection. Native helpers preserve their existing return types and TUI
fallback; a cancelled semantic dialog never opens a fallback surface. Unknown or retired response
IDs are ignored. Cancellation, timeout, generation retirement and disconnect release pending
questions; only a live affirmative response grants confirmation. The JS/NAPI capability reserves
cancellable request IDs before async dispatch. Dialog retirement is generation-local, so dropping
the old generation cannot cancel new-generation requests on the shared connection.

Disconnect settlement is an explicit Rust lifecycle guarantee. In the pinned Pi RPC implementation,
a background dialog created without a signal or timeout has no settlement path in process disposal;
process exit alone does not prove its awaiting extension callback resumed. Rust resolves that dialog
as cancelled on connection closure. Extension code after the await can therefore run before exit
in Rust, so callback side-effect equivalence at this boundary is not claimed. The controlled
EOF/HUP/TERM comparisons and their missing legacy observations are recorded in
[RPC conformance](rpc-conformance.md#termination-and-dialog-observation-limits).

Each incoming command starts with one poll in the input loop, matching Pi's eager async dispatch.
Synchronous queries and parse errors enqueue their responses before the loop can reach stdin EOF;
handlers that await output, hooks or other work then continue concurrently. EOF still cancels
pending commands and running work, while the shared output flush preserves responses already
enqueued. A one-shot `get_state` / `get_available_models` probe therefore receives both responses
without keeping stdin open or waiting for unrelated extension commands to finish.
An extension-requested shutdown waits for all outstanding command responses and session
settlement, then drains the event stream before disposing the session. The app owns SIGTERM and
SIGHUP handling: one signal starts disposal, a signal following stdin EOF leaves that disposal
running, and a repeated signal exits immediately. The Node host redirects extension stdout
logging to stderr while Rust retains exclusive ownership of protocol output.

The JSON projection includes the session-authoritative `agent_settled.aborted` flag, cumulative
stream usage and summarization retry progress. Bash updates preserve an optional client request
ID independently of the internal shell execution identity. Command discovery exposes the
registered extension, prompt or skill source metadata. Model cycling uses the session's scoped
models and thinking-selection policy; mutable queue and automatic-operation preferences use the
product-injected settings writer.

RPC notifications go directly through the injected bridge, including during startup and reload.
A bridge that accepts a notification owns its delivery; the session adapter publishes the ordinary
transient notice event only when the bridge does not handle it. One FIFO stdout writer preserves
synchronous notification order relative to subsequent dialogs and command responses. The app drains
it after startup failure, session shutdown and normal RPC loop exit. SIGTERM follows Pi's disposal
policy and skips the final drain; a partially written record may end mid-UTF-8, and its residual
byte prefix has no cross-runtime guarantee. EOF and SIGHUP retain the drain. On Unix the writer
retains partial-write offsets and waits for descriptor writability on the blocking pool. Node's
nonblocking stdout therefore preserves large catalog responses and subsequent events under pipe
backpressure without changing the host's descriptor flags. Notices remain
outside persisted session history. Terminal surfaces stay in the app layer, and the exact-build
native fingerprint requires plugins to be rebuilt for the extended UI capability contract.

`pi-acp` is a sibling external adapter rather than an RPC submodule. It uses the official ACP SDK's
stable-v1 schema and maps ACP connection/session capability negotiation onto
`SessionManager`/`Session`. Its multi-session ownership, asynchronous prompt responders,
cancel notifications, transcript replay, and model/thinking configuration stay independent of Pi
RPC commands and wire types. `pi-plugin-mcp` owns MCP as one feature crate. Its private client
module owns stdio process lifetime, Streamable HTTP (JSON/SSE responses), discovery, qualified tool
names, invocation, result projection, and cancellation. ACP uses its explicit-server
`McpToolSet` interface: it converts per-session `mcpServers` into `McpServerConfig` and injects the
resulting tool-only plugin by a
`SessionGenerationOverlay`. The overlay also carries typed `SessionExecutionOrigin` provenance
(`User` or `Subagent`). Both are carried across live new/resume/fork/reload generation replacement
but are never serialized; reopening a session requires the caller to provide its transient
configuration again. This preserves Pi v4 storage and keeps ACP, MCP, and review policy out of
`pi-core` and `pi-session`.

ACP tool authorization is opt-in through `AcpOptions::request_tool_permissions` and the CLI's
`--acp-permissions` / `--acp-permission-timeout`. `pi-acp` adds its permission plugin last in the
session overlay, after MCP and product argument-rewriting hooks. The hook queues the prepared
call and waits for a session-local decision. The ACP prompt task first projects preceding tool
events, then dispatches `session/request_permission` on an independent connection task, keeping
the ordered dispatcher available for replies and cancellation. Only an offered allow-once reply
before the monotonic deadline releases execution; all other outcomes fail closed with ordinary
tool results. Pending/in-progress projection belongs to ACP, not to the generic Agent loop.
Requests and decisions are transient, isolated per live session and never cached in the journal;
reload retains the channel and load/resume creates a fresh one. This is an ACP-specific product
addition using the existing Pi tool-call hook, not an upstream Pi permission-policy change.
It authorizes the attached session's tool calls, not trusted plugin internals or delegated sessions.
Generic plugin UI confirmations and project-resource trust are separate interfaces.

Pi's experimental framed-CBOR server/client protocol is intentionally outside the pi-rs product
surface. Process integrations use the supported Pi stdin/stdout RPC or ACP adapters rather than a
second proprietary multi-session transport with no CLI entry point.

The TUI startup card reads immutable `SessionRuntimeInventory` metadata from the prepared
`Session` (`session.runtime_inventory()`). `pi-js-package-manager::Resolution` retains the source identity already attached to
each resolved entry: effective package entries use their original `settings.json` source, while
explicit files and automatic extensions retain their resolved path identity. `ProductSessionFactory`
turns those identities into stable labels only after the Node generation prepares successfully, so
the TUI never guesses package names from install-layout segments such as `dist/index.ts`. The
Rust-plugin list is intentionally narrower: it is the ordered intersection of `plugins.json`
reconciliation results and successfully loaded native descriptors. Built-in Rust plugins and
explicit `--plugin` paths remain active but are not presented as configured Rust plugins. Replacing
a session or running `/reload` rebuilds this inventory with the same transaction as the runtime and
session plugin generations, so the frontend never reconstructs registration state from
configuration files or plugin ID conventions.

## Plugin-first rules

1. Tools and commands are registered through `Plugin`. `ProviderPlugin` contributes provider implementations, routing overlays, model catalog entries, and provider request hooks. Agent code has no provider/tool name switches.
2. Agent plugin hooks, provider plugin registration, and provider request hooks each execute in builder order. There is no numeric priority. Statically linked Rust plugin impls use one lifecycle attribute—`#[pi_plugin::plugin]` or `#[pi_plugin::provider_plugin]`—which expands async callbacks without a companion `#[async_trait]`. The agent attribute also derives hook interests. Native plugins get the corresponding behavior from `#[pi_plugin::native_plugin]` / `#[pi_plugin::native_provider]`. `PluginDriver` snapshots an immutable per-hook route when a generation is built. The generation's JavaScript coordinator advertises the supported adapter routes and obtains the active generation-local callback snapshot at each dispatch, so `pi.on()` can add and remove handlers without mutating the Rust route table. Registration still visits every agent plugin; native runtime hooks visit only their exact route, with no catch-all interest or `ALL` fallback.
3. Duplicate IDs are rejected within each plugin system; duplicate tool, command, provider, or model IDs fail runtime construction for ordinary registrations. Before that strict registration seam, the JavaScript adapter applies Pi's tool and command collision policy (deduplicating collisions among JavaScript extensions and publishing unique command invocation names), and registers JavaScript extension tools through `RegisterContext::register_tool_with_discovery_override` so extensions can override previously registered built-in tools (matching Pi's `pi.registerTool` override semantics) while preserving registration order.
4. Registries are mutable only during registration and frozen before Agent construction.
5. `tool_call` runs in order after prepared provider arguments are validated, chains argument patches without revalidation (matching Pi), and lets the first block decision win. It is the intentional fail-closed exception: a hook error fails that tool call. Every typed `Plugin` callback receives the same `Arc<AgentContext>` snapshot for the batch, including the current system prompt, transcript with the requesting assistant message, and active-tool names. The JavaScript extension Adapter projects Pi's narrower extension event and does not serialize this native context into Node.
6. `input` receives text, images, source, and optional streaming behavior. Text/image replacements chain in registration order, `Handled` stops the submission, and a hook error is recorded as a generation-local plugin diagnostic before later hooks continue.
7. `before_agent_start` runs once per prompt/continue invocation in registration order; prompt replacements chain and injected messages are accumulated for that run only. Hook errors are diagnosed and skipped without discarding earlier replacements.
8. `context` runs before every provider request and chains message replacements without mutating the persisted transcript. `ContextEvent.messages` is an `Arc<Vec<Message>>` read snapshot; only an explicit owned replacement changes the next hook's input. Hook errors are diagnosed and later hooks still run. Generation construction groups adjacent context routes sharing the same `ContextHookBatch` object; an unrelated route splits the group. Native callbacks retain their ordinary per-plugin dispatch by default.
9. `tool_result` receives that same batch context and chains content, details, usage, `added_tool_names`, and error patches. Hook errors are diagnosed and skipped; they do not rewrite a successfully executed tool result into a failure. `added_tool_names` then survives the tool-result message and session/provider projection. `ToolResultEvent.interrupted` is set only when the run's abort signal settled an executing call before its tool returned; the result is then the scheduler's `Operation aborted` placeholder. Hooks that react to interruption read this marker, never the placeholder text, which a tool may also return. Calls aborted before execution produce an immediate result and skip `tool_result`, as before. Legacy before/after tool hooks remain compatible.
10. Lifecycle events are delivered through independent plugin methods (`agent_start/end/settled`, `turn_start/end`, `message_start/update/end`, and `tool_execution_start/update/end`) in registration order. `agent_start`/`agent_end` belong to each low-level run, while session orchestration emits `agent_settled` once no automatic retry, compaction, or queued continuation remains and before publishing the product settled event. Turns use a zero-based per-run index and `turn_start` also carries its millisecond timestamp. `message_end` may replace a message while preserving its role; each valid replacement becomes the next hook's input and the final message is used by Agent state, listeners, provider context, tool scheduling, and persistence. A validated plugin context may append extension state while the owning prompt operation still holds its outer gate, including during `agent_settled`; direct idle-time callers retain the ordinary busy exclusion. Observer errors and invalid cross-role replacements are diagnosed and skipped without failing the run.
11. A native plugin is trusted in-process code; the loader and trait interfaces are not a sandbox.
12. Registered slash commands own both their `CommandSpec` and execution. A `TransformInput` result then passes through `input` hooks in registration order before the agent run; `Handled` stops the submission. Text preprocessing retains both the product-facing submitted text and the effective model text rather than requiring a frontend to reverse an expansion.
13. `before_provider_request` runs after a concrete provider has serialized its final wire payload and before transport. Replacements chain in provider-plugin order; hook errors are diagnosed and skipped so later provider hooks still receive the last valid payload.
14. Built-in HTTP providers cross the shared `post_json_with_provider_hooks` Interface after assembling their final headers. `before_provider_headers` chains a header map in provider-plugin order, preserves `null` deletion tombstones until all hooks finish, and only then produces transport-ready strings. `after_provider_response` observes status and decoded response headers before the body stream can be consumed. Both hooks isolate failures as diagnostics and continue in registration order.

Registered commands can supply finite ordered `UiCompletion` argument candidates through
`RegisterContext::register_command_with_completions`. Registries freeze the candidates with the
command and reject duplicates before changing either. `FrozenRegistries::command_completions` and
`SessionCatalog` expose detached generation snapshots; tool-scoped views without commands also
exclude their completion metadata. The generic positional matcher preserves owner order, exact
preceding words, current-word prefixes and trailing continuation spaces. It is not a shell parser
or an executable completion callback. The CLI owns selection/rendering and refreshes this snapshot
on generation replacement; it contains no MCP/server-name completion dispatch. Merely completing a
draft cannot execute a command, connect a server or materialize a session. Failed candidates leave
the old command/completion catalog intact. This additive registration/catalog contract uses the
existing native exact-build fingerprint and requires SDK rebuilds without changing command vtables,
exported descriptors, loader policy or lifecycle ordering.

## Unified plugin ownership and preparation

This is a deliberate Rust API change, preserving Pi hook semantics and Pi v4 storage. `pi-plugin`
owns the single `Plugin` interface for Agent/tool/command and Session callbacks. `ProviderPlugin`
remains independent. A generation rejects duplicate Plugin IDs across both callback families.
Executable Tool/Command/Provider contracts, capability contexts, registries, drivers and ModelRuntime
live with these interfaces. `pi-core` retains foundational values and `session` wire DTOs. Neither
crate depends on Agent, Runtime, Session, SDK or loaders; outward runtimes implement capabilities.

Agent, Session and Provider hooks return `PluginError`; Session has no separate error or diagnostic type.
`PluginDiagnostic.hook` is a typed `PluginHook` covering Agent, Session and Provider hooks, with
custom names retained for plugin-owned background operations. Its wire representation remains a
hook-name string. Optional `generation` metadata is populated for Session and Provider callbacks;
Agent/Input callbacks have no generation number in their dispatch arguments and leave it absent.
Observer dispatch shares small private macros; patch chaining and cancellation remain explicit.
Production `pi-plugin` uses `futures-core::Stream` and Tokio channels only. Test executors/runtime
features are development dependencies; `pi-core` uses `tokio-util` for cancellation and no longer
pulls in the full futures facade. `pi-plugin` explicitly reexports its foundational core API so new
core types do not silently enlarge the plugin surface.

`Plugin` owns `Options` and `prepare(&PrepareContext, Options) -> Result<Option<Self>, PrepareError>`
alongside registration and Agent/Session callbacks. `ProviderPlugin` owns the same construction
members independently; there is no separate construction trait. Both members require `Self: Sized`,
preserving the heterogeneous `Arc<dyn Plugin>` and `Arc<dyn ProviderPlugin>` runtime collections.
`prepare_plugin` requires only `P: Plugin + 'static` and cloneable options, and runs preparation once
per candidate runtime generation. Ordinary closure factories remain available. Static plugin macros
supply unit options when omitted; default preparation reports that host-injected plugins require a
factory instead of silently disabling them. `None` explicitly disables an instance. No `new()` is
required. Native macros invoke the owning trait's `prepare`: `factory` requires its implementation,
while configuration-free exports get a generated implementation using `Default`. Native option
types additionally implement JsonSchema. This is a deliberate Rust author-interface simplification;
native symbols, descriptor layout, generation ordering and Pi wire/storage formats are unchanged.
The existing exact-build fingerprint requires native libraries to be rebuilt against the new SDK.

`PrepareContext` contains an immutable `WorkspaceSnapshot`, the explicitly supplied `agent_dir`,
and the host's resolved `project_trusted` decision; `cwd()` derives from that workspace. The
read-only `project_trusted()` accessor describes permission to enable project-local settings and
resources, matching Pi's `projectTrusted` / `isProjectTrusted()` concept. Trust resolution remains
host policy; it is not a plugin option or a filesystem/tool-execution permission. Coding resolves
it before each candidate generation and passes the same value to preparation and resource discovery.
`prepare_plugin::<P>(agent_dir, project_trusted, options)` constructs the context from the candidate
workspace. The generic runtime neither resolves project trust nor discovers a default profile or
creates plugin data/cache directories. Native loading passes the same host profile root and trust
decision, retains package paths only for manifest/artifact resolution, and no longer exposes load
scope or a per-factory generation counter. Plugins own their file layouts and any explicit resource
path options. This deliberately simplifies the Rust preparation interface; native libraries must
be rebuilt through the existing fingerprint check, and runtime generations remain unchanged.

Plugins own reading and validating their config files. Recommended precedence is explicit optional
overrides, plugin file, then defaults; the framework imposes no product settings schema. `Options`
contains user-configurable plugin inputs, while `PrepareContext` carries host facts. The generic
native loader passes manifest options without knowing plugin fields; product composition does not
synthesize private options from unrelated host state. A factory
may retain caches outside generation instances and reuse expensive resources after comparing all
relevant inputs (effective config, code/resource content, paths and trust). Equal settings alone do
not skip generation validation or justify reusing mutable session state. Preparation must not
activate background work or mutate live registries; activation remains session_start and cleanup
remains session_shutdown/Drop. Failed candidates are dropped without touching the live generation.

Native ABI 35 exports only `Plugin` (kind 1) or `ProviderPlugin` (kind 2), retaining the
`pi_plugin_create_v26` / `pi_provider_plugin_create_v26` constructor symbols. Manifest kinds are
`plugin` / `provider`.
The descriptor rejects older ABI versions before resolving constructors; those libraries must be rebuilt.
`pi-plugin` is the single author-facing crate. Its default API covers static plugins, and its
`native` feature enables `pi_plugin::native` descriptors/options, schema support and native export
macros (`#[pi_plugin::native_plugin]` / `#[pi_plugin::native_provider]`). The feature pins the JSON
map representation crossing the ABI. `pi-plugin` also always enables tokio's `parking_lot`
feature: hosts share tokio synchronization types (inside `AbortSignal`, for example) with native
libraries, the feature changes their layout, and a host dependency can enable it indirectly through
`tokio/full`. Pinning it keeps host and plugin layouts identical regardless of
the host's other dependencies. Ordinary builds avoid schema dependencies and ABI source
fingerprinting. Only the audited native module permits unsafe code; plugin contracts remain safe.
`pi-plugin-macros` remains a separate proc-macro crate and is reexported by `pi-plugin`.

`pi-plugin-manager` owns `loader`, `install`, and `authoring` modules. Default features enable
loading and installation; optional authoring adds scaffold/build/package/publish operations.
Loading depends outward on `pi-runtime` to adapt generation factories, so it cannot live inside
`pi-plugin`. Installation can be built independently of native loading, and loader-only builds
avoid HTTP installation dependencies. These are packaging boundaries, not new lifecycles;
manifest/lock formats, project trust, immutable generations, transactional activation and pinned
library lifetime retain their existing semantics.

## Runtime generations and reload

`PiRuntime` keeps a reusable blueprint and publishes immutable runtime generations. A generation contains the agent and provider plugin drivers, the frozen `ModelRuntime`/registries, and the assembled base prompt that must move together. Agent plugins may contribute tools, commands, input processing, and lifecycle hooks; provider plugins have a narrow surface for provider/catalog registration and provider request lifecycle hooks.

`reload()` prepares the complete next generation off to the side, validates it against the current provider and active-tool selection, waits for the active run to settle, and then swaps one `Arc<AgentRuntime>`. A failed factory, duplicate registration, or incompatible provider/tool selection leaves the prior generation untouched. Each agent run captures one generation before invoking hooks or resolving providers and tools, so a run cannot observe a mixture of old and new plugin state. Hook-interest routes are rebuilt with the candidate generation and never mutated after publication.

Use `plugin_factory` / `try_plugin_factory` for reloadable agent plugins and `provider_plugin_factory` / `try_provider_plugin_factory` for providers, catalogs, routing overlays, and request hooks. Their pinned `plugin` / `provider_plugin` and `*_arc` forms intentionally reuse an instance, primarily for stateless plugins and externally observed fixtures. `pi-plugin-manager::loader` adapts version-locked dynamic libraries through the existing type-erased fallible factory seams and never mutates live registries in place.

Whole-session product reload preserves the current selected model, including explicitly selected
models absent from the catalog, instead of reapplying startup CLI model arguments. Restored tool
selections normally intersect the candidate registry. A product may additionally classify exact
selection candidates through `SessionOptions::tool_selection_availability`: `Denied`,
`TemporarilyUnavailable`, or `UnresolvedUntilInventory`. The convenience
`temporarily_unavailable_tools` allowance is subordinate to an explicit classification. Desired
selection remains in the existing v4 selection entries/header baseline; effective selection is
projected separately. Denied names are pruned, temporary names can resolve on exact registration,
and unresolved names stay withheld until the product resolves their identity. This is selection
policy, not a substitute for registry visibility or the tool capability ceiling. Empty policy keeps
the previous behavior. Passive restore/capture preserves only currently selected withheld names;
explicit deselection, including an empty selection while pending, replaces that intent.

`RestoredSessionConfiguration::historical_selected_tool_names` is a read-only candidate union from
the header, selection records across branches/lanes, and accepted recovery writes. It creates no
wire fields or files and never selects a historical name on the current lane. It lets products
prepare allowances for in-generation tree checkout. Only the selected lane is desired intent.
`Session::config().desired_active_tools` (and `GenerationHandle::desired_active_tools`) exposes this live distinction to Rust hosts; plugin
`active_tools` remains effective-only. `pi-coding` supplies non-first-party plugin tools (plus reload
feature and incremental `defaultTools` additions) to activate for user sessions through
`SessionOptions::additional_active_tools`; `pi-session` only merges and deduplicates these names.
Managed subagents receive no such additions, preserving their tool capability ceiling. MCP can
reactivate an already permitted entry point on startup.
This follows current Pi's reload extension-tool and incremental `defaultTools` activation while keeping
native, feature, and MCP registration behind the same generic seam. Disabled built-in choices remain intact.
After all loaded-session initialization checks pass, resolved model/thinking overrides and tool
changes are appended together using existing v4 configuration entries. This Rust persistence
adaptation keeps subsequent reload and context replay consistent without materializing an unsaved
session. Ordinary resume still gives an explicit model request priority over the saved model.

Product wiring installs one unified Plugin set and an independent ProviderPlugin set through
the runtime generation builder. Crate-private `Generation` retains the exact same `PluginDriver`
and supplies Session identity and generation through `SessionDispatchContext` on each dispatch. It
has no separate driver, plugin registration or construction surface. Each `Session` uses
crate-private `SessionSlot` for cross-system atomicity. The injected `SessionGenerationFactory`
receives `SessionGenerationRequest`—runtime scope, storage key, optional session file, start
reason, reload model, optional `SessionInitialState`, restored configuration, header metadata/wire
fields, and the transient overlay—and returns a `PreparedSessionGeneration` containing `PiRuntime`,
`SessionOptions`, plugin context bindings (`bind_plugin_context`), read-only observer bindings
(`bind_generation`), and staged product activation (`with_activation`).
`SessionSlot` alone resolves Create/Open/Reuse targets, attaches or reuses the `SessionStore`,
applies fresh-session state, injects parent/session identity, and constructs the `Generation`.
Adapters therefore do not duplicate storage and recovery branches. The resulting generation carries
registration inventory as generation-local metadata; it is not persisted into Pi v4 session data
and does not introduce another plugin lifecycle. Product state outside the session object, including
prepared package activation and dynamic-provider overlays, remains owned by the prepared generation's
activation transaction. Dropping an unactivated candidate rolls that state back through its RAII
guards; activation commits it immediately before the new generation's `session_start`. Preparation
therefore has no published product-state commit of its own.

`SessionManager` adds the manager-owned activation boundary around that lower-level transaction.
Initial acquisition cancelled while waiting for the lifecycle gate starts no work. Once the gate is
acquired, generation preparation, `session_start`, and manager registration run as one owned operation;
dropping the requester detaches the unfinished operation so committed external state cannot be
stranded without a managed session. `Session` uses the same rule for replacement:
`ManagedSessionReplacement` owns the operation and its write guard through preparation, ordered
old-generation shutdown, new-generation start, and watch publication, detaching that remainder only if the
requester is dropped. Manager shutdown is the stronger lifetime authority: it marks the manager
closed and cancels an in-flight replacement before waiting for the lifecycle write guard. Dropping
that unpublished candidate retires its plugin generation (including active `session_start` callbacks),
then shutdown acquires the guard and drains the registered sessions without a reload/shutdown
cycle. Per-session close uses the same ordering with slot-local cancellation registrations. Before
waiting for the write guard it walks the currently registered isolated ownership tree, marks the root
and every descendant closing, and aborts each unpublished replacement; once it owns the guard it
walks the tree again so a child acquisition that was already in flight is still drained. This avoids
an owner-close/descendant-reload cycle while leaving the manager and unrelated sibling trees open.
Cancellation also covers an activated candidate blocked in `session_start` before publication: the
candidate is retired, the old closed generation is not replaced, and tree shutdown completes under
the same guard. Its unresolved `SessionReplacementRequest` owns manager policy such as active-key
checks, then resolves to one
`ResolvedSessionTransition`. The internal slot exposes only `transition`; the manager write guard
serializes that call through publication, while `Generation::begin_replacement` excludes mutations
of the captured generation. The slot therefore needs no second transition mutex: it captures the
current generation once and checks its liveness before dispatching to private lifecycle implementations.
The captured `Generation`'s typed `SessionLifecycle` (`LifecyclePhase::{Open, Transitioning, Closed,
ShuttingDown}`) is also the sole source of open/closed state; the slot does
not maintain a parallel closed flag.
Runtime preparation and lifecycle failures use `SessionError` directly; manager `Closed` and
`UnknownSession` policy is decided before crossing this seam. Dropping the requesting future after
that point discards only its result; it cannot leave a closed old session unpublished or release
target-path ownership early. This is a Rust cancellation-safety guarantee
at the product-session seam, not a Pi wire or lifecycle-order divergence.
`pi-plugin-manager::loader` discovers global manifests and trusted project manifests, resolves explicit
`--plugin` paths, verifies a C-layout descriptor before resolving an exact-build Rust constructor,
and partitions packages into unified plugin factories and independent provider factories. It snapshots
each dynamic library by content hash before loading, so rebuilt artifacts receive a distinct path
while unchanged content reuses one process-pinned handle. Libraries remain pinned for the process
lifetime because plugin code may retain worker threads. Package metadata and artifact lifetime are
loader concerns rather than a fourth lifecycle or cross-lifecycle bundle.

Native ABI 16 adds aggregate usage/provider-call results to ephemeral Agents and
`SessionContext::record_usage` for detached parent-session accounting. Native ABI 15 replaces the
core tool-run state container with `ToolContext::run_id()` and explicit invocation-private
Agent-plugin attachments. ABI 14 added optional detached compaction to
`SessionContext::run_ephemeral`, typed execution origin inspection, and typed tool state (now
removed from core). ABI 13 added inherited effective
prompt/history, optional bounded history replay, per-invocation tool observations, and aggregate
input budgets to the ABI 12 ephemeral entry. `pi-plugin` owns the request/outcome contract, `pi-runtime` executes the
normal Agent loop, and `PiPluginContext` forwards without the multi-session manager or parent
operation/reload gate. The call pins a generation and reuses providers and request-time auth.
Model/thinking default to the parent. All parent-active schemas remain advertised; only the
requested subset may prepare arguments or execute. Tools receive the same run identity as plugin
hooks, but no parent-session/model-control/UI capabilities. Core stores no plugin state or tool
observations. `EphemeralSessionRequest.plugins` explicitly attaches private `Plugin`
instances without a separate hook allowlist. The ordinary Agent driver awaits interested plugins
in registration order, including prompt/context, Agent/turn/message, and tool hooks. Prompt and
context patches affect only the private Agent. Tool blocking, initial argument validation, and result
patching remain intact. Duplicate IDs fail before the provider runs. Private plugin registration
is not invoked, so published generation registries remain immutable. This is reuse of the existing
Plugin driver, without another plugin lifecycle. Parent agent/session hooks do not run. The bare
Agent entry does not run the product `input` pipeline or emit `agent_settled` or Session
lifecycle events. This is a capability boundary, not a sandbox for trusted native code.

The fork has no `SessionStore`, managed handle, frontend forwarding, or external worker. Completion,
timeout, cancellation, and dropping the future release its private plugin instances and abort its
provider/tool signal. Stateful attachments are fresh per invocation, not shared through request clones.
Cleanup uses plugin-owned RAII, since cancellation or dropping the future can bypass `agent_end`.
Completed tool side effects are not rolled back. It remains usable inside awaited compaction and
shutdown hooks before generation retirement. Ordinary managed subagents still use launch/wait/abort.
Optional compaction runs only between completed tool iterations, after the first full replay. It
reuses the pinned provider path for tool-free summaries, applies caller-supplied retention/token
limits, and replaces only the fork's private context. Summary input/cache usage counts toward the
same aggregate budget; timeout, cancellation, and invalid summaries cannot commit to the parent.
The ephemeral turn controller settles compaction before its stop decision so a failed summary or
exhausted summary budget prevents another request; it applies a successful context replacement
only when `prepare_next_turn` is called for a continuation.

Native ABI 11 added `SessionContext::complete`: a tool-free, transcript-free provider completion
for bounded, tool-free plugin side work. Direct completions pin the immutable
runtime generation and resolved model for their entire retry loop, rather than acquiring the
parent prompt's reload mutex. This lets lifecycle hooks await them without self-deadlock. An
in-flight standalone completion may finish against its pinned old generation after a runtime
reload; that generation's plugin context remains alive until its last owner is released.
Native ABI 10 adds inherited model,
thinking, and active-tool selection to fresh isolated sessions.
Native ABI 9 added fresh isolated-session launch, wait, and abort to the generation-bound
`SessionContext`. Native ABI 8 added asynchronous semantic confirmation to the `UiContext`, allowing
trusted Rust plugins to request a yes/no decision without owning terminal input or rendering.
Native ABI 7 replaced cumulative `message_update` ownership with one shared read-only
`AssistantStream` handle plus the current `StreamEvent` delta. A native hook can clone the handle
in constant time and calls `snapshot()` only when it actually needs the cumulative assistant
message. It also makes command-session reload return the fresh `ReplacedSessionContext` instead of
silently retiring the caller with no continuation handle. ABI 7 retains the generation-bound
`PluginContext` added in ABI 5 for agent, input, tool, command, provider, and session callbacks. The
public Rust interface exposes three explicit domain capabilities on each typed callback context:
`context.session`, `context.models`, and `context.ui`. It has neither a
pass-through `context.pi()` namespace nor a generic `context.runtime` bucket, and it does not use
implicit `Deref` to hide method ownership. Ordinary callbacks receive read-only model/catalogue and
session-inspection capabilities plus the non-replacing `abort`, background `compact`, product
`shutdown`, direct-completion, ephemeral tool-loop controls, and detached usage attribution. A
plugin calls `SessionContext::record_usage` to append a signed adjustment record with typed usage
and optional task details; it does not create a message or alter provider context. The capability
remains valid through an awaited shutdown hook and closes when that generation retires. A direct
completion carries an explicit system
prompt and message list, uses the active model and request-time credentials, has no tools, and does
not mutate the parent transcript or emit agent lifecycle events. Command callbacks additionally receive awaited message delivery and stronger
session/model capabilities for replacement, navigation, reload, and selection. Tool argument
preparation and execution receive the same
generation-bound `ToolContext`, so validation shims cannot escape the product capability lifetime.
The `plugin::capabilities` module in `pi-plugin` owns only dependency-inward domain interfaces,
typed capabilities, and `PluginContextEpoch`. `SessionContextAccess`, `ModelsContextAccess`, and
`UiContextAccess` keep the internal seam aligned with the public capability fields;
`PluginContext` is only their aggregate marker. `PluginContextHandle` enforces generation and
command scope but does not duplicate the domain method surface. `pi-session::PiPluginContext`
implements those interfaces against the actual crate-private `Generation`, `Session`, and generation-local
`PiRuntime`. It hides weak session links, command scope checks, queue policy, replacement
transactions, semantic UI notices, and the injected frontend confirmation bridge. Retained
contexts fail with `Retired` after their generation is replaced. `SessionContext` exposes typed
active-tool, tool-catalogue, and command-catalogue reads in addition to coherent snapshots.
`SessionContext::set_active_tools` uses the existing idle-session configuration transaction and
ordinary v4 persistence. `tool_reaches_tools` queries the registered executable's `Tool::reaches_tools`
capability; scoped denied tools cannot advertise this capability. Both operations honor epoch retirement.
Successful create, fork, switch, and reload operations resolve a fresh
`ReplacedSessionContext` from the newly active runtime generation rather than rebinding the old
capability. ABI 4 added
`ProviderPlugin` header/response lifecycle hooks, ABI 3 added the required `Plugin`
hook-interest contract, and ABI 2 added the `AgentContext`/`added_tool_names` surface. The native
agent export macro derives its contract from the callback methods in the annotated impl, so authors
do not maintain a second hook list. The loader reads the stable C descriptor first and rejects older
ABIs before resolving any versioned Rust constructor symbol (currently ABI 49), preventing a stale in-process plugin from
crossing the changed trait boundary.

Callback metadata is read-only and exposed through accessors such as `plugin_id()`, `run_id()`,
`cwd()`, and `signal()`; only the typed `session`, `models`, and `ui` capability fields remain public.
Host-created callback contexts have no public `new()` constructor. Explicit `standalone()` tool and
command contexts advertise that product capabilities are unavailable. For coherent history reads,
`SessionContext::snapshot()` captures session identity, current branch, entries, leaf, labels, and
the raw extensible wire values at one revision. `SessionEntryView` types stable metadata while
preserving unknown fields through `raw()`, so native plugin ergonomics do not weaken v4 replay
compatibility.

Native package distribution is a separate deep module at `pi-plugin-manager`. Editable
`plugins.json` contains ordered intent; target-specific `plugins.lock` is the exact resolution and
durable installation record. Its intent digest lets startup and `/reload` avoid remote work when
the editable intent is unchanged, while local package roots are also checked for rebuilt artifacts
or changed manifest defaults. Local packages, direct HTTP/GitHub Release manifests, and a static
HTTP Registry resolve into immutable `plugins/store/sha256/<digest>` blob files. Automatic reconcile
reuses versions already selected by the lock; changing intent does not implicitly upgrade unrelated
packages. The manager verifies artifact SHA-256, selects the exact Rust target triple, preserves the
explicit `plugins.json` array order, and replaces a generated `plugins/installed` activation view.
Native plugin manifests do not declare runtime plugin dependencies: Rust crate dependencies remain
build-time concerns, and hook registration order remains consumer policy rather than a package graph.

`ProductSessionFactory` in `domains/coding/src/generation.rs` is the production Adapter at the
generation-construction Seam. It prepares global package state and, after trust resolution, trusted
project package state before native discovery. The manager holds a package-state guard and retains
the previous lock and activation view until the complete runtime and session generation prepares
successfully. Failed native loading or plugin initialization therefore rolls package activation
back together with the generation; success transfers the prepared package state into the generation
activation transaction and publishes it only when that generation activates. The same factory is used
for initial sessions and `/reload`. The loader consumes only the local activation view and does not
know about networks, semver, registries, install commands, or package transactions. This distribution
layer does not introduce a fourth plugin lifecycle or mutable runtime registries.

The current static Registry is signed-data-ready transport only: SHA-256 proves downloaded content
integrity but not publisher identity. Publisher signatures, Git repository and OCI adapters,
package update/rollback commands, and store garbage collection remain explicit package-manager
milestones.

## Desktop native-plugin management

Settings → Plugins is a deliberate Rust/Desktop management extension, not a port of Pi's
npm/git extension settings. `pi-coding::plugins::PluginLibrary` owns scoped package access and
project-trust policy; the Tauri Adapter delegates package inspection and explicit
install/sync/remove operations to it. `pi-plugin-manager` remains the sole owner of
`plugins.json`, `plugins.lock`, package resolution and activation. Browsing never reconciles,
downloads, constructs a session, loads a dynamic library, or grants trust. Package snapshots
preserve configured-but-not-installed rows and report malformed or busy state as diagnostics
rather than silently presenting an empty successful installation.

Plugin-resource management uses `ProjectTrustService::evaluate_resource_access`, a read-only
policy query that does not treat an empty project's lack of resources as permission to install
its first executable resource. It retains the existing override, remembered decision,
nearest-ancestor store and default-policy precedence. It never prompts, remembers a decision,
or creates a trust lock/file. A resource-free startup's implicit allowance is not cached as
resource authorization, while explicit session-only trust remains authoritative.
Trust writers retain their shared sibling lock and publish through
atomic replacement, allowing this query to read a complete document without writing. Project
operations check this policy on the backend rather than trusting a disabled UI control.

Installation and active-generation state are intentionally different. The package snapshot
reports configured intent and installed lock metadata; a separate read-only query observes an
explicit existing workspace/thread. The generation inventory currently identifies only configured
native plugin IDs, not their loaded scope, artifact hash, options or version. The Desktop therefore
shows those IDs separately and does not label an installed row/version as loaded by joining its ID
to that inventory. It does not claim a complete inventory of built-ins, explicit-path plugins or
JavaScript extensions. Missing or mismatched session context is an observation error, not permission
to open or create a session.

Management changes disk state only. Explicit sync retains satisfying locked versions rather than
acting as update. A user-requested session reload uses the existing replacement transaction and
frontend catalog/event refresh path; failure keeps the current generation intact. Successful
package installation is not native ABI validation, and a later failed reload does not imply that
the earlier explicit package operation was undone. There is no enable switch, settings-form schema,
permission sandbox or publisher-authentication claim. Native code remains trusted in-process code;
SHA-256 establishes content integrity, not publisher identity.

## Native plugin authoring

Native plugin authoring is an outer Module at pi-plugin-manager::authoring, exposed through the CLI's
plugin new/package/verify/merge/publish/registry-entry commands. This is a deliberate Rust product
extension to Pi's npm/git author workflow. Cargo metadata and compiler messages locate the
cdylib, while the existing loader owns descriptor/ABI/fingerprint checks. Packaging generates
both the local manifest and the installer's shared version-one ReleaseManifest; it does not
create another runtime registry or installation record. Outputs never replace an existing
directory, and source files or credentials are not included in release assets.

Each platform builds and validates on a native runner. Merge checks immutable snapshots of all
input files and emits a deterministic multi-target release manifest, with no claim that foreign
binaries have been loaded. Normal verify additionally requires this host's artifact to pass the
loader; integrity-only verification explicitly omits that check. GitHub publication snapshots
the checked files before creating a draft and uploading only the listed manifest/artifacts;
existing releases are not overwritten and publication failures retain their draft.

Scaffolds pin a full SDK Git revision (or use an explicit local checkout), the host's Rust
toolchain and a seeded dependency lock. Independent crates.io publication remains open because
the SDK fingerprint currently consumes the complete workspace source/lock layout. The author
tools preserve the current ABI and the existing exact-build compatibility policy.

## End-to-end validation

The in-process Rust test in `e2e/tests/runtime_agent.rs` covers prompt assembly, plugin hooks,
production filesystem tools, agent loops, and session persistence through a deterministic scripted
provider. It is included in `cargo test --workspace`, but bypasses argument parsing and
`ProductSessionFactory` and is not black-box product coverage.

The dedicated black-box CLI/Node product scenarios and their local SSE/process harness have been
removed to reduce test infrastructure and fixture maintenance. No replacement product-E2E layer
is implied: complete process-to-provider tool-loop coverage is now an explicit gap. The frontend
example retains the project resources used by Rust acceptance and Node extension-host tests, but
not the unrelated copied skill collection; npm is its sole maintained frontend package manager.

Focused Node host and Node/NAPI bridge tests remain in `packages/pi/test`. CI runs the bridge
checks against a freshly built native binding, and release builds retain their native bridge smoke
checks. Bridge smoke cases launch a bounded child process with explicit stdin EOF and isolated
configuration rather than calling the native CLI inside a node:test worker whose input pipe stays
open. This is test-owned process isolation, not a change to the CLI's piped-input contract.
These narrower tests do not prove the removed end-to-end scenarios. Real-provider checks
remain a future opt-in layer, and fullscreen interaction requires a future PTY Adapter.

## Product packaging and release

Product distribution is an outer Release Module and does not add a runtime, session, frontend, or
transport layer. `packages/pi/scripts/release.ts` is its command-line Interface: it validates the
single product version, emits the CI matrix, builds one native target, assembles npm packages, and
publishes already-verified tarballs while validating each successful npm publish result against the
exact package identity and tarball integrity.
`.github/workflows/release.yml` is a thin Adapter that supplies native runners and an npm OIDC
identity to that Interface; target naming, package layout, checksums, publication order, and smoke
tests do not live in workflow YAML.

Release Please is a version/changelog Adapter, not a second Release Module. Its release PR updates
the authoritative Cargo version, the npm manifest and lockfile, and `CHANGELOG.md` as one change.
Cargo's generated lockfile does not have a stable key that Release Please's generic TOML updater can
address, so the Release Module discovers every workspace member that inherits the workspace version
through Cargo metadata and synchronizes only those lock entries before each `--locked` native build;
third-party dependency resolution remains unchanged. CI performs the same normalization
before its locked test and lint gates. Merging the release PR creates a forced `v<version>` tag and
a draft GitHub Release, then `.github/workflows/release-please.yml` explicitly dispatches the native
release workflow. The dispatch derives the version tag from the merged manifest, verifies that the
tag targets the triggering commit, and skips an existing run. This both avoids duplicates and
recovers when Release Please creates a tag but fails before exposing its action outputs. The
explicit dispatch is required because a tag created with `GITHUB_TOKEN` does not recursively start
another workflow. The publish command sends each exact tarball directly through `npm publish
--json`; a successful command means npm accepted the registry write, and the Release Module checks
the returned package identity and integrity before continuing. It does not race a separate
pre-publish version query or wait for registry read-replica propagation. On a rerun, only npm's exact
already-published error activates recovery: one exact registry lookup must match the staged metadata
and tarball integrity. Platform packages publish before the root package, and the draft GitHub
Release becomes public only after the root publish is accepted or exactly recovered. The standalone
verification command remains available for manual post-publication audit and release recovery.

`packages/pi/src/shared/native-target.ts` is the one target vocabulary shared by release tooling and the
Node loader. Supported artifacts currently cover macOS arm64, Linux glibc arm64/x64, and
Windows MSVC arm64/x64. A target is publishable only when the matrix builds it on a matching host
and runs both the standalone binary smoke and the Node -> NAPI -> Rust smoke. Linux musl is a
separate future target rather than an alias for glibc.

One tag produces two delivery adapters from the same Rust product:

- GitHub Release archives contain the standalone `pi` binary. They support TUI, print, NDJSON, RPC,
  native plugins, and restricted DJS codemode scripts. General JS/TS extensions require Node.
- The `@pi-rs/cli` npm root contains only JavaScript and declarations. Exact-version optional
  packages such as `@pi-rs/cli-darwin-arm64` and `@pi-rs/cli-linux-x64-gnu` each contain one NAPI
  artifact selected by OS, CPU, and libc. Platform packages publish first and the root package
  publishes last, so an incomplete native matrix is never advertised by a new root version.

`[workspace.package].version` is authoritative for the Rust product; every product crate that
declares `version.workspace = true` inherits it, and the Release Module rejects a mismatching npm
version or `v<version>` tag. Generated
npm staging is distinct from the private source package, preventing a development `npm publish`
from bypassing matrix validation. The protected workflow uses npm Trusted Publishing directly;
there is no long-lived npm token, and npm attaches provenance to the OIDC publication. Application
archives and NAPI artifacts receive SHA-256 files, the assembled sets receive `SHA256SUMS`, and npm
publish results must report the SHA-512 of each locally verified tarball. `DJS-LICENSES.txt` is
included in the standalone archives and each npm platform package, and checksummed beside the
bare NAPI assets in the GitHub release. Conflict recovery and the
standalone registry audit additionally require registry `dist.integrity` to equal that SHA-512.
Linux glibc artifacts use native Ubuntu 24.04 x64 and arm64 runners, but their build steps run in a
Debian 12 container so both architectures share a glibc 2.36 system-library baseline. The Release
Module audits the standalone and NAPI ELF version requirements and rejects references newer than
`GLIBC_2.36` before checksumming or packaging them.
Developer-ID/Authenticode signing and notarization remain release-hardening work rather than
runtime concerns.

## NAPI-hosted Pi extensions

The JavaScript extension path deliberately has one Rust product runtime, not a Node sidecar protocol
and not a fourth plugin lifecycle. Node is the executable launcher and JavaScript VM. It loads one
platform `.node` artifact and invokes `runPi` for Ratatui, print, JSON, RPC, piped-input, and management
modes. Extension callback generations remain in Node; provider, tool, trust, session, and terminal
authority remain in Rust. `crates/pi-js-plugin` contains only semantic wire values and adapters and
therefore has no NAPI, Node, Jiti, or terminal dependency.

`runPi` returns the CLI exit code after generation cleanup. The Node executable uses
`PiNodeHost::runWithExitCode`; the existing void Rust/Node entry points still report a nonzero
command result as an error. For legacy JavaScript compatibility, a command or eval host running in
offline mode temporarily normalizes both `PI_OFFLINE` and `PI_SKIP_VERSION_CHECK` and restores their
previous values after success or failure. Those variables are process-wide rather than
session-scoped, so the Node Adapter rejects overlap between an offline host and any other active
`PiNodeHost` before invoking the native binding. This environment guard does not serialize online
hosts and does not by itself establish arbitrary multi-host safety for other process globals such as
RPC stdout routing. It is a bounded embedding constraint, not a network sandbox: `--offline`
suppresses selected automatic
startup network operations and is independent of configured-MCP suppression through `--no-mcp`.
`pi-coding::check_auth` owns credential readiness with exit codes
0/1/2 for ready/not-ready/invalid. It constructs built-in providers and the local `models.json`
catalog without creating sessions, discovering project plugins or refreshing remote model lists.
API-key checks do not issue a model request; stored OAuth can refresh unless `--no-refresh` is set.
Bare `auth check` checks the configured/default model selection, extending Pi's explicit-selector
requirement for desktop discovery. Credential output requires the explicit `--credentials` option.

`packages/pi` itself is authored in TypeScript, executed directly with `tsx` for development and
compiled by `tsc -p tsconfig.build.json` into publishable JavaScript plus declarations under
`packages/pi/dist` (`dist/bin` and `dist/src` only). Its source tree is organized into six
unidirectional layers enforced by `packages/pi/test/architecture-boundaries.test.ts`: `shared/`
(package metadata, `agentDir` context, target vocabulary, validation helpers), `protocol/` (Zod
wire schemas, public `PiExtensionApi` / `PiExtensionUI` contracts, and `NativeBridgeClient`),
`ui/` (surface mounts, RPC dialog adapter, custom editor slot, working indicator, themes, footer,
transcript), `compat/` (legacy Pi virtual-module helpers and modularized built-in tool factories,
lazy-loaded alongside `jiti` only when extensions load), `runtime/` (`ExtensionHost`, generation
loader, API factory, provider streaming, context, event bus), and `host/` (`native-binding` and
`PiNodeHost` / `PiEvalNodeHost`, re-exported through `src/index.ts`). Zod owns
runtime validation at the untyped Node seams: Rust host operations, generation manifests, dynamic
extension registrations/results, and native binding exports.
TypeScript protocol types are inferred from those schemas so runtime checks and static interfaces
cannot drift independently.

The callback boundary uses nine generation-scoped operations encoded as JSON: `prepareGeneration`,
`snapshotHooks`, `invoke`, `invokeHookBatch`, `invokeContextHookBatch`, `invokeStreamHookBatch`,
`releaseStream`, `cancel`, and `retireGeneration`. Every invocation also receives a NAPI class instance named
`NativeExtensionContext`; it is a direct native capability rather than another process-global
callback broker. Its deliberately small JavaScript Interface has three methods: `query` for
synchronous reads, `notify` for synchronous-API notifications (bridging async
`execute_context_notification` via `napi::bindgen_prelude::block_on` on Node's main thread so
`packages/pi`'s JavaScript extension API remains synchronously compatible with Pi while awaiting
durable async `SessionStore` commits), and `request` for awaited commands. Those
operation tags live only in `pi-js-plugin` and the NAPI Adapter translates them into typed Rust
context calls. Native Rust plugins never pass through this JSON protocol. The capability object
itself is passed as the second threadsafe-function argument. Before `prepareGeneration`, `ProductSessionFactory`
calls the deep Rust Module `pi-js-package-manager` through its
`resolve(request) -> resolution` Interface. Its side-effect-free
`requires_javascript_host() -> bool` query is also used by the native-only startup Adapter after
construction from the same request.
The Module merges explicit `-e` local/npm/git sources first,
then trusted project settings entries, trusted project auto-discovery, user settings entries, user
auto-discovery, and configured package resources in current Pi precedence. A package may contribute
extensions, skills, and prompt templates from its current manifest/convention layout; the same
`autoload` and per-resource include/exclude filters are applied before each resource is handed to
its owning generation plugin. Package manifests and
filters, ignore files, canonical-path deduplication, managed npm/git installation, custom
`npmCommand`, and `PI_OFFLINE` are hidden behind that Interface. The Node Adapter receives only the
ordered `extensionPaths` load list and loads TS/JS with Jiti `moduleCache: false` (canonicalizing
symlink targets before `jiti.import` while keeping logical paths for source info and diagnostics);
it has no settings, source, installation, filtering, or precedence policy. Matching `legacy/pi` on
startup (`reason: "startup"`), a per-extension import or factory failure rolls back only that
extension's partial registrations (callbacks, hooks, tools, commands, flags, providers, MCP
servers, event listeners, shortcuts, and transcript renderers) and emits an error diagnostic
surfaced under `[Extension issues]` (and stderr in non-TUI modes) instead of aborting session
startup; during `/reload` (`reason: "reload"`), extension load failures still reject generation
preparation so the previous live generation stays intact. Similarly, `ProductSessionFactory` uses
`NativePluginLoader::discover_with_diagnostics` and `NativePlugins::apply_runtime_resilient` so
auto-discovered native plugin reconciliation, ABI/manifest, or initialization errors degrade to
`[Native plugin issues]` diagnostics while healthy plugins still load, whereas explicitly requested
`--native-plugin` paths (`config.native_plugins`) fail fast so CLI/eval invocations never silently
run without the requested plugin (`NativePluginLoader::discover` remains strict for authoring/bundle
validation). JavaScript functions stay in a Node-owned
callback table. `snapshotHooks` returns the active callback IDs and their extension owners for one
hook in extension load order, then subscription order within each extension. The host reserves
every extension's position during generation preparation, including extensions with no initial
hooks. Removing or later adding subscriptions does not change that extension's position or
invalidate a snapshot already in flight. Rust stores only opaque generation and callback IDs.
`invoke` crosses a weak NAPI threadsafe function and awaits the JavaScript Promise without blocking
either the Node event loop or Tokio.
Agent observer hooks cross the same Seam through `invokeHookBatch`: the JavaScript
generation Adapter routes dynamic hooks through its first agent adapter while the remaining
adapters retain their plugin identities and continue to own tools and commands. One batch carries
the shared event once plus a small callback/context list. Transforming hooks retain their individual
Rust calls so validation and chaining occur between callbacks. Node validates and
projects the event once, then awaits callbacks in registration order against the same event object;
a rejected callback becomes a callback-scoped diagnostic and does not suppress later observers.
`context` uses `invokeContextHookBatch` for each contiguous group of adapters sharing one JS
generation. The input history is encoded once for consecutive callbacks that return no replacement.
Node preserves detached mutable inputs and per-callback abort-signal lifetime. A returned replacement
yields to Rust for typed validation and normalization before the remaining callbacks run; invalid
results retain the previous messages and produce a diagnostic for their originating plugin.
This keeps message validation in Rust, preserves native/JS registration order, and avoids a full
history equality scan for callbacks returning no patch. Node still clones each callback's mutable
input so unreturned mutations and retained events cannot affect later callbacks.
High-frequency `message_update` uses the separate typed `invokeStreamHookBatch` wire. Rust sends an
initial message once and thereafter serializes only `streamId` plus the current `StreamEvent`; no
`serde_json::Value` message tree is built per delta. Node retains text, thinking, and tool-argument
chunks as shared immutable prefixes, retains the event's stream version, and exposes lazy `message` plus
`assistantMessageEvent.partial`/`message`/`error` getters. Empty hooks never join the cumulative text;
the first snapshot read materializes once for the whole callback batch, and that detached snapshot
keeps plugin mutation out of canonical stream state. Internal event validation checks object shape
without enumerating getters; an unread retained event still projects its own historical version
when read after later deltas. `releaseStream`, terminal `done`, and generation
retirement bound the accumulator lifetime.
Rust aborts send `cancel`, which aborts the callback's `AbortController`; retirement aborts all
remaining work and drops every callback for that generation. The native context is guarded by the
same generation epoch, so a context retained by extension code fails with a retired-context error
after its generation is gone. `JsPluginGeneration` does not construct or own another context epoch:
every JS invocation receives the handle already attached to its Rust callback.
`PluginContextBinding` and `PiPluginContext` connect each prepared generation to its crate-private
`Generation` before `session_start` (via `PreparedSessionGeneration::bind_plugin_context`), then to
the stable outer `Session` after initial startup. Reads therefore remain generation-correct during
activation and follow successful new/resume/fork/reload replacements afterward. Both links are
non-owning (`Weak<Generation>` and `WeakSession`), because the concrete generation owns the plugin
generation; a strong context-to-session edge would form a cycle and prevent generation retirement. The weak TSFN lets Node exit
once the exported `runPi` Promise settles.

Session-replacing requests are an explicit capability transition rather than an exception to
retirement. `newSession`, `fork`, `switchSession`, and `reload` capture the `PiPluginContext`, await
the replacement, and return a `PluginContextHandle` from the newly published runtime. The NAPI
callback object advances to that handle before JavaScript runs `setup` or `withSession`, and before
the `reload` Promise resolves; unrelated retained contexts from the retired generation still fail
with `Retired`.

The callback contract and generation epoch live in `pi-plugin`; the real product implementation lives
in `pi-session`. `PiPluginContext` is constructed by the app composition root for native-only
and JavaScript-enabled runs alike, and invokes `Generation`, `Session`, and `PiRuntime` directly.
Rust callbacks call its typed interface.
Only the NAPI Adapter projects JavaScript's `query`/`notify`/`request` wire operations onto that
same interface. Both paths therefore observe the same session selection, trust decision, model
state, queues, compaction, replacement ordering, and retirement rule without a parallel context
state machine.

That core contract reuses the owning semantic types instead of maintaining adapter copies:
`CustomMessageContent`/`CustomMessageInput` come from the message Module, `ToolExecutionMode` from
the tool Module, and `PresentationMode` plus `ForkPosition` are the canonical cross-layer contract
types consumed by JavaScript hosting and session storage. Adapter-only JavaScript operation DTOs
remain in `pi-js-plugin`; they are not exported by `pi-plugin` or used by native plugins.

Node builds Pi's lazy `ExtensionContext` and `ExtensionCommandContext` facades over that native
capability. Ordinary hooks and tools receive only base context operations. Registered commands also
receive `getSystemPromptOptions`, `waitForIdle`, and session replacement/navigation operations.
The native side returns typed v4 records; the Node compatibility facade removes journal-only
sequence fields, converts millisecond timestamps to Pi extension timestamps, and projects the
header into the current read-only `SessionManager` shape. Durable storage itself remains v4.
Command dispatch occurs before acquiring the old `Generation` operation gate; a command can
therefore await `newSession`, `fork`, `switchSession`, or `reload` without deadlocking on the
submission that invoked it. The native generation context falls back to `Session`'s current
generation once its prepared `Generation` closes, which lets Pi-compatible `withSession` callbacks observe the
replacement before the old JavaScript command returns. There is no `JsContextBroker`: lifetime and
authority are explicit in the callback argument, while orchestration remains in
`SessionManager` / `Session`.

The top-level JavaScript `pi` object retains a small generation-local `ExtensionRuntime` Adapter.
Each callback rebinds that Adapter to the latest native context handle; the handle remains valid for
the generation but resolves the current `Session` after new/resume/fork/reload. Process execution
stays Node-owned because it is a process primitive, while messages, durable custom entries,
metadata, tool/model/thinking selection, and replacement setup flow through typed native
operations into `Session`. Node never edits a session file or reconstructs queue policy.

Configuration-form `pi.registerProvider(name, config)` and `pi.unregisterProvider(name)` cross the
same native capability without mutating a published registry. Load-time registrations are validated
as part of the JavaScript manifest. Runtime calls stage ordered mutations in the generation-external
`DynamicProviderOverlay`; `ProductSessionFactory` combines load-time registrations and staged
mutations and prepares the complete replacement product generation. `SessionSlot` binds
that generation to the session store and commits the overlay only on activation. It is an internal
implementation detail; JavaScript and other frontend Adapters request replacement through
`Session`. Failure drops the staged batch and preserves the current generation. Calls made during
an active run take effect at the next whole-run safe point, while a command's immediately following
`setModel` acts as a flush barrier. Extension provider state is
executable runtime state and is never serialized into Pi v4 JSONL.

Tool argument preparation is an asynchronous method on the core `Tool` Interface. This preserves
Pi ordering for JavaScript tools: prepare, validate, `tool_call` hooks, execute. Tool execution gets
an invocation-local update sink on the NAPI context so partial results cross the Adapter directly
into the existing semantic tool-update stream without adding a Node-owned event channel.

Managed npm installation deliberately uses npm's legacy peer-dependency mode, matching current Pi:
Pi extensions commonly declare the Pi SDK and TypeBox as peers, but those modules belong to the
running host rather than each managed package root. Before Jiti imports an extension, the Node host
provides runtime-neutral extension SDK aliases for both the `@earendil-works` and
`@mariozechner` namespaces. `pi-coding-agent`, `pi-agent-core`, `pi-ai`, `pi-ai/compat`,
`pi-ai/oauth`, and `pi-ai/providers/all` use one host API supplied through Jiti virtual modules; `typebox` and
`@sinclair/typebox` roots and subpaths alias to the bundled TypeBox runtime. This is module-resolution
coverage, not a claim that every upstream JavaScript runtime export is reimplemented. It keeps one
host ABI in a generation and prevents npm from installing a second Pi product runtime beside an
extension. Plugin UI uses the shared declarative `pi-plugin` contract. Rust and JavaScript
plugins submit the same component trees to the app-owned Rust renderer. Both `pi-tui` scopes
resolve to a pinned upstream component dependency; `PiComponentAdapter` carries rendered lines
through the shared `Custom` node without starting an upstream terminal loop or maintaining a source copy.
Other missing modules remain fatal.

The same Module exposes one management dispatcher,
`manage(Install | Remove | Update | List) -> ManageResult`. Top-level CLI commands adapt to this
Interface without duplicating npm/git parsing or settings policy. Install performs the physical
operation before persisting intent; remove performs physical cleanup before deleting matching
intent; update skips exact npm versions, batches mutable npm sources per scope, and reconciles git
refs or upstream branches; list reports user entries before trusted project entries. Project-scope
writes require the Rust-owned trust decision. Settings persistence merges the `packages` field into
the latest JSON object and preserves unrelated fields.

`pi-js-package-manager` is intentionally separate from the native `pi-plugin-manager`. JavaScript
packages use mutable npm projects and git checkouts, Pi settings filters, and Jiti entry points;
native packages use version-locked manifests, verified CAS blobs, and an activation view. JavaScript
discovery runs while a candidate session generation is prepared, so resolution or installation
failure preserves the published generation. As in current Pi, successful npm/git filesystem writes
are durable package-manager side effects and are not rolled back if later extension import or
runtime validation fails.

One JavaScript source may contribute Agent, Session and Provider hooks. For wire compatibility
the manifest retains its initial callback lists, but Agent and Session lists with the same identity
become one Rust Plugin instance. The Node host includes every loaded source in the ordered agent and
provider adapter lists so a later `pi.on()` registration already has a generation route. One
generation coordinator dispatches the active callback snapshot and rebinds each callback to its
originating extension identity. Provider adapters remain independent from Agent/Session lifecycle.
No `PluginBundle` is introduced. Manifest
validation rejects unknown hooks, duplicate lifecycle IDs, duplicate callback IDs, invalid tool
schemas, and later ordinary registry collisions before a candidate is published. Tool prompt
metadata and execution mode become ordinary `ToolSpec` fields; hook replacement and cancellation
semantics continue through the existing typed drivers.

Supported JavaScript hooks use the same typed driver semantics as native plugins rather than a
second compatibility path. `input` transports and chains text plus images with Pi's source and
streaming-behavior fields; `turn_start`/`turn_end` expose the per-run turn index and start timestamp;
and `message_end` replacements flow back into the live Agent and persisted session, subject to the
same-role invariant. Callback rejection, malformed results, and invalid replacements become
generation-local diagnostics and do not suppress later callbacks. `tool_call` remains intentionally
fail-closed, matching Pi's tool runner. The immutable Rust adapter route covers supported dynamic
JavaScript hooks; the Node snapshot decides which registered callbacks, if any, run for one event.
Provider payload callbacks use the same isolated chaining rule as the Rust `ProviderPluginDriver`.

`ProductSessionFactory` asks the Node host for a fresh callback generation on initial construction,
new/resumed sessions, and `/reload`, alongside native plugins, resources, models, and session
plugins. The existing whole-session transaction prepares all of them before swap. Except for the
recognized facilities that deliberately register as inactive, a failed import, factory, manifest,
or registry build drops the candidate (retiring its Node callbacks) and keeps the old Rust and
JavaScript generations active.
Executable JavaScript is never serialized into Pi v4 sessions.

This is compatibility by explicit capability, not an unsafe claim that every Pi TUI API is already
portable. The current bridge supports registered tools and commands, the Rust agent lifecycle
hooks, `before_provider_request`, the ten session hooks, session/model inspection, the explicit
non-replacing controls, and the command-safe session operations described above. TUI contexts expose
active dialogs/components; RPC exposes semantic dialogs and notifications. Print/JSON retain
inactive dialog defaults. `notify` crosses the native context through the presentation bridge when
handled, otherwise as a transient `AgentSessionEvent::PluginNotice`. Component frames and notices do not
change the v4 session log. Remaining renderer/resource discovery gaps,
and other recognized-but-inactive facilities do not fail generation construction; they produce an
`inactive` generation diagnostic and contribute no runtime callback. A hook name known to current
Pi but not implemented follows the same inactive policy, while an unknown hook name remains a hard
extension error so typos are not hidden. Unsupported result fields on an otherwise supported hook
are ignored rather than failing the callback. The maintained capability matrix is
[`docs/js-extension-compatibility.md`](js-extension-compatibility.md). JavaScript extensions are
trusted in-process Node code and share the process and OS authority of the product.

`ModelsPlugin` is a provider plugin loaded after the base protocol provider. It loads one immutable,
credential-blind `models.json` snapshot per generation and composes layers in Pi order: built-in
catalog, provider `baseUrl`/`compat`, custom-model upsert, JavaScript provider registration, then one
explicit model override. A JavaScript registration with `models` replaces that provider's complete
catalog; a registration without `models` preserves the lower catalog and may override routing,
credentials, and headers. The registry exposes a construction-only whole-catalog replacement
Interface for this case; frozen generations still have no removal or mutation surface. Its narrow
construction-time provider/model seams reject duplicate overrides, and
missing override targets fail candidate construction instead of mutating a published registry.
Full model overrides preserve partial cost rates, tier replacement, input modalities, context and
output limits, thinking maps, per-key sampling parameters, request headers, and Pi's four special
nested `compat` merges.

`ModelSpec` owns the ordered thinking-level capability and clamp policy shared by product startup,
sessions, TUI, desktop, extensions, and RPC. The order is `off`, `minimal`, `low`, `medium`, `high`,
`xhigh`, `max`; unsupported requests search upward first and then downward, matching current Pi.
New product sessions default to `medium` unless CLI/settings selects another level, while the
lower-level reusable `Agent` remains `off`. Model changes clamp before the next provider request and
persist a thinking entry only when the effective level changes.

Custom routes dispatch by their declared wire API. `openai-completions`, `openai-responses`,
`openai-codex-responses`, `azure-openai-responses`, `mistral-conversations`, `anthropic-messages`,
`google-generative-ai`, `google-vertex`, and `bedrock-converse-stream` reuse the same protocol
modules as their built-in providers. The effective `ModelSpec` and session id travel with each
semantic `ProviderRequest`, so protocol modules apply merged compat, model limits, thinking
controls, prompt caching, routing, deferred tools, and session affinity at serialization time. The
provider overlay resolves credentials and headers only when sending the request and decorates
terminal usage with Pi-compatible per-million and tiered cost calculation unless the provider
already reported an authoritative billed total (`total_from_provider = Some(true)`, e.g. OpenRouter).
Command-backed API keys and headers are resolved afresh for each catalog/inference request,
including within one generation. Neither successful output nor failures are cached. Loading the
configuration and querying configured availability do not execute helpers. This follows current
Pi's `provider-composer` / `resolveConfigValueOrThrow` uncached request path and lets external
credential helpers own login and rotation without a new provider lifecycle. The existing shell,
ten-second timeout and cancellation behavior remain; errors deliberately omit command text and
output to avoid disclosing secrets, unlike upstream diagnostics. There is no background refresh
or automatic 401 replay. See the [command-backed credentials guide](../plugins/providers/pi-plugin-models/README.md).

The OpenAI Responses wire adapter automatically sends a `thread-id` HTTP header derived from
the nonempty `ProviderRequest.session_id`, matching observed Codex client requests. This is a
deliberate default-header difference from current legacy Pi, which sends cache-affinity headers
but not this thread identity. It is independent of prompt-cache retention and credential rotation;
there is no new configuration switch, provider-name/hostname check, authentication flow, or session
persistence rule. Explicit request headers retain their case-insensitive override behavior.
Thread identity must not be a shared static configuration value or a new random ID for each request. Request bodies and other protocol adapters remain unchanged.

Chat protocol serialization remains in the standalone provider modules. Specialized classifier/image
protocol adapters live in `pi-plugin-models::operations`, sharing the existing HTTP transport and
provider wire hooks. `models_json_schema()` exposes the same
strict compat and catalog definitions for editors and tooling. A failed parse, validation, or
active-provider compatibility check prevents publication of the new generation, so `/reload`
retains the complete prior provider/catalog pair.

Rust extends models.json entries with `type: "classifier" | "image"` (omitted means chat),
while preserving existing chat configuration. The plugin registers these per-type catalogs and
supports `typesafe-system-one`, `cloudflare-workers-ai-system-one`, `openai-decisions`,
`llama-cpp-classify` and `openrouter-images`. Its optional built-in specialized catalog contains
all 46 classifier and 63 image records from the pinned legacy revision;
`scripts/sync-specialized-model-catalog.py --check` verifies the checked-in offline fixture. Coding
enables it and injects provider-owned `CredentialSource` adapters, including sources for custom
provider IDs, without changing chat selection. Supported input limits, costs, headers, classifier
context/compat and image output modalities survive typed registration. OpenAI Decisions rejects
OAuth-only credentials. Local llama.cpp can run without a key. Cloudflare account placeholders
resolve per request from stored credential environment metadata or ambient configuration, with
path-segment encoding; scripts cannot override canonical request routes.
Provider errors preserve billed usage even if response parsing fails. The specialized paths retain
Rust's configured HTTP retry policy, rather than Pi's classifier-specific retry defaults and
Decisions 504 exclusion. Classifier maps, including llama.cpp label assignment, preserve insertion
order. The extended file format and shared transport policy remain intentional Rust differences.

`pi-provider::pi_messages` implements the native `pi-messages` chat wire protocol (`POST <baseUrl>/messages`, normalized `TranscriptContext` serialization, rewrite-diagnostic propagation, `debug=1` query routing, and bounded `contentIndex` SSE event adaptation). `pi-plugin-gateways::radius` owns `RadiusPlugin`, its checked-in default-gateway baseline (`data/radius.json`), atomic `<agent-dir>/models-store.json` persistence, authenticated `/v1/config` catalog replacement/refresh, and Radius OAuth (discovered browser PKCE on `127.0.0.1:1456/oauth/callback`, RFC 8628 device code, and token refresh). Custom `models.json` providers setting `oauth: "radius"` require `baseUrl`, default their chat API to `pi-messages`, preserve per-model gateway `baseUrl` entries returned by `/v1/config`, and share the same `RadiusPlugin` catalog/OAuth lifecycle. At startup, Coding uses non-blocking stale-while-revalidate background refresh for OpenRouter and Radius whenever a checked-in baseline or cached `models-store.json` catalog is already available (blocking synchronously only for uncached custom Radius gateways whose initial catalog is empty), while explicit `/models refresh` remains awaited. `pi-plugin-gateways::meta_oauth` owns Meta Model API RFC 8628 device authorization (`auth.meta.com`) plus short-lived (~24h) Muse Code API key minting and refresh (`api.meta.ai/muse-code/key`).

The independent `pi-plugin-anthropic` provider owns Anthropic Messages projection/SSE parsing, mid-conversation effort/tool deltas and Message Threads (`message-threads-2026-08-12` with automatic stateless fallback), credential precedence, standard configurable routing, Claude Code request mode, browser PKCE authorization-code exchange/refresh, and its Claude catalog as one deep vendor Module. `ModelsPlugin` reuses its standard route for Anthropic-compatible custom providers without importing built-in Anthropic credential or OAuth policy. Claude Code mode preserves thinking signatures and applies OAuth identity headers, the required system identity, and bidirectional canonical tool-name mapping. Explicit `ProviderRequest.metadata_user_id` forwards as `metadata.user_id`; deriving `metadata.user_id` from `session_id` is disabled by default (matching current Pi) and requires opt-in `compat.sendSessionMetadataUserId: true`, while `compat.sessionAffinityFormat: "openrouter"` emits `x-session-id`. `ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_OAUTH_TOKEN`, `ANTHROPIC_API_KEY`, and Pi-compatible `<agent-dir>/auth.json` credentials are supported; explicit CLI credentials win, followed by environment credentials and stored credentials. Coding owns the shared credential store used by `pi auth login/logout/status` and provider requests: writes use a sibling lock, atomic replacement, and Unix mode `0600`, while status never emits secrets.

The built-in `openai-codex` plugin is installed in every product generation rather than only when Codex is initially selected. It owns the explicit Pi-compatible model catalog, Codex Device OAuth/refresh, and a Codex Responses Adapter. Reusable OpenAI Responses message/tool projection and SSE adaptation live directly in `pi-plugin-openai::responses`; the separate `pi-plugin-xai` provider depends on that plugin crate while retaining its own lifecycle, credentials, headers, payload policy, OAuth device flow, refresh, and Grok catalog. xAI exposes the current Grok 4.5/4.6 Responses models, resolves `XAI_API_KEY` or Pi-compatible stored credentials when rebuilding a generation, supports explicit xAI Device OAuth through `pi auth login xai --oauth`, and resolves stored xAI OAuth credentials immediately before requests. The built-in `pi-plugin-google` provider owns the Google Generative AI projection and current Gemini catalog, resolves `GEMINI_API_KEY` before Pi-compatible stored credentials, and exposes API-key login as `pi auth login google`; Google OAuth identities are not part of this provider. Anthropic, OpenAI, OpenAI Codex, GitHub Copilot, Kimi Coding, Meta, Radius (including custom `oauth: "radius"` gateways), and xAI stored OAuth credentials use the shared request-time refresh transaction. `pi auth login` without a provider builds its selector from built-ins, validated JSONC `models.json` provider IDs, and existing stored credentials; unknown third-party providers receive API-key auth unless `oauth: "radius"` or a provider-owned OAuth capability declares otherwise. Device authorization validates HTTPS verification URLs before invoking the platform browser Adapter; token polling and refresh remain provider-owned while locked atomic `auth.json` persistence remains Coding-owned. At generation construction the Codex plugin credential-blindly probes Codex CLI credentials from `~/.codex/auth.json` and `~/.config/codex/auth.json`; a valid access-token JWT with `chatgpt_account_id` makes the provider selectable. Requests use the ChatGPT Codex Responses endpoint and its required bearer, account, beta, originator, and user-agent headers. Its generation-local transport policy supports SSE, WebSocket, cached WebSocket continuation, and Pi's automatic preference: a WebSocket is reused by session/account, `previous_response_id` sends only a verified context suffix, and a transport failure before the first provider event activates SSE fallback for that session. Connect and per-frame idle waits remain abortable. An explicit HTTP proxy forces the proxied SSE path because the Rust WebSocket client has no proxy-tunnelling Adapter and must not bypass product proxy policy. This reuse does not write or refresh Codex CLI credentials and is not Pi's `/login` flow. The catalog supplies context windows, output limits, input modalities, reasoning support, and costs; it is not remote discovery. `ModelRuntime` keeps the complete registered catalog distinct from its credential-blind available view and exposes provider availability diagnostics. Providers report whether the current immutable generation has enough configuration to be selectable without resolving secret values. Initial selection and `/model` consume the available view, while restore and diagnostics can still inspect registered models. `Session` derives compaction limits from the active generation's current `ModelSpec`, so model switches immediately change threshold and overflow decisions. An explicit session context-window option remains an embedding override.

The built-in Codex catalog includes Pi-derived thinking maps. Every current Codex model exposes
`xhigh`; GPT-5.6 maps semantic `minimal` to provider effort `low` and additionally exposes `max`.
GPT-6 Astra maps semantic `minimal` to provider effort `low`; unsupported `off` requests clamp
up to `minimal` before dispatch. GPT-6.1 Sol carries its current 500,000-token context window.
Removed upstream catalog entries use the existing session model-fallback diagnostics on resume.

Dedicated provider crates keep vendor behavior behind the same immutable generation boundary.
Mistral owns its native chat projection and stream parser; Azure OpenAI Responses owns deployment
and `api-version` endpoint construction; Google Vertex owns express API-key and
project/location-based application-default credential routing; Amazon Bedrock owns Converse Stream,
AWS EventStream decoding, bearer authentication, and SigV4 credential resolution. OpenRouter owns
its catalog and browser PKCE key exchange. GitHub Copilot owns device authorization,
short-lived Copilot token mint/refresh, account `/models` filtering, enterprise-domain routing, and
dispatch across Anthropic, OpenAI Completions, and OpenAI Responses projections. These product
plugins are registered in every generation even when unavailable, so diagnostics retain their
catalogs while `/model` exposes only providers with usable credential configuration. Their chat catalogs are checked-in snapshots generated from the current local Pi catalog by
`scripts/sync-provider-catalogs.py`. Image-generation and classifier catalogs remain outside this
Coding provider surface. Catalog regeneration is explicit and requires no network during builds.

`pi-provider::CredentialSource` supplies secret-bearing request data independently of vendor wire
projection. `CredentialProvider` preserves a generation's provider connection state while the
credential remains unchanged, and rebuilds only its internal adapter after rotation. Provider
registries, model metadata and plugin hooks remain immutable. Coding's `StoredCredentialSource`
resolves explicit/environment credentials or reads `auth.json`; stored OAuth refresh holds the same
cross-process file lock as login/logout across re-read, refresh and atomic persistence. It rechecks
expiry under the lock. Cancelling a caller stops waiting immediately; an already-started bounded
refresh still saves any rotated credential. An expired credential for an unrelated provider cannot
block application startup. Explicit credentials win; environment then stored credentials retain the
existing Rust product order. Cloudflare follows Pi's per-field stored-before-environment merge.

The ordinary `openai` provider now owns its full Responses chat catalog. Its direct ChatGPT login
uses dynamic client registration, PKCE, a validated callback on port 1455, the issued `clientId`, and
`chatgpt.tokens.use.direct`; it is independent of `openai-codex` device login. `pi-plugin-gateways`
registers independent catalog-backed provider instances for DeepSeek, Groq, Moonshot, MiniMax,
Qwen Token Plan, ZAI, Cloudflare, OpenCode and the other standard-protocol gateways. Vendor headers, including NVIDIA model polling headers,
Cloudflare account/gateway endpoint substitution and Kimi device OAuth live in that plugin crate;
Coding only supplies credentials and generation factories. Each model chooses its own protocol.

The Responses request adapter matches current Pi's direct ChatGPT grant policy: an `openai`
request to the exact `https://api.openai.com/v1` base using a non-`sk-` credential omits generated
`max_output_tokens`, `prompt_cache_retention`, and `prompt_cache_options`. API keys and other
provider/endpoints retain ordinary payload behavior. Credential classification remains private to
the provider, after request-time resolution and before payload hooks; it is not stored in model
metadata or session history. Rust has no separate named temperature option at this seam:
`samplingParams`, including an explicit temperature or output budget, and provider payload hooks
still override generated fields last, as in Pi.
Responses compat honors `supportsMaxOutputTokens` and `promptCacheKeyMode` (`auto`, `enabled`,
`disabled`), with typed models.json validation before generation publication. Active cache keys
are capped at 64 Unicode code points. Long retention uses `prompt_cache_options.ttl: "30m"` for
explicit-cache models and `prompt_cache_retention: "24h"` otherwise. Cache-disabled requests omit
automatic affinity headers; ordinary Responses affinity uses `session-id`, not the Completions
API's `session_id`, and explicit headers retain precedence. These are provider-request conformance
fixes, not changes to generation lifetime or credential precedence.

The message contract now includes `SystemMessage` instruction text and ordered nullable sections,
and assistant/start metadata include optional `providerThinkingLevel`. These are native ABI 35
changes; old native libraries must be rebuilt. The existing v4 message envelope is unchanged:
older assistant messages omit the effort field, and unknown wire extensions remain preserved.
System messages survive explicit structured submission, context hooks, journal reload and import
rather than being dropped as unknown roles or converted to user messages. Session tool repair
holds system updates until the pending tool-result group finishes, including synthesized missing
results; it does not execute any historical tool. TUI/ACP/Desktop do not render system instructions
as user chat. Existing whole-prompt replacement through `before_agent_start.system_prompt` remains
run-local; they are not automatically recorded as instruction deltas.

`SystemMessage` additionally carries typed `toolsAdded`/`toolsRemoved` declarations. The Agent
replays committed declarations and reconciles the complete prepared executable loadout before
publishing each turn's pending messages. Changed definitions remove then add; unchanged definitions
emit no checkpoint. A pending system message contributes instruction/section intent but its tool
fields are replaced by the actual delta. These are ordinary transcript messages and ordered
message events, persisted without RPC-specific fabrication. Declaration values omit executable
and display metadata. Loadout-hidden declarations remain in history; a request-only projection
filters them with the current hidden set, including earlier transcript updates. JS context
replacement folds the surviving declarations alongside instruction sections. These additive typed
fields/loadout contracts change the exact-build native SDK fingerprint; all native fixtures and
plugins must be rebuilt together. Provider-adapter tool-delta parity beyond this transcript
lifecycle remains a separate boundary.

Responses honors `supportsMidConvoSystemMessages`: explicit updates are rendered in place (after
complete tool groups), or instruction text and section replacements/removals are folded into the
leading prompt. Other built-in wire adapters conservatively fold explicit system instructions;
this is not a claim of their complete current-Pi system/tool-delta parity. For
`supportsMidConvoEffort`, non-off ordinary Responses requests retain `reasoning.effort: "medium"`
and append a `configuration_update` before each same-model stamped reply and for the new reply.
The start event records the mapped native effort, preserved by assembly, storage and JS snapshots.
ChatGPT direct grants, disabled compat and thinking-off requests keep ordinary effort behavior.
Old/foreign-model messages are never assigned a guessed historical effort.

Responses replay retains ordered text/reasoning/tool blocks, same-model encrypted reasoning,
text item IDs/phases, compound call/item IDs and namespaces. Foreign-model reasoning and text
signatures are omitted, tool IDs/results are normalized together, and missing results are repaired
only in the request projection. Images in tool results stay inside their result; non-vision models
receive explicit omission text. Failed/aborted assistant replies are excluded, and each result must
match a pending replayed call after ID normalization. Each call accepts one result; missing results
are synthesized when its batch closes. This deliberately strengthens Pi's replay validation so a
result synthesized during session restore cannot outlive its excluded failed/aborted call. The
saved history remains intact. Codex uses the same model-aware replay; cached WebSocket continuation
compares significant history, including user content, reasoning, phases and namespaces, before
sending only a suffix.

The SSE adapter tracks separate output slots and persists reasoning items and text signatures.
Reasoning closes at the terminal response so Azure's terminal-only encrypted content can be
backfilled without mutating an already-ended semantic block. This is a deliberate timing difference
from Pi's mutable partials. Premature EOF and unfinished tool calls are errors, not successful
responses. Completed content that contradicts streamed deltas is rejected rather than silently
rewritten. Service-tier pricing, grammar tool streams, automatic system/tool-delta production and
complete provider conformance remain separate work.

Responses reasoning summaries defer synthetic paragraph separators until the next non-empty
reasoning delta. Completed items join summary parts without a trailing separator, matching Pi's
final text. This is a deliberate transient-display difference from Pi, which appends separators
immediately and later replaces its mutable partial text; Rust's semantic deltas remain append-only.
Provider-supplied whitespace is preserved, and contradictory final content still fails validation.

Azure exposes canonical `azure` alongside the existing `azure-openai-responses` identity, preserving
old sessions/configuration. Both route chat-completions models with Azure deployment names and
API-version headers/URLs, while keeping catalog model identity in stream metadata. OpenRouter
routes Anthropic models through Messages and other chat models through Completions. Product
preparation refreshes its account allowlist, token limits and prices through `/models/user`, using
validated provider routing and the configured HTTP proxy before publishing the generation.
Rejected/missing catalog endpoints keep the shipped catalog; other refresh failures are visible
resource diagnostics and leave the baseline usable. This is a generation-scoped snapshot rather
than Pi's mutable live catalog. It does not persist an account catalog across processes.

Initial selection is part of the `SessionOptions` interface in `pi-session`.
`InitialModelRequest` resolves an explicit request, a restorable session model, the configured
settings model, the catalog default, or the runtime fallback in that order. Its resolver is a
private implementation detail of `runtime/options`; it never reads `models.json`, resolves
credentials, or registers providers. This keeps file/routing mechanics inside `ModelsPlugin`,
immutable catalog lookup inside `ModelRuntime`, and new/resumed session policy above both. A removed
session model falls back to the current catalog with a diagnostic instead of silently restoring an
unregistered route. The final selection carries that warning into `Session`; its first frontend
subscription receives a transient product notice, while Pi v4 storage remains unchanged.
The same module owns `validate_initial_model_scope`: product composition supplies an isolated
session's model, selection source, optional configured patterns and available catalog. Inherited
models bypass the scope check; an absent scope is unrestricted, while an explicit empty scope
admits no requested model. No SDK configuration type crosses this seam.

## Raw JSON ownership

Open JSON values use `Arc<serde_json::value::RawValue>` across core messages, sessions, plugin and
provider contracts, RPC, MCP and Codemode. Parsing constructs a `serde_json::Deserializer`, disables
its recursion limit, deserializes the shared raw value and checks `end()` so trailing input remains an
error. The workspace enables serde_json's `raw_value` and `unbounded_depth` features.

Known protocol heads use shallow typed Serde structures. Schemas, arguments, extension metadata,
provider payloads and other open fields remain raw and serialize through `RawValue::serialize`.
The retained root text preserves member order, duplicate members, numeric lexemes, escapes and
internal whitespace. Whitespace outside the root value is discarded during parsing. Clone and drop
operate on the shared flat allocation.

Resource limits remain with the transport, storage, process or VM that owns the operation. The raw
JSON layer validates syntax and ownership. Typed owners define semantic equality where their
protocol requires it; open raw fields compare by retained root text.

## Settings generations

`pi-settings::SettingsManager` owns only the current `settings.json` shape. It deliberately has no
legacy aliases or migration pass. Global `<agent-dir>/settings.json` is always eligible; project
`<cwd>/.pi/settings.json` is not even read until the product trust service approves that cwd. A
load retains each raw JSON object, recursively merges project objects over global objects while
replacing arrays/scalars, validates the fields consumed by non-UI Rust modules, and publishes one
immutable `SettingsSnapshot` for candidate generation construction. Unknown and UI-only fields
remain in the raw documents so package writes do not erase settings owned by another frontend.
Malformed reloads diagnose the scope and retain its last valid in-process document; field-level
validation failures are localized rather than rejecting unrelated current settings.

Settings persistence is a narrow field patch, not whole-object serialization. The package manager
locks a stable sibling lock file, rereads the latest on-disk object, refuses to overwrite malformed
JSON, replaces only `packages`, and commits through a synced temporary file and atomic rename.
Feature edits use that same locked transaction to merge a typed `FeatureSettingsPatch` into
`features`, retaining unknown feature keys and unedited flags. A non-object `features` value is
rejected on write rather than replaced. An empty patch creates no file.
Project writes require the same trust decision used for reads. This lets the JS package manager,
trust bootstrap, and runtime factory share one settings authority without making `pi-core` depend
on filesystem or product policy.

`ProductSessionFactory` resolves trust first and then maps the snapshot into one complete runtime
candidate. Non-UI mappings include initial provider/model/thinking, thinking budgets, active tools,
steering/follow-up queues, compaction and branch-summary budgets, assistant/standalone-completion
retry, shell configuration, session storage, image blocking/resizing, skills/prompts/packages,
provider timeout/retry, HTTP proxy, Codex transport, and first-party feature switches. The `features`
object accepts boolean `memory`, `subagents`, `schedule`, `skills`, `promptTemplates`, and
`sessionTransfer` fields, defaults omitted fields to true, and follows existing localized validation
and last-valid-document fallback rules. The proxy is bootstrap/global policy and
is intentionally not project-overridable. UI-only theme and selector settings are retained but do
not create a second renderer settings implementation.
Memory provider configuration follows the same generation publication boundary but lives outside
the `settings.json` schema; only its feature gate is selected by `features.memory`.
The global `<agent-dir>/memory.json` document selects one registered memory provider (defaulting to
`"wiki"` when `features.memory` is enabled; `"hermes"` is opt-in) and owns the host recall limits;
project settings never merge into it or redirect durable memory.
Built-in provider credential loading, selected-provider overrides, and factory registration sit
behind `BuiltinProviderSet`, which also owns preparation of the shared generation-local transport;
the session-construction Adapter does not contain provider-name construction branches. The set applies explicit credentials only to the
selected provider and delegates vendor-specific stored metadata decoding to that provider
(e.g. Copilot enterprise routing and OAuth account model filters), while `auth.json` envelope
loading remains a product concern.

## Project trust

Project trust is a product-level service in `pi-coding`, not a `pi-core` policy. It follows current Pi
behavior: `<agent-dir>/trust.json` stores canonical absolute paths, the nearest cwd/ancestor entry
wins, and writes are locked and key-sorted. Resolution order is an explicit
`--approve`/`--no-approve` override, the absence of trust-requiring resources, the in-process cwd
decision cache, the persisted nearest-ancestor decision, global `defaultProjectTrust`, then the
interactive selector. Non-interactive `ask` resolves to untrusted.

Trust-requiring resources are the current cwd's `.pi/settings.json`, `mcp.json`, `extensions`, `plugins`,
`plugins.json`, `plugins.lock`, `skills`, `prompts`, `themes`, `SYSTEM.md`, and
`APPEND_SYSTEM.md`, plus `.agents/skills` found from cwd toward
the repository root and Hermes's `.hermes/skills` probe
(`pi_plugin_memory_hermes::has_trust_requiring_project_skills`) at
the repository root. The user-level `~/.agents/skills` root is always trusted. The current runtime
uses the decision to gate project `.pi` prompt files, project skill roots, project JavaScript
settings/packages/extensions, and native plugin manifests. The Rust JavaScript PackageManager is
called only after this decision and does not introduce a second trust store or prompt. As in Pi,
`AGENTS.override.md`, `AGENTS.md`, and `CLAUDE.md` context discovery is not gated by
project trust, and trust is not a tool sandbox.

Filesystem tool paths follow Pi's `resolveToCwd` behavior. Relative paths resolve from the active
cwd, while absolute paths, `~` paths, `file://` URLs, and parent-relative paths may address files
outside it. Tool access is bounded by the process and operating-system permissions, not by a
`readable_roots` registry. The read tool additionally preserves Pi's macOS filename fallbacks for
Unicode normalization, screenshot AM/PM spacing, and curly apostrophes.

Startup resolves trust before constructing the first runtime generation. A session switch to a
different cwd sends a semantic trust request to the TUI and waits before constructing that
generation, so no project resource can be loaded before the decision. `/trust` updates persisted
policy for the current cwd; generation rebuild/restart applies the changed resource set.

`pi-utils` contains only shared, policy-free mechanics with concept-named modules. Its always-on
`path`, `text`, and `time` modules own neutral path rendering/resolution, XML escaping, and Unix
timestamp conversion. Its opt-in `frontmatter` feature owns UTF-8 BOM removal, newline
normalization, delimiter extraction, and YAML decoding behind `split_frontmatter` and
`parse_frontmatter`. None of those helpers decide whether metadata is required, which fields are
valid, whether malformed input is fatal, or how a value is used; those policies stay in the owning
product modules. This constraint keeps `pi-utils` from becoming a miscellaneous dependency sink or
making YAML decoding a cost for consumers that do not parse frontmatter.

`SkillsPlugin` is an example of the intended deep-plugin seam: it stays domain-neutral and owns
skill root configuration, discovery, `.gitignore`/`.ignore`/`.fdignore` filtering, Pi vs `.agents`
markdown discovery rules, Agent Skills frontmatter validation (warn-and-load on spec `name` and
`description > 1024` Unicode character violations; skip on missing description or YAML syntax error
for `SKILL.md`), `+`/`-`/`!` override patterns (matching both `SKILL.md` and its parent directory),
deterministic first-wins collision policy with structured `SkillCollision` metadata, catalog
formatting, `/skill:name` command registration/expansion, per-skill `CommandSourceInfo` provenance,
and generation-local diagnostics. Default discovery owns `.pi/skills`, ancestor `.agents/skills`,
`<agent-dir>/skills`, and the always-trusted user `~/.agents/skills` root (omitted when
`include_defaults` is false). Domain plugins contribute scoped roots without polluting
`pi-plugin-skills` through generic `project_additional_paths` (trust-gated, resolved after
`.pi/skills` with `Project` scope) and `user_additional_paths` (resolved after `<agent-dir>/skills`
with `User` scope); `pi-plugin-memory-hermes` owns `.hermes/skills` and global Hermes skill root
discovery (`discover_managed_skill_roots`) and injects them through `domains/coding` only when
Hermes memory is enabled and automatic skill discovery is active. Ordered `SkillPrecedenceTier`
entries align full Coding resolution with legacy Pi: explicit `-e` package skills, workspace/project
`settings.skills`, trusted project auto roots (`.pi/skills`, `project_additional_paths`, ancestor
`.agents/skills`), user `settings.skills`, user auto roots (`<agent-dir>/skills`,
`user_additional_paths`, `~/.agents/skills`), configured JS packages, generic `additional_paths`,
direct CLI `--skill` fallback paths (reporting missing or non-Markdown paths), and extension
`resources_discover` paths. The generic sourced loader keeps the caller's source value attached to
both successful skills and diagnostics (including structured collision metadata). A direct root
document that does not declare valid skill metadata is silently ignored, while a declared `SKILL.md`
remains diagnostic on invalid metadata. Each registered `SkillCommand` owns its metadata and
execution, so command discovery, duplicate validation, and dispatch share one source of truth; in
Coding sessions `enableSkillCommands` hides `CommandSource::Skill` entries from interactive TUI
autocomplete only, keeping manual `/skill:<name>` expansion and RPC `get_commands` active (matching
legacy Pi). Startup collision and warning diagnostics project into one `[Skill warnings]` section
with `✓ <active>` and `✗ <skipped> (skipped)` paths. Generic resource loading and prompt assembly
contain no skill-specific policy. The plugin contributes its catalog through `before_agent_start`,
which makes a separate `PromptContributor` trait unnecessary.

The CLI accepts repeatable `--skill <path>` inputs for Markdown files and skill directories as well
as `--no-skills` / `-ns` to suppress automatic discovery while retaining explicit `--skill`, `-e`
package, and extension `resources_discover` skills. Coding configuration resolves explicit paths
from the startup cwd (including `~` expansion) and retains them separately from settings and package
discovery, so settings refresh and session replacement preserve the requested skills. The Node
adapter keeps `--skill` and `--no-skills`/`-ns` in native CLI arguments; `SkillsPlugin` evaluates
direct `--skill` paths in its trailing `CliFallback` tier after enabled resources.

`PromptTemplatesPlugin` owns the parallel prompt-template seam. It loads trusted project, user,
`settings.prompts` (supporting recursive directory discovery and `+`/`-`/`!` override patterns),
JS-package (with `explicit_cli` split and package provenance), extension `resources_discover`, and
explicit `--prompt-template <path>` Markdown sources (`report_missing = true`, emitting
`PromptTemplateDiagnosticCode::MissingPath`); preserves visible symlink names and structured
`CommandSourceInfo` provenance; owns prompt-template frontmatter field policy and deterministic
first-name-wins collision diagnostics (with structured `winner_path`); and registers one slash
command per template. Its argument parser and expansion own Pi's quoted tokens, `$N`, `$@`,
`$ARGUMENTS`, `${target:-default}`, `${@:N}`, and `${@:N:L}` forms. The CLI exposes repeatable
`--prompt-template <path>` and `--no-prompt-templates` / `-np`, while Coding resolves explicit paths
once from startup cwd and registers the plugin factory in each generation.

Command registration in `pi-plugin::Registries` keys command identities by `(CommandSource, name)`:
duplicate names within the same `CommandSource` still fail generation construction with
`CoreError::DuplicateCommand`, while cross-source commands (`Extension`, `Skill`, `Prompt`) coexist
so user prompt templates never block startup or `/reload` by colliding with built-in or extension
commands. Unqualified lookup, `command_specs()`, and `command_completions()` resolve collisions
deterministically in Pi's `Extension > Skill > Prompt` order, `execute_command_in_generation`
targets `command_for_source` when a specific `CommandSource` is requested (for example after an
`input` hook rewrite), `command_catalog()` retains all `(source, name)` entries for RPC
`get_commands` and TUI autocomplete, and the TUI prefixes non-builtin slash command descriptions
with Pi-style `[u]` / `[p]` / `[t]` / `[u:npm:...]` / `[p:git:...]` source tags while keeping
built-in TUI and built-in Rust plugin commands untagged.

## MCP configuration and generation ownership

Current `legacy/pi/packages/coding-agent/src/extensions/mcp` provides built-in MCP, with
server instructions attached to tool namespaces and codemode/deferred/direct exposure.
Rust uses Pi's codemode default while retaining generation-based connection ownership. Its shell
add/remove/list subset and interactive inspect, reconnect, enable/disable and server-exposure
operations use typed management and semantic UI seams. These adapt current Pi behaviors, not the
full legacy UI: per-tool editing and a live log viewer are shared non-support in the pinned manager.
The post-auth parity ledger, approved generation-boundary divergences, and official conformance
evidence are recorded in [the MCP parity ledger](mcp-post-auth-gap-matrix.md).
Browser/loopback login is a host adapter, while asynchronous connection publication remains a deliberate
generation-based difference.
The Rust MCP stack is split cleanly into two inward-pointing crates:
`crates/pi-mcp` owns the domain-neutral, session-agnostic MCP core organized into five cohesive
subsystems: `runtime` (Pi-owned JSON-RPC codec, `wire` decoders,
`peer`/`service`/`subscription`/`discovery` correlation, Streamable HTTP and stdio `transport`,
bounded `http_client`, and redacted `diagnostics`), `projection` (`client` pool, `client/tools`
Agent tool adaptation, `resources`, `result`, `naming`, `output_schema`, and `directory` prompt
section rendering), `supervisor` (shared connection slots, lazy reconnect, and generation
readiness leases), `auth` (provider tokens, `credential_watch`, interactive `login`, and
`refresh`/`store`, isolating `rmcp` strictly to OAuth metadata discovery, client registration,
and token exchange), and `config` (document parsing, `values` expansion, and `policy`).
`crates/pi-mcp` has no dependency on `plugins/features/*` (including `pi-plugin-tool-search`),
`pi-session`, `pi-provider`, `pi-js-plugin`, `pi-coding`, or `pi-acp`; `pi-acp` and `pi-daemon`
depend directly on `pi-mcp`.
`plugins/features/pi-plugin-mcp` builds on `pi-mcp` as the first-party MCP feature plugin,
owning `library` (`McpLibrary` with separated `LibraryContext`/`SelectionInputs`/`PreparedLibraryView`),
`plugin` (`/mcp` commands and `pi-plugin-tool-search` fallback registration), and `session`
(generation-scoped `McpSessionCache`, `McpToolSelectionBinding`, `McpCredentialSnapshot`,
`DynamicMcpRegistry`, and `prepare_programmatic_mcp`). `pi_mcp::config` owns document
parsing, static transport validation, environment-reference syntax and connection-time path
resolution behind validated entries and an explicit configuration-directory/default-cwd context.
`pi_plugin_mcp::McpLibrary` owns independent `<agent-dir>/mcp.json` and `<cwd>/.pi/mcp.json` files,
scoped merging, revision-safe management and preparation of tools plus `/mcp` commands. Its public
management Interface owns typed add/remove/policy mutations and independent status probes; frontends
do not parse, merge, validate, or rewrite MCP configuration themselves. It consumes a host-resolved
trust decision and enforces it before project reads/writes; explicit shell authoring constructs a
trusted write view only for the requested `--local` mutation, while list/session discovery still use
the persisted host decision. The crate has no dependency on `pi-coding`, `pi-acp`, `pi-session`, or
terminal/frontend types. Desktop and CLI Adapters resolve project trust and call that library directly.

JavaScript `registerMcpServer` contributions use the existing generation manifest rather than a
process-global registry or a new plugin lifecycle. The Node host owns registration order,
extension ownership and load-time replacement; Rust validates the manifest owner and reparses each
config through `pi-plugin-mcp` before preparing the candidate. These entries retain their extension
path as source provenance, never enter `mcp.json` management views or Pi v4 history, and are rebuilt
on every generation. A disk-configured server with the same normalized namespace takes precedence
and emits an override diagnostic. Reload publishes a lifecycle-only empty MCP candidate when the
last JavaScript registration disappears, so the supervisor retires and cleans up the old connection
without exposing an empty `/mcp` command. Runtime register/unregister calls stage source-owned,
ordered mutations in a generation-external `DynamicMcpRegistry` and request whole-session reload.
Its committed overlay is keyed by the non-persisted live runtime scope, survives ordinary reloads,
does not leak to sibling sessions, and is discarded with the last scope lease. The next Node
generation first reloads extension factories, then replays only mutations whose source path is still
part of that generation; Rust reparses the resulting manifest before preparing MCP. Activation
consumes the staged batch, failure rejects only the candidate-visible batch, and mutations arriving
during preparation remain pending for a later reload. A changed candidate rebinds
`mcp_servers_change` handlers as synthetic `session_start` callbacks, after activation, with a
snapshot of all extension registrations. This intentionally follows the whole-generation boundary
instead of running immediately inside the retiring JavaScript generation; normal reloads do not
emit a false change event.

Legacy Pi's MCP connector is itself a replaceable JavaScript extension, so its extension runner
reports registered servers when no `mcp_servers_change` handler remains to connect them. The Rust
product deliberately has no corresponding connector-less state: whenever the JavaScript host is
present, generation assembly installs the native MCP component (including a lifecycle-only empty
candidate), and every manifest registration is either consumed by that component or rejects the
candidate before publication. An absent `mcp_servers_change` handler therefore means only that no
extension observes the replacement; it does not leave a server unconnected and must not produce the
legacy "no loaded extension connects MCP servers" warning. The configured-MCP-disabled integration
fixture exercises this invariant by connecting an explicit extension registration without a handler.

MCP does not live in `settings.json`.
Documents use `mcpServers`, keyed by server name, with an optional `version: 1` marker. Each entry has
`type: "stdio"` (command, args, env, cwd) or `type: "http"` (url, headers), and optional
`enabled` (default true). HTTP entries may also select `oauth` client settings or global-only
`auth.provider`; stdio entries and project policy overrides cannot carry authentication. Full project
HTTP entries may use OAuth after trust, but cannot select a host provider credential. The version
marker and empty `mcpServers` object are optional; UTF-8 BOM
is accepted. Missing type is inferred from URL before command, and `streamable-http` aliases HTTP.
Unknown fields survive management edits. Full project transport entries replace a complete global
entry by name. Entries without command/url/type may override only enabled/exposure/toolExposure
of an existing global server, preserving that server's credentials without allowing project-defined
credential fields. A standalone disabled global placeholder remains a Rust compatibility extension.
Untrusted project files are neither loaded nor changed during session discovery; the explicit
shell authoring exception above does not persist trust. `mcp.json` itself triggers trust.

Disk reads and saves do not initialize sessions or connect. Full-document saves validate the document, compare
a content revision while holding an advisory lock, and atomically replace a private (0600 on Unix)
file. Typed add/remove and policy edits retain unrelated JSON and wildcard declaration order and
reuse that same atomic transaction. Add validates the new definition; add/remove preserve unrelated
invalid entries to permit repair. Policy edits still validate inherited configuration. `inspect`
probes servers independently and returns status/tools/resources/errors without constructing a
session. Malformed entries yield diagnostics without suppressing valid rows. Standalone `prepare` tolerates only typed authorization-required failures, retaining those servers
as pending with actionable startup/manager warnings while unrelated failures reject that strict
candidate; supervised `prepare_supervised_generation` isolates per-server resolution and connection
failures as readiness diagnostics while retaining healthy sibling servers. Explicit tool-only pools
still reject authorization-required connections. Reports inventory hidden tools and retain defining-scope/project-override provenance
without fetching resource contents. Invalid JSON remains readable/editable. Authentication values may use embedded `${VAR}`, `$VAR` or Rust `${env:VAR}` references,
and the explicitly enabled command capability described below. Expansion happens only when a
server connects (including explicit inspection), not when raw configuration is read or saved. Relative explicit stdio cwd now resolves
from the active session cwd, matching Pi; omitted cwd uses that directory too. Existing configurations
that intended a path relative to the configuration file should use an absolute path.
Transport debug/error surfaces omit header, argument, URL and secret values. Static headers retain
precedence. OAuth client secrets keep request-time environment expansion. HTTP OAuth metadata fetches
and protocol requests reject redirects; configured metadata and advertised endpoints must use HTTPS
except for loopback fixtures. Child stderr is continuously drained into a private in-memory tail,
never written outside the frontend renderer. The MCP-owned diagnostics adapter keeps at most 8 KiB
of already-redacted tail bytes plus an incomplete configured-secret match. Display trims to 2,000
UTF-16 units without splitting a Unicode scalar and removes terminal controls. Handshake/discovery
errors and disconnected-tool failures include that tail; manager status observes transport closure
without altering the immutable tool catalog. `pi-plugin-mcp`'s private stdio transport owns the child
process group, stdin shutdown, bounded SIGTERM/SIGKILL escalation, and stderr settlement before
transport completion so inherited pipes cannot hang cleanup.

HTTP setup retries belong to the MCP client, not rmcp or generic session policy. The complete
connect-and-tool-discovery operation gets at most three attempts, with cancellable 250/1000 ms
backoffs inside the existing 30-second bound. Typed 408/429/5xx (except 501) and request/network
failures are transient; authentication, deterministic 4xx, protocol/closed/session-expired errors
and stdio startup are not general retry candidates. The extra fresh-transport legacy fallback is
limited to the typed uncorrelated discovery rejection, not arbitrary initialization failure. Request execution is not
replayed by this connection retry loop. Next-idle publication and the lifecycle supervisor remain
separate contracts; bounded retries do not mutate a live generation.

Supervised request admission keeps the original generation lease, run cancellation, transport
epoch and frozen callable grant. Host `session.tools()` is optional inventory evidence, not
the dispatch grant: ephemeral Agents intentionally return typed `Unbound` without access to
parent capabilities, after their `ScopedTool` has admitted the exact callable. MCP treats that
one value as absent inventory, not retired authority. A genuinely retired context, missing
descriptor in an available host inventory, retired generation, or denied scoped tool still
fails before wire dispatch or recovery. No parent capabilities or generic runtime API are added.
On the recorded ephemeral-admission inputs, `f6266d66` passed the complete MCP package
(328 passed, 2 live ignored), focused Coding MCP integration (46 passed, 49 outside the filter),
strict MCP/Coding Clippy, workspace formatting and diff checks. The earlier unfiltered
workspace depth-512 SIGABRT remains a failure; these focused results do not supersede it.

The L3 checkpoint used a checksum-pinned local rmcp 3.3.0 override for typed status/Retry-After
metadata at the non-success POST fallback; valid JSON-RPC error bodies still took the upstream
RPC path. Historical provenance remains in Git commit
`f54ddeb649c93b82bcefdfe445d60f5c1ce022d0`; decision #173 supersedes that delivery design.
The later opt-in SDK prototype must not be integrated or shipped. The bounded decision #188
transition removes the vendor/path override and restores the registry source/checksum together.
Registry inputs were restored by that transition; removal alone established no compilation or
behavioral result. Subsequent stock-adapter validation and remaining failures are recorded in
`docs/mcp-post-auth-gap-matrix.md`.

Decision #204 expands the private `pi-plugin-mcp` boundary to replace the stock HTTP worker,
not wrap it. `http_transport` is the sole HTTP session/stream owner, built on rmcp 3.3.0
public `WorkerTransport` and service contracts. rmcp retains RPC correlation, setup lifecycle,
OAuth protocol types/exchanges and stdio. The private `http_client` remains the bounded
HTTP framing/decoding backend. Its associated error travels through `StreamableHttpError::Client`,
not an I/O error masquerading as an HTTP status. Diagnostics expose only finite categories/statuses;
private getters retain classification and auth-challenge information without forwarding raw URLs,
headers, bodies or request errors through Display/Debug/source. Non-2xx precedes RPC-body semantics
on every HTTP entry point. JSON success bodies have a 16 MiB aggregate limit; successful controls
ignore bodies, whereas request 202/204 is a missing-reply failure. Caller headers are followed by
transport-owned setters, not rejected merely for using a reserved name. Exact JSON caller-header
ordering/folding, successful-response session capture, SSE syntax and exact byte accounting remain
separately open; this private transport delivery is not full parity. Application/setup JSON arrays
now use a private POST envelope rather than the SDK single-message response or a synthetic SSE
bridge. Whole-document parsing remains bounded; real members are validated and forwarded in order,
retaining the valid prefix before a malformed member. Setup batches acknowledge the real document
before bounded-channel backpressure, with only the #205 genuine pre-final Ping exception. At the
correlated reply, remaining JSON members become an SDK-owned-dispatch tail under the original
cancellation-registration lifetime; a bad tail cannot fail an already completed call. Four loopback
tests (`3e7db19d`) cover ordering, malformed prefix/tail, independent success and the setup Ping
boundary. An expanded gate exposed three regressions from treating JSON document end as premature
setup EOF. That added failure was removed: real setup errors remain available to SDK correlation
and the existing outer fallback policy, while empty/unrelated documents retain the caller deadline.
A fifth focused test verifies exact SDK uncorrelated-error handling for single and array documents.
The failed expanded gate and subsequent focused results are retained in the gap matrix. Corrected
full-input run `a3b2f94b` passed MCP **346 / 2 live ignored**, Coding MCP **47** and CLI MCP **7**,
with all targeted static gates 0. This is affected-input evidence, not workspace or full parity.
Explicit repair arrays and remaining tail/control races are still open. Follow-up run `005e5f7d`
is **0/3**: repair JSON arrays and pre-result SSE notifications are unsupported, and a delayed
SDK handler started on an old session positively sends its reply on the replacement session.
Stock rmcp captures `control_generation` at outbound-send creation, not inbound-handler start;
the earlier queued-control fence does not prove full callback ownership. Those failures and the
subsequently extended inputs invalidate any current full-package green claim for that receipt.
The person selected fresh SDK-service ownership in decision #215. Explicit pools now own an exact
slot through the existing supervisor slot/attempt lifecycle; generation views retain their weak
authority pins. Both use the same logical-operation budget, immutable callable grants, admitted-use
leases and draining list. The obsolete private in-place worker repair module, flight/channel,
saved-initialize replay, recovery configuration and transport-local replacement epoch are removed.
Only the exact connection owner can replace the service; raw workers return definitive rejection
unchanged. Explicit pools reconnect only after a definitive expiry recorded against that exact
transport, not an ordinary closed service. Their fresh setup retains the 5 s recovery bound rather
than inheriting supervised opening's 30 s budget. Regression tests move to the connection-owner
seam, retaining bounds, prefix/Ping assertions and positive callback-wire evidence. It must not
be patched with an ID side map, hidden recovery channel, SDK fork or cancelled admitted success. The new
owner fixture has positively verified both old/new callback headers and an unrelated old success,
but exposed stock setup dropping non-logging progress. A response-local, byte/item-bounded queue
now defers those genuine notifications to the ordinary SDK dispatcher after the correlated setup
response, ahead of its tail. Logging retains its existing SDK handshake path. This intentional
timing boundary does not claim pre-handshake callbacks or cross-log ordering; it is not another
RPC dispatcher, ID side map or recovery channel. Run `6b1cf999` passed the prefix/handler cases
and all 23 transport tests but exposed one plain-close reconnect regression among 52 recovery
tests. After its correction, `d1408dae` passed all 52 recovery tests and strict MCP Clippy. Removal
run `774a9752` then passed 59 recovery and 19 transport tests, with all targeted static checks 0.
Explicit shutdown now collects strong current/draining cleanup references atomically with slot
retirement, avoiding a collection/publication race while retaining silent last-owner revision
semantics. A new 2 s integration check requires both admitted old/current calls to retire and both
DELETEs to complete without reopening. Expanded run `36246c6e` passed that regression but recorded
MCP library 323 passed / 1 failed (integration targets not reached); Coding MCP 47, CLI MCP 7 and
all targeted static checks passed. The existing disconnected-stdio status test exposed loss of
its safe stderr tail in the new binding. Typed slot readiness now lets the client render the
current disconnected connection's existing redacted capture, without falling back to an obsolete
frozen transport. Run `1da73945` passed that unchanged regression and all 324 library tests, then
17 integration tests / 2 live ignored before the explicit OAuth integration caught two resource
503 reads instead of one; later integration targets were not reached. Coding MCP 47, CLI MCP 7
and targeted statics passed. Sharing the exact connection owner must not confer Coding's resource
transient-retry policy: that policy is now gated to supervised bindings, while explicit pools
retain definitive-expiry recovery and the combined application allowance. The adjacent needs-auth
handoff also belongs only to supervised Coding views: `fe02fd4a` passed the existing resource
case but a new public integration proved an independent explicit call was incorrectly fenced
after terminal auth. Both policies now use a typed supervised-slot accessor. Explicit auth still
returns typed guidance/cause without retiring its service; its subsequent accepted logical call
uses a new request ID on the same session, with no setup/refresh or frozen-catalog changes.
`c3290bab` passed both integrations with the original resource/replay assertions unchanged.
Final run `e210afe6` passed MCP 324 library + 38 integration tests (362 total, 2 live ignored),
Coding MCP 47 (49 outside filter), CLI MCP 7 and all six targeted gate exits at 0, including
supervised auth retirement, shared budgets, authority, callback isolation and shutdown coverage.
This completes #215 at its tested scope, not goal #124, general candidate/control-tail coverage,
full parity or the known failing unfiltered depth-512 workspace gate. Migrated fresh-setup errors
are asserted as typed owner readiness, with raw HTTP/control evidence retained in lower-seam tests. Cancellation of an incomplete SDK handshake
must produce real candidate DELETE within the bounded fixture; it does not claim synchronous
cleanup at explicit-owner close return.
The SDK adapter itself retains its public single-message contract. Typed SSE overflow is terminal in the sole private worker without impersonating rmcp's private marker.
Three supplemental loopback tests (`2175dc3b`) prove common-stream task completion, complete-prefix
preservation, release of still-open bodies and unrelated/admitted request success, including a
cursor and `retry: 0`. They supplement, rather than rerun or replace, the earlier package evidence.
The private byte adapter now performs nonfatal streaming UTF-8 replacement before the unchanged
public SSE parser, matching frozen Pi's `TextDecoder` for the tested malformed-byte subcase. It
retains at most three incomplete scalar bytes, flushes the decoder on clean EOF, preserves complete
frame-prefix delivery and drops the source/unread suffix on typed overflow. Original raw bounds
remain; normalized bytes also satisfy the same conservative line/event bounds so U+FFFD expansion
cannot bypass the cap. No SDK/control/retry/authority owner changes. Focused run `3209827d` passes
8 parser and 16 private-transport cases, including an actual SDK tool reply and independent success.
Final affected-input run `cf83ba1f` passes MCP 328 library + 42 integration tests (2 live ignored),
Coding MCP 47 (49 outside the filter), CLI MCP management 7 and all targeted static gates. This
is not an unfiltered workspace pass; the previously recorded depth-512 failure remains unresolved.
This does not establish SSE unfinished-line/event EOF dispatch, other field grammar, line-time
ID/retry updates or exact decoded-payload accounting; those ledger rows remain open.
Successful non-request POSTs also retain nonempty session headers in the private Accepted
envelope, before ignoring the body. Existing ordinary-send and cleanup metadata capture consume
them; the public SDK Accepted variant, request missing-reply failures, rejected-response handling
and connection/generation authority remain unchanged. Focused `f2460699` passes the two capture
regressions: actual SDK notification ACKs update subsequent POST/common-GET/DELETE headers,
empty/absent/rejected headers cannot replace the current ID, and backend response acknowledgements
retain metadata without parsing bodies. Final affected-input run `3b724e0f` passes MCP 330 library
+ 42 integration tests (2 live ignored), Coding MCP 47 (49 outside the filter), CLI MCP management
7 and all targeted static gates. This is not an unfiltered workspace pass.
The subsequent private GET envelope carries actual nonempty session headers alongside the body
through the static/provider/OAuth clients; the public SDK still returns only its original stream.
The existing worker captures successful GETs accepted as SSE before consuming their bodies. Each
opening reads this transport's current ID, retaining the originating protocol context and request
control; it does not select a new owner, publish a replacement, or change grants/auth allowances.
Desired-red `481ee67e` observes two exact stale-header failures. Focused `e3395123` passes 24
private transport and 11 backend tests plus targeted static gates, including genuine SDK common
and two-stage response-resume flows with independent success, exact cleanup and no RPC replay.
Affected-input `ef08e296` passes MCP 332 library + 42 integration tests (2 live ignored), Coding
MCP 47 (49 outside the filter), CLI MCP management 7, workspace fmt and diff. Its aggregate result
is **failed**: three-package all-target Clippy reports E0063 in the CLI test initializer at
`apps/pi-cli/src/config.rs:726` (missing new `no_tools`/`offline` fields). That unrelated uncommitted
file was not edited by this step; its current writer is unidentified and gate closure is held
for ownership/resolution. Successful-HTTP response validation failures, repeated IDs, concurrent
rotation/credential-wait timing, remaining resume/candidate
races and bootstrap-Pong active/protocol propagation remain gaps; no additional state or private
control channel is introduced.

One private OAuth reaction coordinator owns a versioned credential document, atomic revision checks,
shared refresh flights and cleanup-token capture. The rmcp `AuthorizationManager` is confined to the
token-exchange adapter. Normal transport settlement joins active refresh owners, and final owner drop
aborts unfinished exchanges. Plain 403 is terminal. Insufficient-scope 401/403 observes the challenge and requests sign-in
without refresh/replay. Other 401 can refresh once and replay after successful recovery even when
the token text is unchanged. Failed proactive refresh falls back to the current stored token.
Static/token-provider headers do not reactive-refresh. Host auth readiness uses the immutable effective
dispatch source: raw 401 is actionable only with an actually attached token/OAuth provider; static
Authorization bypasses that provider, so static/anonymous raw 401 is an ordinary safe failure.
Raw 403 is terminal unless the coordinator emits typed step-up guidance. Terminal application
auth uses the same typed classifier as setup. Its safe guidance wraps, rather than replaces,
the original HTTP error. A supervised operation reports the failure through its generation's
weak exact slot and admitted connection identity. The matching slot stops new admission and
records NeedsAuth for the next idle generation; a late failure cannot overwrite a replacement
or its in-progress opening. Detachment preserves unrelated admitted JSON/SSE successes and
cleans up only after their uses drain. This is the existing Rust draining/publication guarantee,
not frozen Pi's eager `dropClient` cancellation. Published registries and journals are not edited.
No browser authentication or eager replacement starts from that transition.

The A3 application handoff and response-stream provenance follow-up `29902372` passed the complete
MCP package (336 passed, 2 live ignored), focused Coding MCP integration (47 passed, 49 outside the
filter), strict MCP/Coding all-target Clippy, workspace fmt and diff checks. Coding coverage proves
that command-only status remains unsaved; ordinary idle submission publishes the new inventory
before the provider request and materializes the journal only with the first parent assistant
response. Separate live sessions and retained registries remain isolated. These results do not
supersede the failed unfiltered workspace or close the other MCP acceptance gaps.

Common-stream errors are different: frozen `McpClient` reports transport errors without failing
pending requests, and Coding installs no `onError` state transition. Its `onChallenge` cache can
change independently. Common errors alone must not be promoted to an application failure or
NeedsAuth; persistent challenge observation remains an open seam. Explicit/ACP uses a bounded
local allowance; supervised application POST/resource requests retain their shared logical allowance
and dispatch/cancellation fences. Each transport-owned common or response-stream GET opening,
including resumption, is a fresh frozen `authorizedFetch` invocation with at most one auth callback
and replay; it neither consumes nor inherits the originating application allowance. Response-stream
recovery must never reexecute the original RPC. This corrects the earlier cross-POST/GET budget
assumption, not the existing application POST/resource policy. Frozen detached resumptions do not
carry the original sender abort signal; stronger Rust request/epoch isolation is a deliberate
guarantee requiring evidence, not an existing Pi behavior. Two supplemental actual-slot provider-wait
tests (`108cc549`) prove cancellation and retirement before a resumed GET dispatches: a newer view
keeps the same connection, the suspended callback future is dropped, and independent/common-stream
work remains usable with no late GET, reexecution, OAuth exchange or cleanup-time token lookup.
They leave deadline and other control/tail races open. The private transport classifies failed
GET openings before scheduling another attempt, including the initial common GET. Its default
backoff is the frozen 1-second exponential delay, 30-second cap and five retries; SSE `retry`
can override the delay. After a correlated response it consumes only the existing body tail,
never reopens that response stream. Application failures before that response settle the original
transport send with its typed error rather than synthesizing a JSON-RPC error. A private
response-stream error wrapper preserves the underlying cause and distinguishes failure after
POST acceptance from rejection of the application POST. In frozen Pi this boundary produces a
local RPC stream error, so it cannot authorize application replay, session expiry or NeedsAuth.
The Rust wrapper preserves that behavior without manufacturing a JSON-RPC result/error; cancellation
and authority-control failures keep their original control types. Setup acknowledges
real SSE response headers before consuming the body: rmcp setup waits for send completion before
receiving pre-reply messages, so waiting for the final reply would deadlock the bounded receive
channel. rmcp 3.3.0 deliberately ignores pre-initialize pings
(`service/client.rs::expect_response`), unlike frozen Pi. Decision #205 permits one narrow
exception: before the initialization/discovery response, or during explicit session repair, the
private owner answers an actual Ping on that response stream with the original request ID and
standard empty-result Pong. It uses the existing authenticated POST backend, stream session,
active-epoch check, control deadline and enclosing task cancellation. It does not synthesize
initialize/tool replies or intercept other requests. After the correlated setup response, even
a Ping on the same body tail goes through the SDK handler; a custom-handler regression proves
that boundary. Failure after setup-header acknowledgement closes the incomplete connection;
it cannot retroactively change the completed send. Generic rmcp request-cancellation registration
stays alive through the body lifetime. There is no nested SDK AuthClient replay loop.

Explicit-client reinitialization is private to this same worker. A bounded repair request queue
joins one epoch-specific result; the worker, not the initiating caller, owns and joins the repair
task. Cancelling a waiter does not abandon the shared initialization; closing the transport aborts
and joins it. Concurrent failed repair waiters receive the original error through `Arc<HttpError>`
using the public worker error contract, preserving typed auth/status/control evidence and redaction.
The current implementation retains the failed result for that epoch until reconnect; failed-repair
readiness and non-Ping recovery-time peer requests remain open acceptance work.
No hidden SDK state, fabricated initialize/tool reply or extra HTTP worker is used. Coding disables this
repair path in favor of its existing supervised replacement owner. A private configuration exposes
only implemented settings, not an ignored SDK retry-policy option. Protocol header rules apply after
negotiation and use the raw tool-schema cache owned by that transport session.
This implementation is under validation; the frozen ledger preserves prior failures and handoff gaps.

Terminal session cleanup is a narrowly scoped freshness exception matching the frozen transport.
After closing ordinary dispatch, one best-effort DELETE may use that transport's latest **acquired**
bearer token, with a one-second bound and static-header precedence. It does not acquire credentials,
refresh, retry, interpret the response, persist credentials or mutate CAS/session journals. The
private wrapper/backend must not log tokens, headers or DELETE outcomes. Terminal cleanup also
retains the latest acquired JSON/SSE POST session identity, including an uncommitted repair
candidate. This is identity/version metadata only, not dispatch authority: recording it cannot
publish the candidate or advance the active epoch. A close-during-held-Pong regression proves
the candidate is cleaned up rather than the expired published session. Complete header capture
on all response kinds remains separately open. The private worker
does not use the stock HTTP worker's session-ID success trace. Evidence-only native CLI tests
(`f616f695`, 4/4 plus targeted static checks) positively observed DELETE 204/401/500/timeout with
exact session/auth/version, bounded exit and no sensitive stdout/stderr. The native CLI installs
no tracing subscriber; `RUST_LOG=trace` alone does not change that. Generic SDK worker-exit
diagnostics still exist, and this output observation does not capture caller-installed
subscribers or prove absence of emitted tracing events. Approved #219 then added only a locked
tracing dev-dependency and all-events, thread-local observation tests over the actual private
worker, with a separate fixture-server runtime. Run `57bc90c0` passed all four cases and targeted
statics: 38 setup events and 8 shutdown events (6 for timeout), including the real generic SDK
DEBUG `worker quit` positive control, with no session/Authorization/body marker in captured
events or span fields. Thus SDK tracing is not globally silent, but the specific stock HTTP-worker
session-ID trace is absent from this product path. Final run `d47bf1ef` also passed the stronger
bare-token assertion (4/4), all MCP workspace targets (324 library + 42 integration / 2 live
ignored), and native CLI unit/cleanup/management tests (251/4/7). Unfiltered workspace tests
still exited 101 solely at the known Coding depth-512 SIGABRT target; workspace strict Clippy,
fmt and diff exited 0. The aborted Coding integration target supplies no refreshed MCP-case
pass count. The lead accepted #219's existing evidence under original #183, closing
`SDK-CLEANUP-TRACE` only for d47bf1ef's inputs and these four scenarios. The rule is private/backend
cleanup silence about tokens/headers/body/status/error, no DELETE-outcome interpretation and no
credential reacquisition—not global SDK silence. Safe generic events need no suppression.
Source/public-entry/capture anchors are retained in the gap matrix's #219 section. No global
filter/suppression, production logging change or further suite run was made for acceptance.
Logout/new login does not rewrite an old transport's cache, so this DELETE may transmit an old token.
The cache never passes into a replacement transport or any GET/POST/application replay; application
dispatch still observes the ordinary freshness and cancellation fences.

A separate approved Rust compatibility seam permits one fresh Initialize after typed, wire-unattached
Discover HTTP 400/404, retaining the successful-response uncorrelated-error fallback. It does not
widen setup/resource retry classifiers. Frozen `legacy/pi@0ab23c37` initializes directly and has no
Discover step. Its actual client is repository-local `@earendil-works/pi-mcp@1.6.0`, not the official
TypeScript SDK. Neither it nor the Rust product consumes HTTP `Retry-After` for scheduling; the new
adapter does not retain that metadata. SSE `retry` remains a separate reconnection concept.

Local-library policy explicitly supplies `<agent-dir>/mcp.log` to the client handler. Typed stable
`notifications/message` payloads append timestamp/server/level/logger lines and indented continuations.
The private file rotates above 5 MiB before the next append, retaining `mcp.log.1`. A local mutex plus
a nonblocking advisory file lock protects append/rotation; failures (including cross-process lock
contention) are best effort, never request failures. Known configured values and inherited credential-like
environment values are redacted; arbitrary server-derived secrets cannot be inferred. The file is
therefore private server output, not a public transcript. Transport-only/ACP callers never infer paths
or create logs; read/save/disabled/untrusted-project paths do not initialize this sink. This adds no
terminal, session-storage, plugin contract or live-registry mutation seam.

`pi-plugin-mcp` owns OAuth independently of terminal and Coding adapters. The local library persists
OAuth state in private `<agent-dir>/mcp-auth.json` records keyed by the normalized server name plus
canonical URL, under an advisory lock with atomic replacement. A candidate connection may use a stored
access token and makes one reactive refresh-and-retry after a server rejects it; missing or rejected
credentials surface authorization-required rather than launching UI. Hosts explicitly call
`start_oauth_sign_in`, open its authorization URL, and return either a loopback callback URL or a pasted
redirect URL to the same state machine. The flow supports pre-registered clients, Pi's Client ID Metadata
Documents and Dynamic Client Registration; configured authorization-server metadata is fetched only from
a validated URL. `AbortSignal` cancels discovery, registration and token exchange by dropping the in-flight
request. Sign-out removes only the exact name-plus-URL identity.

Provider authentication is a separate request-time `McpProviderTokenResolver` interface on
`McpClientAuth`. It neither imports provider implementations nor depends on `pi-coding`; a host attaches
the resolver to the candidate library/tool set. The token is resolved anew for every POST and GET/SSE so refreshes do not require rebuilding a
generation; terminal deletion uses only the acquired-token cache described above. Resolver failures and all logs are
secret-free. Project MCP files cannot name a provider and therefore cannot borrow a user-level provider
credential merely by gaining project trust. Coding and the CLI inject their shared stored-first
credential resolver at this seam, without borrowing a model's explicit CLI key. Explicit
Authorization headers retain precedence over provider and managed OAuth credentials.

`ProductSessionFactory` reloads files after trust resolution and uses
`McpLibrary::prepare_supervised_generation` to prepare a fresh immutable view over session-scoped
connections. All eligible servers start concurrently, but only effective enabled direct exposure
(base exposure or per-tool overrides) participates in one shared ten-second startup budget.
Indirect-only generations do not wait. Pending, needs-auth and failed servers do not discard healthy
ready siblings; namespace/registry invariants still reject the complete candidate. The legacy
standalone `prepare`/`prepare_generation` APIs retain their strict preparation behavior.

MCP's supervisor stores only unresolved transport definitions, auth dependencies, raw protocol
inventory, epochs and readiness revisions. Resolution, validation and complete connection/discovery
fit inside a thirty-second attempt; superseded workers cannot publish. Equivalent attempts survive
cancelled waiters and candidate rebuilds. Reuse requires matching config, transport options, defining
scope, trust and effective auth identity/revision; policy-only exposure/deadline changes remain
view-local. Stdio/static Authorization ignore unused auth dependencies; provider resolvers and OAuth
stores have explicit source identity. Closure observation advances readiness without a polling task.
Frozen executable views are projected from raw inventories through one shared collision-safe builder.

Ordinary Reload with unchanged connection/trust/auth inputs reuses the transport and its last
immutable tool/metadata/instructions snapshot; it does not run initialize or list tools merely to
refresh them. Explicit `/mcp reconnect` or a changed connection fingerprint replaces the transport
and refreshes both tools and initialize-only instructions. This is an approved Rust divergence from
upstream Pi's TypeScript session reload plus MCP `session_shutdown`, which close the old connections.

`tools/list_changed` refreshes tools through the existing peer. Stable notifications and modern SDK
subscriptions are established before initial discovery; a monotonic event baseline prevents a race
with that first list. A weak, cancellable slot worker coalesces bursts, performs one list at a time,
and follows up for events arriving during a list. The refresh-only typed SDK pager uses one bounded
deadline and explicit request cancellation, because dropping the SDK convenience-list future does
not cancel its pending request. No HTTP/auth wire implementation or initial-setup retry loop is
added. Exact connection/attempt fencing discards obsolete completions. Initialize-only metadata is
unchanged. Failed refresh retains tools and transport with a bounded connected-with-refresh-error
diagnostic. Inventory or diagnostic transitions advance readiness; equivalent/reordered inventories
and repeated identical errors do not. Publication still happens only as a complete next-idle
replacement. A genuine update of a still-published historical slot may conservatively dirty a newer
candidate once; draining that old source stops subsequent notifications, rather than resetting a
baseline and hiding races.

Coding filters historical/current selection candidates through the live overlay ceiling, and MCP
classifies them against trusted configured servers, exposure and actual qualified-name inventory.
Lossy names, hashes, truncated/overlapping namespaces or mixed exposure can remain unresolved while
relevant inventory is pending or failed; they are never guessed or prematurely forgotten. Exact
visible/granted inventory resolves them; completed inventories with no exact match prune them with
a bounded diagnostic. Any already-named alias whose identity remains ambiguous is quarantined from
the executable projection after naming, without renaming peers or altering raw transport inventory.
A generation-local reader captures only a `WeakGenerationHandle`, bound before startup hooks via `bind_generation`, so MCP
entrypoint activation merges live desired intent and cannot resurrect an earlier hook's explicit
clear. The supervisor retains none of this executable selection policy.

The sole strong per-generation supervisor lease lives in an opaque MCP readiness source captured
by `GenerationFreshness`, separately from executable runtime/plugin/command snapshots. Those views
and Coding's live-runtime cache hold only weak leases. Unpublished candidates cannot displace a
published cache owner. Each source pins the exact raw slots and epoch captured by its snapshot, not
a later current map. The supervisor keeps only weak published-slot references beside its staged
transport map. Reconciliation releases map ownership rather than cancelling published pins. Dropping
an unpublished current candidate restores live published slots and cleans up candidate-exclusive
transports; an older abandoned source cannot roll back a newer epoch or resurrect an authoritative
remove/logout/reconnect. Equivalent historical pins permit configuration reversion without reopening
the transport. Last-slot-owner cleanup cancels even when executable inventory remains retained and
does not itself stale replacement readiness; genuine readiness changes still notify. A successful
Reload releases the old lease after the new candidate owns the same supervisor.
New/resume/fork/shutdown retire the old owner. Abrupt owner drop cancels retained transports even if
old executable views survive. The immutable local-library MCP plugin owns discovered tools plus the
registered `/mcp` command. Explicit `McpToolSet` callers such as ACP instead receive tools only and
never trigger local-file discovery or command registration. The CLI's `pi mcp add/remove/list` path
runs before product/session construction and preserves command-specific exit codes. Bare `/mcp` uses
semantic state-dependent selectors, including a read-only offered-tool inventory that retains hidden
tools without registering them. Trusted project-only enable/disable creates a policy override without
copying global transports or credentials. Omitted login/logout/reconnect names select the sole eligible
or sole pending OAuth candidate, otherwise prompt; noninteractive ambiguity requires a name. MCP owns
its action/name completion metadata, published through the generic frozen command catalog. Back,
read-only selection and cancellation do not write or reload. Supervised reconnect invalidates the
current attempt/backoff and requests the existing whole-session reload; standalone reconnect still
proves the named connection first. Successful disable/remove/logout fences stale configuration and
attempt epochs. Policy changes save the candidate file, then request whole-session reload.
HTTP add can author typed unresolved OAuth settings without resolving secrets or initiating sign-in;
invalid options leave bytes unchanged. `McpLibrary::with_command_values(true)` is an explicit
local-library capability, enabled by Coding/CLI after resolving trust. Only enabled eligible entries
may resolve `!command` in env/header values immediately before connection, and in OAuth client-secret
values only for explicit sign-in or a needed refresh. A usable stored token never needs its secret.
MCP owns the uncached ten-second limit, separate 1 MiB byte caps, strict UTF-8,
trim/nonempty success and secret-free errors; `pi-shell::capture` owns process execution/cleanup.
Parsing, saving, metadata inspection and credential watches never run helpers; credential watches
and logout resolve only the name/URL identity, not env/header/client-secret values. Static
Authorization still bypasses OAuth helpers. Transport-only/ACP inputs gain no execution capability.
Because rmcp freezes connection-time client settings, a private MCP auth adapter resolves local
settings inside a single-flight refresh and supplies typed `OAuthClientConfig` to rmcp. rmcp remains
the OAuth protocol/exchange owner: no serialized request rewriting or SDK fork. A shared refresh
owns its bounded helper and exchange lifetime; cancelling a caller stops its wait, not another
caller's work or a token save already owed. Overlapping requests share success or failure, and each
request gets at most one 401-triggered retry. Conditional store writes prevent a detached refresh
from overwriting a newer login or resurrecting logout. Explicit transport/ACP clients retain the
SDK auth path without the local settings capability.
Value templates match Pi's embedded `$VAR`/`${VAR}` and `$$`/`$!` escaping, with missing/empty env
references rejected and resolved bytes never rescanned. Existing Rust `${env:VAR}` and transport-field
environment expansion remain documented extensions; URL/command/args/cwd never execute value helpers.
Inspection includes optional provider identity and unknown-name
errors give configured-name/trust guidance without reading ignored project definitions. Shell OAuth
allows non-TTY callbacks/already-authorized probes and positive finite fractional timeout seconds;
only pasted input needs a terminal. Per-server connection/resolution/auth failures in supervised
preparation become frozen readiness diagnostics; document, identity or registration-invariant failures
reject the candidate without swapping the current generation. Configuration already saved on disk
remains pending; errors direct the user to retry reload or revert those edits. Transport ownership is
reference-counted separately from policy views; the final supervisor owner cancels transports and
child processes regardless of retained old views. Explicit client pools retain their existing ownership
and strict connection/discovery contracts. Request cancellation uses the SDK's negotiated
notification/stream-close semantics. Server-returned tool content retains normal tool semantics.
Text, images and embedded text/image resources are projected into normal Pi tool results; the full raw
result remains in result details. Structured-only results fall back to JSON text, empty errors receive
visible text, and binary resources are saved to private temporary files. Model-facing text over 20 KiB
keeps its head and tail with the full text persisted for later read calls. Audio has a bounded text
placeholder. The input adapter fills missing object type/properties without dropping schema keywords.
Tool calls and resource requests have a 60-second idle timeout (configurable in local mcp.json); matched progress resets
that timeout and reaches ToolUpdateSink. Abort/timeout use SDK cancellation. A concrete client handler
also advertises the session cwd as a stable MCP root; it does not mutate registries. Discovery checks
the tools capability before listing so resources-only servers can connect. Negotiated server
instructions are captured as tool namespace metadata. Agent provider-request projection appends each
active namespace once, so a newly discovered tool has instructions on its very next call without
mutating the base or run-local hook prompt. Explicit-client and local-library plugins use the same
metadata; reload replaces it. Shared resource tools carry the visible resource servers’ instructions.
Local policy accepts direct/codemode/deferred/hidden exposure and ordered per-tool exact/wildcard overrides. Exact
remote names win over the first matching pattern. Hidden tools are omitted from registration, since
removing a name only from provider declarations is not an execution restriction. Omitted exposure
defaults to codemode, matching Pi. Configurations that need direct declarations must explicitly set
`exposure: "direct"`. Codemode (including its codemode-deferred alias) maps to generic deferred registration,
matching Pi: scripts can call these tools without activating individual provider declarations.
The coding product supplies codemode as a builtin. The MCP product plugin's `session_start` hook
appends the capable codemode entry point to the restored active selection when enabled server
configuration contains codemode exposure, including unmatched per-tool overrides. Top-level
`autoEnableCodemode` defaults to true; a trusted project's explicit boolean overrides the global
value, while omission inherits it. False only suppresses automatic addition and never removes an
already active entry point. Deferred exposure similarly activates capable tool_search independently
of this flag. A warning reports indirect tools when neither entry point is active. Activation
requires `Tool::reaches_tools`, so same-named unrelated tools are not activated. Policy stays in
MCP; generic runtimes only expose capability queries and ordinary selection mutation.
Startup runs after selection restoration for fresh, reload, resume and fork generations; changes
use the normal `ActiveToolsChange` records without forcing lazy session files to materialize.
Managed child sessions use the same activation rules within their allowed tool catalog; the MCP
plugin does not branch on execution origin. Every publication contains a complete immutable snapshot;
later connection readiness is published only through the existing next-idle generation transaction.
Unlike Pi's tool-call-time selective registration, a server becoming ready during a turn cannot add
tools or hand execution to a new generation in that same turn. Pending diagnostics make this deliberate
Rust timing divergence visible; tool execution is never replayed merely to adopt a newer inventory.
Invalid flag types reject the candidate rather than accumulating per-entry Pi diagnostics. OAuth and
provider-auth values remain connection dependencies rather than registry mutations. Description
contributes a server summary. `McpLibrary::login` validates defining scope, probes first, sends the
challenge through `McpOAuthHost` and verifies the resulting connection. Already-authorized servers
skip interaction. In supervised sessions, semantic `/mcp login` (`McpLibrary::login_for_reload`)
consumes any active or runtime step-up challenge directly, unions previously granted scopes on
same-issuer step-up authorization, invalidates the superseded slot, and verifies readiness through
the subsequent whole-generation reload rather than issuing redundant pre- or post-login probes.
`McpOAuthPrompt` carries only semantic URL/notice/pasted-response interaction.
`apps/pi-cli` owns the native browser opener and loopback callback listener: ephemeral port by default,
configured callback URL/port when present, exact state/path checks using the actual CIMD redirect,
bounded request parsing, and pasted fallback when launching or binding fails. Only HTTP(S) URLs can
reach the OS opener. Its cancellable hidden terminal reader restores terminal state when callback,
paste, cancellation or timeout wins. Semantic `/mcp login` uses the same host with an input surface;
semantic login/logout then request complete replacement rather than mutating the pool. Both default
to a 300-second whole-login timeout; shell `--timeout` accepts positive finite fractional seconds
within the representable duration range. Browser/listener-free
embedding hosts retain manual redirect input. `begin_login` remains the lower-level manual Interface.
`logout` removes only the exact name/URL identity, not provider/header credentials; no token is
fabricated or persisted as authenticated merely because authorization starts.

Coding supplies `McpClientAuth` with the durable OAuth store and a named-provider adapter backed by
its shared stored-first credential resolution/refresh policy. The selected model's explicit CLI key
is not borrowed by MCP, and static Authorization headers bypass provider resolution and managed OAuth.
`McpCredentialWatch` exposes only opaque revisions of enabled HTTP identities and named-provider
requirements. Pending authorization/client registration and unrelated credentials are excluded.
Coding captures revisions before connection preparation so external login racing a probe is not lost;
external login, replacement and logout trigger whole-generation replacement before the next idle
submission, including for already-ready transports that may cache OAuth tokens.

`pi-session::LiveRuntimeScopeId` is a domain-neutral, opaque, process-local identity supplied on
`SessionGenerationRequest` before initial preparation. Reload and freshness refresh preserve it;
initial creation, New, Resume (including the same file), and Fork/Branch allocate a fresh candidate
scope. The scope changes only at successful publication, so failed preparation retains the current
identity. A checked process-wide allocator never wraps. Session path is deliberately not live identity:
independent managers may open the same persisted path through one shared factory. Coding uses the
scope only for its weak MCP lease cache. The ID has no wire, UI or Pi-v4 representation and never
materializes a lazy session file.

`pi-session::GenerationFreshness` is domain-neutral: it names no MCP service or credential policy.
Admission rechecks freshness after waiting for a prior activity. Automatic replacement reserves idle
activity and lifecycle atomically and cannot abort another admitted run; explicit reload retains its
existing interrupting semantics. Concurrent waiters hand already-command-processed input to the
published generation, without replaying commands or consuming queues out of order. A live, shared
abort epoch survives replacement so cancelling a refresh-waiting input cannot submit it afterward.
Owner binding precedes publication. Candidate preparation failure retains the old generation; an
already-started transaction retains the existing complete-on-drop rule, but a cancelled input never
reaches the provider. No freshness-only Pi v4 record is added and drafts retain lazy persistence.
Transport-only public config resolution accepts only plain direct policy instead of silently dropping
codemode (including omitted exposure) or other policy; explicit `McpToolSet::connect` callers such as
ACP request direct tools without local discovery or script-entry activation.
`parse_document` preserves optional document policy, while entry-only `parse_config` rejects explicit
`autoEnableCodemode`. McpLibrary prepares the combined policy and transport. Global document repair does not depend on a
valid project document; project policy overrides are validated against global definitions when saved.

Canonical names match Pi's case-preserving normalization and 64-character limit; long names and all
colliding names get an eight-hex SHA-256 suffix. Names are assigned before exposure filtering. No
legacy aliases are registered: they could collide with another canonical tool. Stored messages remain
unchanged, and old selected names missing from the new catalog follow existing unavailable-tool
resume behavior. Explicit scripts and tool selections must migrate to the canonical names.

MCP tools with `readOnlyHint: true` may run in parallel. All other tools are sequential so a
mutation completes before subsequent calls; annotations affect scheduling, not authorization.

Private Pi-owned MCP modules own JSON-RPC wire framing, peer correlation and lifecycle,
legacy-initialize fallback after uncorrelated or unrecognized `server/discover` rejections, stdio
process-group management, and Streamable HTTP session headers, serialized `notifications/initialized`
delivery, optional common `GET` SSE streams, response-stream reconnects, and reactive refresh
coordination as described above; the pinned `rmcp` crate is retained only for OAuth discovery,
client registration, and token exchanges. Official protocol and OAuth conformance against
`@modelcontextprotocol/conformance@0.2.0-alpha.11` (`2025-03-26`, `2025-06-18`, `2025-11-25`) is
verified by `conformance/mcp-conformance/run.mjs`. Standalone 2024 HTTP+SSE is explicitly rejected. Static/environment-backed
headers remain supported and an explicit static Authorization header bypasses managed OAuth.
`pi-acp` advertises HTTP but not legacy SSE and converts client-supplied
headers without local environment expansion. The CLI ACP host sets `load_mcp_config = false`,
including for empty client server lists; embedded ACP hosts must do the same. ACP never initiates
browser authorization. It returns typed authorization-required errors with external `pi mcp login`
and retry guidance. `AcpOptions::mcp_oauth_store` is explicit opt-in reuse of exact name/URL credentials;
the CLI injects its durable store, while the default remains isolated. ACP overlays remain transient
and never enter Pi v4 storage. This consolidation does not add an MCP feature switch:
`load_mcp_config` still controls only local discovery, and ACP capability negotiation and
client-provided server handling remain unchanged. A shared enable/disable capability policy is a
separate change, not implied by depending on a plugin crate.
Some deployed legacy servers return an uncorrelated error to the modern `server/discover` probe
(DeepWiki uses the fixed id `server-error`). If automatic lifecycle negotiation fails, `pi-plugin-mcp`
opens one fresh transport and attempts the stable `initialize` lifecycle. It never retries on the
same ambiguous transport, and startup remains bounded by the existing connection timeout.
A generation with visible resource-capable servers registers three shared resource tools:
list_mcp_resources, list_mcp_resource_templates and read_mcp_resource. Server-wide hidden exposure
excludes that server's resources even when an individual ordinary tool is direct. Named-server
listings return one page; aggregate listings concurrently read all pages, preserve successful servers
and report individual failures. Both list kinds reject a cursor without a server. Repeated cursors and
Pi's 1000-page limit bound aggregate pagination. A missing resources/templates/list method is an
empty catalog. Resource requests use the same private request/cancellation/progress adapter as
server tool calls; no generic runtime command-name policy is introduced.

Resource lists remove icons and transport _meta, and filter ui:// / profile=mcp-app UI resources.
Explicit URI reads remain server-validated as in Pi, without a local listing allowlist. The result
adapter labels multi-content reads, projects text/images and persists other blobs, retains full
structured payloads in details, and strips per-resource _meta. Resource links point to the reader
only when the calling tool's session exposes it and the server is resource-visible. Resource-only
instructions use the same per-request namespace projection. Catalog registration and resource
visibility remain generation snapshots; list/read data is fetched per call. Hiding the last eligible
server removes these tools on reload, while stored history remains replayable. Aggregate ordering
uses deterministic server names rather than JavaScript's host locale. MCP Apps rendering, prompts
browsing, sampling and elicitation UI remain outside the current product surface.

Desktop Settings exposes global/project scope, compact server forms and enable switches, a direct
JSON editor for advanced fields, revision-safe saves, and explicit connection tests of saved
configuration. No test runs automatically and no runtime registry is mutated by a save.
`/mcp status` describes the generation snapshot and resource availability; `/mcp paths` identifies configuration files;
`/mcp test <name>` probes current saved configuration; `/mcp reload` rebuilds the whole managed
session through the existing replacement transaction. These registered commands work in Desktop
and TUI without transport policy in either frontend.

## Deferred tool discovery

`pi-plugin` owns immutable `ToolDiscovery` metadata beside executable tools: direct/deferred exposure
and optional `ToolNamespace`. Ordinary registration remains direct. `register_tool_with_discovery`
adds metadata during generation construction; publication never mutates the registry. Default tool
selection excludes deferred tools, while explicit and restored selections may include them.
`ToolContext::discoverable_tools` is a run-scoped snapshot of visible, inactive deferred tools supplied
by the scheduler. Restricted/ephemeral registries exclude denied tools from discovery and activation;
search cannot widen an inherited tool ceiling. Standalone contexts have no implicit catalog.

`plugins/features/pi-plugin-tool-search` owns BM25 metadata search, local schema-reference traversal,
NFC/identifier normalization and ICU dictionary segmentation. It has no MCP or Session dependency.
Search returns ordinary `ToolResult.added_tool_names`; the final successful message hook determines
the additions. Agent filters them through the immutable scope, deduplicates and updates the next
request and live selection. Sequential calls refresh their discovery snapshot while retaining the
shared hook context. Session appends the tool result and ordinary v4 `ActiveToolsChange` together;
resume and tree navigation restore that selection rather than unioning historical result metadata.
The session wire schema is unchanged. Native plugins must rebuild against the changed context layout
through the existing exact-build fingerprint checks.

Coding registers the generic search plugin in every generation, initially inactive unless explicitly
selected or required by MCP deferred exposure, including unmatched per-tool overrides. A standalone
MCP library still registers its helper when needed; Coding disables that fallback explicitly with
`McpLibrary::with_tool_search_registration(false)` to avoid duplicate identities. MCP's prompt hook
lists configured enabled indirect servers regardless of active entry points, using only the reach
hints present in the directory. Namespace instructions are projected from actually active tools on
every provider request; no duplicate active-server summary is appended. Shared resource tools are
direct if any visible resource server is direct, otherwise deferred. Their input and output schemas
match Pi, so codemode advertises the same structured values it returns. Ordinary MCP tools also
declare the complete CallToolResult envelope; embedded remote schemas relocate local references
without rewriting JSON data examples. Content-only native/JS tool-result patches invalidate stale
structured output; explicit `structured_content`/`structuredContent` replacements chain with them.
Hidden resources remain
unreachable. Duplicate registry identities still fail construction.

Deliberate Rust differences remain: stable Rust catalog ordering replaces locale-sensitive tie ordering. Compiled ICU dictionaries can differ
from the Node host's ICU version. New schemas and namespace instructions are available in the next
request; generic base-prompt snippets are rerendered after the run, preserving the existing run-local
hook prompt. A failed render prevents a subsequent run from using a stale base prompt.
Asynchronous catalog registration remains future work. The script executor is described below.

## Codemode execution

`domains/coding/plugins/features/pi-plugin-codemode` provides the independent `CodemodePlugin`. The coding product
registers it through a generation factory as an optional ordinary built-in selectable via `defaultTools`
or `--tools`; MCP's configured auto-activation may append it at session startup as described above.
The tool accepts `{ "code": "..." }` (additional fields are ignored), or raw JavaScript or
TypeScript through its provider grammar. Scripts run in a strict-mode async arrow in UTC, with
`tools` and `console` installed as protected globals that local declarations can shadow. Both
standalone and Node delivery adapters use the same Rust host and embedded DJS engine. General
JS/TS extensions still use the separate Node host.

`pi-plugin::ToolContext` exposes a scoped nested catalog and `execute_tool` capability. The Agent
scheduler supplies active direct tools and visible deferred tools from the captured immutable
generation, excluding `Tool::model_only` tools. Scoped registries remain authoritative. Each nested
call uses ordinary preparation, validation, `tool_call` and `tool_result` hooks; hooks carry the
parent call ID. Invocation lifetime guards retire retained contexts and cancel descendants on
settlement or drop. Each invocation owns its started nested tasks: cancelled calls receive a
one-second result-hook cleanup window, then unfinished tasks are aborted and joined. On parent
interruption, completed child usage is attached to its abort result; successful codemode results
already aggregate that usage. No cancelled invocation starts queued work or detaches child tasks.
The first version supports one nested level. A shared bounded gate permits
parallel tools and gives sequential tools exclusive execution. Catalog and assistant snapshots are
shared within the batch so ordinary tools do not each clone the full schema catalog.

Nested calls emit parent tool updates, without adding standalone tool-result messages to history.
Codemode retains call summaries in the outer result's details and sums nested usage there. Unlike
Pi's JavaScript Session, which accounts for nested tools separately and returns only model usage,
the Rust host charges nested work exactly once through the outer result or interruption ledger;
it does not add standalone nested transcript messages. Only explicit script output enters
model-visible content. The `Tool::structured_output` method
opts into a structured script result after hooks; the default joins text content. MCP opts in with
the complete `CallToolResult` minus top-level `_meta`, including remote error objects. Transport,
validation and blocked-call failures reject the script promise. Resource tools opt in with their
listing/read payloads. This preserves existing private details and the Pi v4 session wire format.

The feature owns `tools`, `ALL_TOOLS`, `searchTools`, `describeTool`, `describeNamespace`,
`text`, `image`, `console`, `exit`, `store` and `load`. Coding enables the optional `models` facade;
the plain plugin leaves it absent. Tool identifiers use first-registration-wins collisions, and
namespace lookup normalizes names and registered aliases. Search reuses the generic BM25
implementation; namespace descriptions expose negotiated instructions. The JavaScript shim owns
observable helper semantics; the DJS base snapshot freezes intrinsics.
Successful store changes append ordinary
`codemode-store` custom entries (`set` and `delete`), reconstructed only from the selected branch.
Failed or cancelled scripts keep partial output and do not commit their store changes. Reload
rebuilds executable state; a fresh VM is used for every script.

`models.getModelsOfType`, `getAvailableOfType` and `getModelOfType` query typed chat, classifier
and image catalogs through generation-bound `ModelsContext`. The existing chat-only `ModelSpec`,
selectors and session model values remain unchanged. `ClassifierModelSpec`, `ImageModelSpec` and
`AnyModelSpec` are core values, registered through the existing `ProviderRegisterContext` and
frozen in the same `ModelRuntime`. Typed catalog replacements validate before publication; there
is no additional plugin lifecycle. Provider implementations may support `classify` and
`generate_images` independently of chat streaming. Default implementations report unsupported
operations. Credentials and headers remain inside provider adapters. Typed catalog queries and
nested-tool inventories retain registration order; existing sorted chat/catalog presentation APIs
remain sorted. Classifier questions, choice criteria, answers and probability maps preserve insertion
order through typed native interfaces. These public-layout changes require the existing exact-build
native-plugin fingerprint check and rebuilding native plugins. Optional tool namespace metadata,
including aliases, crosses the JavaScript extension manifest without changing tool exposure policy.

The model facade delegates availability and inference to the native host.
`ModelRuntime::query_available_models_of_type` concurrently checks each selected provider's complete
catalog through `Provider::filter_available_models`, then projects approved identities back onto
canonical registered metadata in registration order. Queries are cancellable and never mutate the
immutable generation catalog. Synchronous availability APIs remain generation-time snapshots for
existing selection callers. Coding credential checks reread local configuration without OAuth
refresh, auth locks, credential-command execution or remote requests; refresh-capable custom
`CredentialSource` implementations must override the read-only `check` seam. Credential addition,
removal and account-filter changes take effect on the next query. Copilot availability filters no
longer destructively narrow registration (including `availableClassifierModelIds` for Copilot decision
models); OpenAI Decisions on the `openai` provider excludes OAuth-only ChatGPT credentials, whereas
OAuth-backed gateways such as GitHub Copilot and Radius remain eligible. Dynamic Radius `/v1/config`
and `models-store.json` refreshes replace static Radius decision and image entries alongside chat models.
Typed contexts preserve supported fields, including image text signatures, but reject malformed
known metadata and do not forward arbitrary JavaScript properties. Catalog fixtures and fake-auth/
transport regressions supplement the executable codemode facade oracle; none require real credentials.

Codemode's `models.classify` and `models.generateImages` validate structured input (including the
optional `{ aspectRatio?, size? }` third argument to `generateImages`), attach the active session ID
to `ClassifierOptions` / `ImagesOptions` when executing inside a session, resolve only
the supplied provider/id against canonical host metadata, and call those provider capabilities
(`typesafe-system-one`, `cloudflare-workers-ai-system-one`, `openai-decisions`, `llama-cpp-classify`,
`pi-decision`, `openrouter-chat-images`, `openrouter-images`, and `pi-image`). Classifier and image
results preserve provider `responseId` values when reported, split reasoning/image output tokens,
and disable automatic transport retries on per-image billed OpenRouter endpoints (`maxRetries = 0`)
and OpenAI Decisions `504` gateway timeouts.
They do not register synthetic tools or trigger tool hooks. Provider wire hooks still run at the
adapter's final-payload seam. Invalid arguments reject, whereas provider failures resolve typed
error/aborted results. Four inference slots per script constrain parallel requests; queries do not
use them. Call rows contain only model references, status/error and cost. Successful, failed and
interrupted scripts retain completed inference usage through the ordinary outer ToolResult; the
invocation-scoped `ToolContext::record_usage` ledger supplies completed usage when the scheduler
replaces the parent with an abort result, without duplicating normal accounting. Generated image
blocks require explicit `image(block)` output; otherwise the script result includes a reminder.

The pure-Rust DJS VM has a 256 MiB arena heap and is initialized from a sealed process-wide
snapshot. Synchronous engine work runs on a shared blocking pool; the async host retains tool
scheduling and does not occupy a worker thread while waiting for tool replies. The engine polls
for cancellation and deadlines during metered work. The admission reservation stays with the VM
until engine cleanup, even if the original caller drops. The sandbox exposes no Node, filesystem,
network, timer or module loader globals. The process-wide worker limit defaults to two and reads
`PI_CODEMODE_MAX_WORKERS` dynamically; waiters are FIFO, cancellable, and wait at most 60 seconds
or the remaining explicit script deadline. An explicit first-line `timeout_ms` covers admission,
VM work and nested calls. Unawaited calls enter the pipeline on ordinary settlement, but external
abort or timeout closes admission before draining already-started calls through their result hooks.

The previous Rust-only source, call-count, argument, reply and catalog quotas are removed.
The prelude enforces the oracle's 16 Mi UTF-16 output-character and 100,000-item production limits,
plus 256 Ki JSON characters per stored value and 1 Mi total including keys. Output formatting
happens after settlement: adjacent text joins, console output follows text/images, failures include
script stacks and call summaries, and headers report wall time. The token budget counts UTF-16
units at four per estimated token, preserves text head/tail and writes complete formatted text to
a temporary file exposed through `details.fullOutputPath`. Images do not consume the text budget;
image signatures determine MIME type and saved-path labels are added after truncation. On/Only
loadout modes and TypeScript declarations share the same rendering policy as discovery.

The executable oracle is fixed at legacy Pi `800bd82733d8ef7bbface0d9dc687b9bb857af19` (v1.8.0), covering
coding-agent codemode and `packages/codemode`. Native session-store persistence, disk reopen/resume
and selected-branch replay are tested separately; the standalone JavaScript durable sandbox API
is not reproduced. DJS rather than QuickJS-WASM is a deliberate divergence: strict-mode script
semantics, available intrinsics, engine diagnostics, and stack formatting are not identical.
Synchronous operations that do not poll for interruption may delay VM cleanup. The heap guard is not an RSS
or OS-isolation boundary. Rust JSON bridge values require Unicode scalar strings. Tool arguments,
structured replies and store values support 512 object/array levels (root container depth one);
shallow bridge wrappers get independent headroom. `pi-core::json` checks structural depth before
disabling serde's default recursion guard, then uses stack-growing decoding/encoding. Session
JSONL decode, validation, encode and snapshots opt into a separate 1024-level document bound,
retaining the v4 wire format and branch/lazy-persistence semantics. Other JSON boundaries retain
serde's default guard. Over-limit arguments/store writes and bridge decode failures are terminal
sandbox outcomes, including after the prelude reports done. Serialized object/array return output
avoids a redundant host decode. Exact V8 diagnostic wording and lossless lone-surrogate transport
are accepted non-goals; invalid `@options` JSON keeps the Rust parser's diagnostic suffix. These
representation/diagnostic differences are explicit, not an engine-parity claim.

When running inside a persistent session (or with an injected `CodemodeReplayStore`), `CodemodeTool`
declares `ToolReplay::Safe` and pairs deterministic DJS setup with a self-cleaning per-call
scratch journal under `<session_dir>/.codemode-replay/<session_id>_<tool_call_id>.jsonl` (`0700`
directory, `0600` file, symlink rejection, per-record `sync_data`, 7-day lazy GC, and
`agent_settled` orphan cleanup). Replay uses DJS's seeded PRNG, virtual UTC clock, strong weak
references, and frozen intrinsics. The virtual time advances monotonically when host replies
supply `settled_at_ms`. A journal from the old QuickJS engine fails the sandbox fingerprint
check rather than repeating its tool calls; settled session data does not change. On first run, `Header`
freezes `codeSha256`, `sandbox_fingerprint`, `(seed, startedAtMs)`, `toolsSnapshot`,
`namespacesSnapshot`, `globalsSnapshot`, and initial `storeSnapshot`; each nested call appends
`Admitted(requestId, callKind, name, argsSha256, replay)` before host execution and
`Settled(deliverySeq, requestId, issuedBeforeDelivery, nowMs, reply, callRecord, usage)` on
delivery. During `resume_interrupted()`, settled prefix calls replay in exact `deliverySeq` order
once `issued_count >= issuedBeforeDelivery` (preserving `Promise.all` out-of-order microtask
interleaving and single-charge `ToolResult.usage` without re-invoking `ToolContext::record_usage`),
in-flight `Admitted`-only calls re-run only when both recorded and live `ToolReplay` are `Safe`
(never re-running `ToolReplay::Never` tools or billed `models.classify` / `models.generateImages`),
and any header, argument, or early-exit mismatch fails closed with `ReplayDivergence` without
committing `store()` writes. Settling the outer `CodemodeTool` removes the scratch file immediately,
keeping the v4 session `.jsonl` free of nested scratch records. Generic runtimes contain no
codemode/MCP name policy.

## Core contracts

- `Provider`: accepts semantic chat, classifier or image requests plus a generation-local `ProviderCallContext`, invokes wire hooks when its final payload exists, and returns a chat event stream or typed classifier/image result. Optional `supports_deferred`, `fetch_deferred`, and `cancel_deferred` seams redeem or cancel durable `DeferredHandle` background responses (such as OpenAI Responses Background Mode `POST /v1/responses` with `"background": true, "store": true`, `GET /responses/{id}`, and `POST /responses/{id}/cancel`). Unsupported operations have default errors.
- `Tool`: publishes `ToolSpec`, declares an opt-in `replay_policy() -> ToolReplay` (default `ToolReplay::Never`; `ToolReplay::Safe` on side-effect-free read/search tools and replay-journaled `codemode`), and executes validated JSON arguments with an `AbortSignal` and `ToolUpdateSink`.
- `Plugin`: registers tools/commands and participates in input, lifecycle, context, and tool hooks; its required hook-interest value is macro- or manifest-derived rather than author-maintained.
- `ProviderPlugin`: registers providers, routing overlays, and model metadata and may implement `before_provider_request` without implementing a provider.
- `PluginDriver`: owns the unified plugin set, invokes Agent and Session hooks, and retains their diagnostics.
- `ProviderPluginDriver`: validates, registers, and invokes the ordered provider plugin set for one runtime generation.
- `SessionDispatchContext`: carries Session identity and generation into a hook dispatch; capabilities come from the PluginDriver's context epoch.
- `ModelRuntime`: is the immutable, generation-local model catalog and provider resolver.
  `ModelSpec.input_limits` preserves typed optional input/resize metadata through catalog generation,
  models.json overrides and plugin serialization. Image resize policy consumes its resize profile;
  request byte/count metadata alone does not imply provider-side enforcement.
  `ModelSpec.prompt_cache` and `sampling_params_by_thinking_level` retain optional typed cache
  lifetimes and per-level JSON parameter maps for RPC/catalog consumers, including explicitly empty
  metadata objects. The models.json owner validates positive cache lifetimes and merges overrides
  per retention tier / per thinking-level parameter. This metadata does not create a cache-warming
  service or change v4 persistence. The native exact-build fingerprint requires rebuilding plugins
  for the extended ModelSpec layout.
- `TelemetryContext`: starts schema-typed spans through an injected sink; the no-op and in-memory
  sinks are adapters, not alternate event systems.
- `AbortHandle` / `AbortSignal`: provide cooperative cancellation without exposing Tokio types in public signatures.

## Context request accounting

`pi-core::ContextRequestUsage` and `ContextBudget` are presentation-neutral estimates, separate
from provider-reported usage and cumulative session billing. `pi-agent` records the most recent
semantic `ProviderRequest` after context hooks, conversion, image filtering, active-tool selection,
and namespace instructions. It estimates UTF-8 text/schema bytes at four bytes per token and uses
a fixed image allowance; provider wire formatting and tokenizer differences are not billed counts.
Categories sum to the estimated request total. Assistant output and later unsent input are excluded.

Prepared prompt factories and `before_agent_start` patches may attach `PromptContribution` source
fragments. Accounting attributes only non-overlapping occurrences in the final prompt, so replaced
or omitted text is not counted and the remaining prompt is counted once. Coding tags injected
project-context files; Skills tags each visible injected catalog entry by skill name (name,
description and location only), while shared catalog instructions and delimiters remain in System
prompt; Hermes tags its frozen visible memory blocks. Unannotated extension contributions remain
system prompt. Skill bodies read through tools are ordinary messages. The reusable runtime remains
independent of those source formats.
`ToolDiscovery::origin` distinguishes MCP schemas without tool-name or plugin-name heuristics.
Only declared schemas contribute tokens; undeclared MCP names are a separate permitted inventory.
MCP directories and namespace instructions are counted only when included in the effective prompt.
Accounting reads metadata without cloning the entire undeclared schema catalog or making requests.

Snapshots live in Agent state and are never written to Pi v4 journals. New runs, explicit model/tool
configuration, context replacement, reset, restore and generation replacement clear the old snapshot.
`Session::context_budget` adds the active session window and the model-resolved enabled
compaction reserve with saturating free-space subtraction. Missing windows remain unknown; disabled
auto-compaction reserves zero. Invalid selected-model settings leave this optional budget unavailable;
actual compaction preparation reports the settings error instead of silently using a fallback. Desktop exposes a localized expandable panel from the composer context indicator; CLI `/session`
shows the same breakdown. Both label it as the last request estimate, distinct from cumulative tokens.
This breakdown is an intentional pi-rs addition; legacy Pi's `getContextUsage` semantics, including
unknown usage immediately after compaction, and existing compaction decisions remain unchanged.

## Session context edits and actionable boundaries

`pi-core::session` owns append-only `ContextEditEntry`, `ContextEditReplacement` and typed
`ProjectedSessionEntry` values. `pi-session` validates targets against the selected ancestor path
and applies the latest content edit only in model-context projection. Original messages, usage
and unknown wire fields remain durable. Compaction snapshots have an optional `retainedEntryIds`
field so edits after compaction resolve original message identities without changing plugin
`details`. An optional `firstKeptEntryId` separately preserves the exact source cut, including
invisible metadata or an omitted recovery attempt; it is validated against the selected ancestor
path. Retain-none checkpoints may use their own ID. RPC/export prefers this explicit boundary while
older v4 snapshots retain the ordered message-match fallback. When an explicit
boundary and ordered, resolvable source IDs prove the retained range, projection also preserves its
zero-message source records for later cut decisions without changing the authoritative snapshot
messages or re-running custom projectors. Unproven/reordered hook tails keep the prior fallback.

`pi-plugin` owns `BoundaryResult`, draft and preview contracts plus ordered callback dispatch.
The session supplies preview validation and one atomic journal commit. Each native or JavaScript
handler sees prior proposals and the last valid preview; a later handler can repair invalid drafts.
A final invalid batch is rejected without partial writes. JavaScript handlers cross the adapter
individually at actionable boundaries so previews are refreshed even between callbacks in one source.
Pi wire conversion stays in the JavaScript adapter; native previews retain strongly typed entries.
The preview's entry/message vectors are shared immutable snapshots. Session owns a dispatch-local
cache for the default projection with no pending drafts, keyed by the selected leaf of the immutable
parent chain. One projection supplies entries and messages; journal appends or branch movement
invalidate reuse, while queues and continuation eligibility are read again after every handler,
including failed handlers. Draft previews and custom transforms/projectors retain their existing
rebuild behavior and callback ordering. Final draft validation still occurs against the current
journal before committing. Native ABI 34 adds these shared vectors and context batching; Pi v4 and
the JavaScript boundary-event wire fields are unchanged.

The session's composed turn controller dispatches `turn_end` after assistant/tool-result persistence,
then the previous controller's stop decision wins over extension continuation. Context replacements
are installed before the next provider request. `agent_before_settle` runs after recovery, retries,
compaction and queued continuations and may request another run. Cancellation reaches an active
boundary callback; `agent_settled` remains the final product event. All prompt entry points establish
session activity so messages queued by these hooks use the existing durable queue lifecycle.
Activity continuation preserves the last effective prompt and does not repeat `before_agent_start`;
the standalone `continue_run` API retains its per-run preparation semantics.
Retry and overflow recovery record omission edits for the failed attempt and its associated projected
tool results before waiting or summarizing, so later projection cannot restore either half of the pair.
Edits invalidate older context-usage checkpoints. Automatic compaction uses the current Pi cut-point
policy, including closed recovery-omission suffixes, rather than separately retaining all unsent input. Native ABI 25 carries these contracts. See [the session boundary guide](../crates/pi-session/README.md)
for examples and the standalone-Agent boundary.

## Agent layering

`Agent` is the stateful façade. It owns transcript state, active-run cancellation, steering/follow-up queues (serialized against concurrent async edits through an async `queue_edit_gate` across `drain_steering`, `drain_follow_up`, `replace_identified_queue`, and `clear_identified_queues`), async `ToolIntentSink` hooks, subscriptions, and low-level run idleness. It is an `Arc`-backed cloneable handle so another task can call `abort`, `steer`, or `follow_up` while a prompt is running. Continuing from an assistant tail first consumes one steering batch as the new prompt and suppresses only the loop's initial duplicate steering poll; later steering remains queued until the first response completes. Follow-up is consumed only when no steering is available.

`Session` (backed by crate-private `Generation`) owns the complete product activity in a private Activity Module: operation admission,
phase, durable run identity, pending delivery, cancellation handles, and idle notification. Its
typed `SessionLifecycle` (`LifecyclePhase::{Open, Transitioning, Closed, ShuttingDown}` in
`runtime/state.rs`, alongside `RunFlags` and `SessionConfigState`) remains independent. `prompt` accepts user text and images,
returning `PromptOutcome::Agent`, `Handled`, or `Queued`; it uses steering when a durable run is
accepting live messages. `run_messages` accepts structured messages and waits for a complete
`AgentLoopOutcome`. Both share preparation, run records, retry/compaction, settlement, and telemetry.
Text commands execute once before activity admission because a command may replace the session;
structured messages skip
text preprocessing. Admitted input preparation, provider runs, retry waits, compaction, and
`agent_before_settle` all remain busy. Finishing the durable run closes live delivery, while the
activity stays Settling through the generation's `agent_settled` callbacks and publication of
`AgentSessionEvent::AgentSettled`.

Session `is_idle()` and `wait_for_idle()` read this same activity state. Plugin delivery planning
uses the distinct `accepts_live_messages()` condition: a durable run can receive input during
`agent_before_settle` even though the low-level Agent is already idle. Replacement first blocks
new admissions, cancels the complete activity (including stage-specific and shell cancellation),
and waits for settlement. The Manager continues to own the replacement transaction. Arbitrary
dropped prompt futures are not automatically taken over by a background executor.

The private `runtime/` implementation gives orchestration and stateful rules distinct owners.
`run` owns the product run loop, while `delivery` owns plugin message admission and timing. `activity` owns durable run creation/closure, queue persistence and
acknowledgement as well as admission and cancellation; neither the orchestration nor the event
bridge can mutate its state directly. `context` owns activation and snapshot publication
for edits, retry omissions, custom messages, isolated context, compaction and tree navigation.
It uses the journal's existing projection and the Agent's existing transcript, with no second
message reducer. In-turn writes remain pending until the next turn and are reconciled after the
Agent returns; before-settle writes activate immediately. Both paths finish reconciliation before
settled callbacks. Boundary hooks only prepare and validate proposals. `lifecycle` binds and activates
sessions, `recovery` prepares interrupted journal repair, and `bridge` translates ordered Agent
observations into persistence acknowledgements and product events. These are private Modules,
not additional runtime layers or plugin lifecycles.

Managed frontend callers use `Session::observe()`; generation-pinned callers query
`Session::snapshot()` / `Session::subscribe_run()`, `catalog()`, and `history()`, or register
synchronous zero-lag observers via `Session::observe_events` / `GenerationHandle::observe_events`.
The concrete catalog and history views expose immutable queries without `Deref`, mutable owners, or
a raw runtime/log escape. Configuration, queue, navigation, compaction, and isolated-child
operations go through `Session` and its grouped borrow handles (`config()`, `queue()`,
`navigation()`, `compaction()`, `children()`); whole-session reload goes through `Session::reload()`.
Current tool selection comes from `snapshot().agent.active_tools`; `catalog().tool_specs()`
describes registered tools. Callers use `config().set_name()` and `close()` (or
`SessionManager::shutdown()`); the detached name adapter (`set_name_detached`) and manager-selected
shutdown reasons stay explicit. The Manager reuses in-memory `SessionStore` instances with its
prepared recovery plan. Adapters obtain generation-scoped plugin capabilities explicitly through
`plugin_context(scope)`. Independent `Agent`, `PiRuntime`, `SessionState`, and `SessionStore`
embeddings remain supported. This is a Rust Interface change; native plugin contracts and JS/RPC
wire formats are unchanged.

Agent and runtime configuration use prepared values. Preparation validates the whole patch,
resolves tools and provider selection, and renders any dynamic prompt before publishing changes.
A prepared runtime change retains its generation lease and configuration admission guard until
commit or drop, excluding execution, reload, and competing configuration changes. Session holds
its operation guard across `prepare -> journal batch -> infallible memory commit -> snapshot and
events`. Model changes and a necessary thinking clamp share one batch in that order; unchanged
thinking adds no record. Tool deduplication retains first-occurrence order. Validation or a
deterministic journal write failure leaves configuration, journal memory, and product events
unchanged. This uses the existing JSONL recovery protocol, not a new multi-line power-loss
atomicity guarantee.

`AgentLoop` is a stateless single-run engine over an `AgentContext` snapshot. It emits lifecycle
events, invokes a provider, delegates stream assembly and tool execution, polls steering after each
turn, polls follow-up before settlement, and returns the final context plus messages added by that
invocation. `AgentTurnControl` owns Pi's between-turn callbacks. After `turn_end`,
`should_stop_after_turn` runs before `should_continue_after_turn` and queue polling. Only when another turn will run does
`prepare_next_turn` receive that completed turn and optionally replace the run-local
context/provider/model/thinking values, before the next `turn_start`. If no steering was already
drained, the loop polls again after preparation to include messages queued during it. Settled runs
and runs stopped by `should_stop_after_turn` do not invoke preparation. During construction, an
owning product may permanently compose exactly one controller over the configured controller; the
Agent keeps that composition alive for its lifetime. Controllers that refer back to their owner use
a weak reference so session/runtime ownership cannot form a reference cycle. These replacements
never mutate the reusable Agent configuration. `FnTurnControl` is the closure Adapter for this
single Interface; it hides async future boxing rather than introducing a second callback lifecycle.
Turn callbacks receive `Arc`-backed immutable snapshots, while the live
loop mutates its context and per-run transcript with copy-on-write. The normal sequential callback
path therefore shares the same snapshot without cloning the transcript; retaining a snapshot
beyond its callback is safe but may make a later mutation clone the retained data.

`AgentOptions` and `AgentLoopConfig` expose `TransformContext`, `ConvertToLlm`, and `StreamFn`
closure adapters. Every provider request applies the generation's ordered `context` plugin hooks,
then the optional run-local context transform, then message conversion, then image filtering.
Transform and conversion operate on owned message snapshots without rewriting the transcript;
conversion is awaited exactly once per request, including tool continuations. As in Pi's base
Agent, the default converter retains only user, assistant and tool-result messages. Custom messages
remain in agent state and events but are omitted from provider input unless a caller supplies a
converter. Conversion can be configured between runs through `AgentConfigurationPatch` and is
captured once for each run.

Session History owns the pure session-to-context projection. Session Runtime installs the
Agent-specific runtime-message converter during creation, open and reuse when the caller has not supplied one. It maps typed custom messages to
user content at the provider boundary, while session context construction handles summaries, bash
output and unknown wire roles. Explicit caller converters take precedence. Ephemeral agents inherit
the parent's converter so inherited session context has the same provider meaning. Configuration
and runtime-generation changes preserve the converter without changing stored messages.

An explicit `stream_fn` overrides `AgentLoopServices::default_stream_fn`. The loop resolves this
fallback once per run. `AgentRuntime` supplies a registry-backed default and can be built with a
different default stream callback. The default moves with its immutable runtime generation and
survives system-prompt configuration. This is the scoped Rust equivalent of Pi's configured
fallback; there is no mutable process-global stream registry. The callback receives the same
request and generation-bound `ProviderCallContext` as a registered provider, and can return either
a provider event stream or `AssistantResponse::Complete` for a terminal response without deltas.
Complete responses preserve assistant metadata, usage, tool calls, and message-end hook processing,
and emit only `message_start` and `message_end` for the assistant message.

Each assistant stream owns one mutable assembler state behind a read-only `AssistantStream` view.
`message_update` carries that constant-size shared handle and exactly one `StreamEvent`; the Agent
reducer, ordered native hooks, and listeners therefore do not clone cumulative content. Consumers
that require a full message call `snapshot()` explicitly, while `message_end` and `turn_end` share
the completed immutable assistant message.

The Agent loop cooperatively polls the provider while delivering a start/update event, keeping at
most 32 parsed deltas pending in FIFO order, in addition to the event being delivered. This is a
delta-count bound, not a byte bound. Response metadata becomes visible when parsed, so a queued
update can expose usage already received while delivery awaited a hook or frontend. Content is
merged by the single assembler at delivery, preserving the first snapshot plus incremental-delta
contract used by the JS bridge. Queued Done/error events do not finalize that content early.
An update does not wait for unavailable future usage. The start message is
captured before this progress begins. A stalled sink bounds further source polling; cancellation
stops reading, drains accepted updates before closing partial blocks, and preserves one terminal
lifecycle. The stream stays owned by the run future, so dropping or finishing the run retires it
without an independent task. This matches Pi's live partial-response observation while retaining a
bounded Rust delivery queue.

These hook fields were introduced in native ABI 7;
ABI 21 adds bounded recent-turn inheritance to isolated-session forks. ABI 20 adds persistent
isolated-session turns, messages and follow-ups. ABI 19 adds typed fork
points for deferred isolated-session forks. ABI 18 adds aggregate managed-isolated-session usage
outcomes. ABI 17 adds fresh/fork isolated-context initialization. ABI 16 adds detached usage
attribution and ephemeral usage/call outcomes. ABI 8 adds UI
confirmation, ABI 9 adds isolated-session control, ABI 10 adds isolated-session
initial runtime selection, ABI 11 adds direct tool-free completion, ABI 12 adds ephemeral tool loops,
ABI 13 adds inherited prompt/history, guarded dispatch and invocation observations, and ABI 14 adds
detached compaction, execution origin and typed run-local state. Older native artifacts are rejected
before constructor resolution.

`AgentStateSnapshot.messages` shares an `Arc<Vec<Message>>` through the Agent-to-Session bridge and
the product EventHub. The Agent remains the only transcript reducer. Stream chunks update the
stream handle and revision without copying historical messages; append and message-end hook
replacement use copy-on-write, while reset and context replacement install a new history. Holding
an old snapshot therefore preserves its completed history, with copying paid at mutation points.
AgentContext, provider input, and run outcomes retain their owning contracts through explicit
conversion. Initial subscription and lag recovery retain the revision protocol; navigation and
compaction refresh the public context snapshot as well as the underlying Agent. The
`pi-bench/session_stream` workload measures this bridge at 64/1,024/4,096 history messages and
16/256 deltas; pointer-sharing regressions establish the absence of per-chunk history copying.

Cancellation and exceptional termination close the same terminal lifecycle shape as Pi. A
cancellation that races with turn entry first commits the prompt and already-drained steering,
then emits an aborted assistant `message_start`/`message_end`, `turn_end`, and `agent_end`.
Before a provider request has begun, this local response uses the current turn's model catalog
API, provider/model identity, requested thinking level and real response-settlement timing; it
must not copy a previous assistant's metadata or start a provider solely to obtain it. An unknown
catalog API stays unknown. This early-abort path is distinct from cancellation while waiting for
response headers and from interruption of a partially observed stream. Errors escaping the loop
trigger the error assistant sequence on a best-effort basis while the Rust API still returns the
originating `Err`; recovery emission continues past listener failures so state reducers can observe
as much of the terminal sequence as possible.

Provider streaming starts a typed `pi.ai.request` span and records normalized response metadata,
usage, chunk count, first-chunk latency, error status, and terminal reason. The shared Session
submission flow owns the outer `pi.harness.run` span for all three input entry points.
`pi-telemetry` also exposes the complete exact harness span vocabulary
for compaction, navigation, checkpoints, turns, steps, tools, hooks, sleeps, event handlers, and
session writes so new orchestration can remain compile-time constrained instead of emitting
unstructured maps.

`StreamAssembler` is the sole owner of provider-stream assembly:

```text
StreamEvent -> shared live stream state -> final AssistantMessage
```

It validates Start/Delta/End/Done transitions, preserves content-index order, and parses tool argument JSON only after the tool-call block ends. Separate response/content metadata events preserve resolved response model and ID, diagnostics, deferred handles, raw stop reason, `end_turn`, redacted-thinking markers, and tool namespaces as providers discover them. Stream errors and aborts finalize the accumulated partial blocks and observed metadata instead of replacing them with an empty assistant message.

As in Pi, `Done` finalizes usage and stop reason without emitting a `message_update`; consumers
observe terminal metadata through `message_end`. Content events continue to emit stream updates.

`ToolScheduler` selects sequential execution when requested globally or when any resolved call is
declared sequential. Its two observable schedules are:

1. **Sequential:** each call completes `start -> prepare/validate -> tool_call -> execute -> tool_result -> end -> result message` before the next call starts. Cancellation after a result leaves later calls unstarted.
2. **Parallel:** start and preparation remain source ordered, ready executions are bounded by `max_parallel_tools`, end events use completion order, and result messages use assistant source order.

Unknown, invalid, blocked, and truncated tool calls produce error tool-result messages rather than disappearing from provider history. Final result messages preserve non-empty `added_tool_names`; tool-call and tool-result hooks share one immutable `AgentContext` batch snapshot.

Scheduler-owned missing-tool, argument, blocked, thrown and cancellation errors carry an explicit
empty `details` object, matching Pi's error-result constructor. This is not a default on the
reusable `ToolResult` type: results returned by tools retain their absent, explicit null or empty
object details, including tool-returned errors whose text happens to say `Operation aborted`.
The same result reaches the tool-end event and the committed tool-result message.

`ToolScheduler` measures rounded execution-only `duration_ms` after preparation and before result
hooks / post-settlement update draining. Actual success and execution failure carry the same
optional value in tool-end events, plugin callbacks and tool-result messages. Immediate preparation,
unknown-tool, blocked and pre-aborted results omit it rather than inventing zero. Replay accepts
older messages without the optional field; synthesized repair results remain untimed. This is
additive message metadata, not a v4 mutation/schema change. Native plugins must rebuild against the
extended value layout under the existing exact-build fingerprint.

## Session persistence and restore

Session History preserves the existing Rust v4 storage contract. The current local behavior oracle, `legacy/pi/packages/coding-agent/src/core/session-manager.ts`,
is a reference for current product capabilities and semantics. Native pi-rs persistence and import
accept only the Rust v4 session format. A Rust v4 JSONL file starts with its versioned header and is followed by four
mutation kinds: tree entries, lane records, lane pointers, and global facts. Every
mutation consumes one shared, consecutive `seq`. Entry and record IDs share one namespace.
New sessions preserve their initial tool selection in the optional header metadata
`pi-rs.initialToolSelection` (`schemaVersion: 1`, `activeToolNames: string[]`). An explicit empty
array grants/selects no tools; an absent field keeps the existing v4 interpretation. Initialization
appends only model and thinking selections, matching Pi's visible initial tree. Later actual
`ActiveToolsChange` entries remain durable and override this baseline on their branch. Context,
transcript and recovery projections apply the same fallback. Branch and tree forks carry the
baseline with the copied history, including when supplied a fresh destination header. Malformed
metadata fails validation; reading older logs does not rewrite them. This uses v4's existing header
metadata extension and leaves mutation sequencing and lazy materialization unchanged.
Top-level entry and lane-record timestamps serialize as Pi-compatible ISO 8601 strings. The decoder
also accepts the millisecond-number representation emitted by earlier pi-rs v4 builds; nested agent
message timestamps keep their millisecond wire shape.

Parent-session ancestry is represented only by `parentSessionId`. The optional
`legacyParentSessionPath` header field has been removed; older v4 files remain readable because
unknown header fields are ignored, and new headers never serialize it. Pi-compatible new-session
APIs still accept a parent file path, but the manager resolves it to an active session's ID (including
an unsaved session) or reads the saved v4 parent without modifying its file before generation
preparation. An unreadable or invalid parent fails the replacement. `SessionOptions` carries
only `parent_session_id`. Pi v3 JSON/JS header projections omit the path-based `parentSession`
property. This is a deliberate Rust storage/API divergence from the upstream v3 path representation;
ordinary forks continue to record their source session ID.

Compaction and branch-summary entries retain optional `fromHook` provenance. A compaction may
also hold a validated, lossless `SystemMessageSnapshot`: its complete system message, including
section and tool-declaration extensions, projects before the summary and retained tail. Old v4
entries without either field keep their prior interpretation. New append operations bind the
snapshot's timestamp to the authoritative checkpoint entry timestamp; replay never rewrites old
records. Retained-message provenance accounts for both leading snapshot and summary, so later
context edits still target the original retained entries.
Session Runtime captures `estimatedTokensAfter` from the committed context before completion hooks.
`compact_with_result` returns that estimate together with its exact committed record; JSON/RPC does
not search for a later "latest compaction" or recompute from subsequent mutable context. Estimates
use the Pi UTF-16 character heuristic, including system sections and serialized tool declarations.
These additions keep the v4 mutation sequence/schema version and lazy persistence unchanged.

Entries form an immutable parent-linked tree. Named lanes are durable pointers into that tree and
remain available after moving away from their prior leaves. Lane records hold operation starts and
finishes, abort requests, step/tool attempts, queues, deferred writes, and attributed usage. Global
latest-value facts hold the session name and entry labels. Statistics are reconstructed from message
entries and the signed usage ledger across all lanes.

Product-facing billed totals deliberately aggregate every usage-bearing tree entry, including
assistant messages, metered tool results, compactions, and branch summaries. The scope is the whole
session tree rather than only the selected branch, so resume and navigation do not erase work that
was already billed. The signed v4 usage ledger remains the storage-level statistics contract for
operation-attributed usage and adjustments.

`SessionState` (`pi-session-core`) owns pure, synchronous, zero-I/O v4 state, two-phase
`validate` → `ValidatedBatch` → `apply` mutation semantics, and branch/tree fork mutation builders.
`SessionStore` (`pi-session`) wraps `SessionState` with an optional async `Box<dyn SessionJournal>`
to provide cancel-safe, write-ahead commits and non-blocking `RwLock` reads. `SessionJournal` and
`SessionRepository` (`pi-session-core`) define the async storage port implemented by
`InMemorySessionRepository` (zero-disk) and `pi-session-jsonl::{JsonlJournal, JsonlSessionRepo}`
(local `.jsonl` files via `tokio::task::spawn_blocking`). A branch fork copies only the selected
message path and applicable facts; a tree fork copies all entries, lanes, and applicable facts.
Neither copies operation records.

Fork publication builds and validates its destination state once, encodes the same v4 mutations
through a 64 KiB `BufWriter`, explicitly flushes and `sync_all`s the temporary file, closes it and
renames it before returning a store backed by that validated state. It does not reread or replay the
new file. Selected replay-backed messages retain only their own raw message bytes, so a short fork
does not keep the parent's complete JSONL buffer alive; unknown wire extensions remain intact.
Failures before publication remove the temporary file and leave the parent usable.

Persisted mutations decode directly from each JSONL byte slice into the strongly typed v4 mutation
union, then pass through the same sequence, timestamp, payload, and state validation. Fields where
Serde would otherwise collapse an omitted value and explicit `null` retain Pi's stricter shape
rules through typed required-nullable adapters or a narrow fallback check. Complete schema-invalid
tails remain errors and only a syntactically torn final append is repairable. Replayed standard
messages parse their retained open fields into independent `Arc<RawValue>` allocations. Nested
unknown wire fields survive replay through those raw fields, and document/context snapshots clone
the shared message and raw-value handles. Serialization writes the typed envelope and embeds each
retained raw field directly. Canonical UTC entry timestamps use an
allocation-free parser while non-canonical RFC3339 offsets and legacy numeric timestamps retain the
compatibility fallback. Journals above both a mutation-count and byte-size threshold decode
independent lines in bounded worker chunks, then validate and apply those results strictly in source
order. Small sessions stay serial, and large-session errors, sequence checks, and torn-tail repair
therefore keep the same first-line-wins semantics. Canonical mutation prefixes also route
common non-entry lane records (`operation_started`, `operation_finished`, `step_attempt`,
`tool_started`, `abort_requested`, `queue_cancelled`) through a single-pass zero-`RawValue` fast
path (falling back to the generic decoder for uncommon record kinds or unknown/duplicate fields)
and size replay indexes by observed entry and record counts; alternate valid JSON ordering keeps
the compatibility decoder and balanced capacity fallback.

Live journal commits in `SessionStore` use a cancel-safe prepare/validate/persist/apply boundary.
Under the async writer mutex, `SessionState::validate` reads current state under a brief `RwLock`
read guard (plus a transaction-local overlay of new IDs and lane tips, without cloning the
materialized session) and returns a `ValidatedBatch`, then drops the read guard before async I/O.
Write-ahead persistence (`SessionJournal::materialize` or `append`) runs inside a spawned task on
the store's Tokio executor, so dropping the caller's future mid-`.await` still finishes applying any
acknowledged write to memory without disk/memory drift; a rejected or failed write leaves in-memory
state unchanged and retryable. After durable persistence succeeds, `SessionState::apply` commits
the validated batch in place under a brief write guard through an infallible path, while synchronous
readers never wait on journal I/O. The read model also retains open-operation indexes by lane, so
admission and recovery queries scale with currently open operations rather than rescanning the
complete record history. These are internal persistence details and do not change the existing v4
wire shape.

In `pi-session-jsonl`, `JsonlJournal` owns one lazy `JournalWriter` behind a mutex and executes all
blocking filesystem I/O inside `tokio::task::spawn_blocking`. On Unix, `create` and first
materialization retain their append descriptor; read-only open does not acquire write access, and
the first later commit opens it once. `SessionStore` clones and generation reloads share that same
`JsonlJournal`, and the last owner drops the descriptor. Non-Unix builds keep reopening on each
append until an equivalent inexpensive file-identity check is available there.
Each commit writes the encoded batch to the OS file descriptor before applying live mutations and
calls `sync_data` according to `(SyncPolicy, CommitDurability)`: `SyncPolicy::Strict` (the default
for low-level `JsonlJournal` / `JsonlSessionRepo`) calls
`sync_data` on every append, while `SyncPolicy::Boundary` (the default for both interactive
`pi-coding` / `pi-cli` sessions and `pi-daemon` hosts, which explicitly call `SessionStore::sync`
on idle session eviction and graceful shutdown) writes `CommitDurability::Buffered` records
(`OperationStarted`, `User`, `StepAttempt`, dynamic `System` updates, and `ToolReplay::Safe` tool
start/result records) directly into the OS page cache — surviving process crashes (`panic`, `OOM`,
`SIGKILL`) — and flushes them to physical storage on the next `CommitDurability::Durable` boundary
(`Assistant`, side-effecting `ToolStarted`/`ToolResult`, `OperationFinished`, initial `materialize`,
or graceful `Session::close` via `SessionStore::sync`). Concurrent top-level tool batches in
`pi-agent::ToolScheduler` also batch their initial launch wave (capped at `max_parallel_tools`) into
one `ToolIntentSink::record_tool_batch_started` commit, and batch parallel side-effecting
`ToolResult` completions so only the final non-safe result in a wave triggers `Durable` (`fdatasync`),
giving at most one journal write/sync per parallel launch and completion wave instead of one per tool.
Path metadata is checked before the write and against descriptor metadata after the write/sync:
identity, length, modification time, permissions and Unix ownership must remain consistent. These
checks reject replaced, truncated or ordinarily edited files; they are not a cross-process lock.
Unix ctime is excluded because restoring an unchanged file to its original path can change ctime.
Any write/sync/check failure discards the writer without retrying a possibly partial batch or
advancing live state. Changed contents require reopening and replay; restoring an unchanged original
file after a path/access failure permits the next operation to reacquire the writer.

`clear_queue` is one runtime persistence cut point: it collects ordered cancellation records for
recovered and active queued input, then commits them through History's internal lane-record batch
Interface. Payloads, lanes, shared IDs, sequence and operation admission rules are checked before
the single write/sync. Runtime and Agent queues clear and one product update is published only after
success. The wire format remains multiple ordinary v4 records; a failed or interrupted write can
leave a valid prefix, which recovery applies individually. This is not a filesystem transaction.
Run start, message ends, tool/results and run finish keep their existing separate durable cut points.

Native queue snapshots additionally expose `QueuedMessageSnapshot { entry_id, kind, text }`;
Pi-compatible JSON continues exposing only `steering` and `followUp`. IDs identify input even
when two items have identical text and timestamps. `Session::queue().cancel` and `Session::queue().move_item` belong to Session activity. Live Agent
queues retain these IDs and serialize `replace_identified_queue` / `clear_identified_queues`
against `drain_steering` / `drain_follow_up` through `pi-agent`'s async `queue_edit_gate` across
async `SessionStore` commits; a stale/consumed identity rejects the edit before persistence. Clear
uses the same exclusion for both live queues. No frontend clears and reconstructs queues itself.
Internal park/bind operations publish full native snapshots with transient
`QueueUpdateOrigin::Retimed`, preserving new editable identities. RPC omits a wire frame for this
scheduling-only operation while still acknowledging the observer/writer fence. Explicit enqueue,
edit, consumption and even empty clear use `Mutation`; classification follows the owning operation,
never equality or deduplication of user text. Neither origin is persisted in v4 records.
Consumption removes the item from the live queue before publishing its user `message_start`.
The provisional identity remains pending until the hook-patched `message_end` is durably committed;
there is no second consumption event then. If delivery fails before commit, parking restores the
item visibly with `Mutation`, not `Retimed`. Recovery still uses the existing durable records and
conservatively restores uncommitted delivery as `NextRun`.

Ordering edits use one validated batch of existing v4 `QueueCancelled`/`QueueEnqueued` records,
with new provisioned IDs for the reordered group. They retain the ordinary record-prefix recovery
rule described above rather than claiming filesystem atomicity. A successful edit changes the
Agent queue and publishes the native snapshot only after synchronization; preflight/write failure
publishes no success event. Resumed inputs report native delivery `NextRun`, while legacy text
queue projections retain their established shape.

`queue_next_run` preprocesses input once with the queued follow-up input-hook contract, then
durably parks it without injecting it into the active agent loop. `run_next_queued` explicitly
admits the first parked item under the session operation gate, retaining its provisioned identity
through `message_end`. Preparing a run reuses the stored processed content and images. Open,
resume and reload never call it. Live follow-up input continues to use the agent's automatic
continuation. Per-item queue editing and explicit
next-run controls are deliberate native product additions to Pi's steer/follow-up/clear controls.

Materialized session documents are revision-scoped immutable read views. The first document read
after a successful mutation projects the current journal state; all later readers of the same
revision share that `Arc<SessionDocument>`. The store keeps one cached view, which can lag behind
the append-only journal until another document read. If no strong or weak readers retain that
view, the next read extends its entries, records, and log from the new suffix and refreshes current
metadata. Otherwise it materializes a new document, leaving every retained snapshot unchanged.
Writers neither copy nor refresh the document. The cached view lives until replacement or store
drop, so a read followed by writes can retain one previous revision's document in memory.
This is an internal Rust read-cache optimization; v4 persistence, mutation validation, and Pi's
append-only tree behavior are unchanged. The owning `SessionStore::load` / `SessionStore::document` API remains for callers that require an independently owned document; runtime and plugin
read paths should use the shared view so repeated context, usage, and branch queries do not clone
the full session.

Hot branch and provider-context reads are query-first: they walk the selected parent chain through
the journal state's entry index and project only that branch. They do not materialize the complete
document, record ledger, facts, or mutation log. Default context projection can borrow indexed
records while holding the state read boundary; extension transforms and projectors receive an
owned branch after the lock is released so plugin callbacks cannot re-enter a held journal mutex.
Full shared documents remain the explicit seam for tree snapshots, export, and other operations
that genuinely consume multiple read-model collections. Startup recovery first queries the
open-operation index and the record ledger. A settled session restores queue state and closes no
operations without projecting a document; only an actually interrupted operation materializes the
full tree/record view required by the reducer.

Interrupted v4 operations use two-phase opt-in safe replay rather than eager mutation on open:
- **Phase 1 (zero-I/O open):** `SessionManager::open_session` / `Session::open_standalone` / `Session::open_store` performs zero provider requests, zero
  tool executions, and zero journal writes for an interrupted operation. Instead, it exposes an
  immutable `PendingSessionRecovery` view (`ModelStep`, `DeferredPoll`, `ToolBatch`, `Compaction`,
  or `BranchSummary`) across native `Session`, TUI pending-recovery banners, and RPC
  `get_state.pendingRecovery` (omitted when `None` for v3 wire conformance). `/reload` and `/quit`
  preserve that pending state untouched.
- **Abandon gate:** `abandon_interrupted()`—also invoked automatically before mutating session
  operations (`prompt`, `deliver_message`, `run_next_queued`, `compact`, `checkout`,
  `branch_with_summary`, `summarize_branch_and_checkout`, `fork`)—flushes accepted deferred writes,
  persists interrupted error `ToolResult` entries for unresolved tool calls so no dangling
  `toolCall` ever enters provider projections, absorbs uncommitted user inputs back into editable
  queues, performs a best-effort 3-second remote `Provider::cancel_deferred` when an orphaned
  `DeferredHandle` is present, and appends `OperationFinished { outcome: Aborted }`.
- **Phase 2 (`resume_interrupted`):** Opted into explicitly via CLI `--continue --resume-run`, TUI
  `/continue`, RPC `resume_interrupted`, or `pi-daemon` `recovered_from_crash` continuation. Live
  runs record pre-provisioned `StepAttempt` and `ToolStarted` (via async `ToolIntentSink`) records before
  provider/tool dispatch. On resume, already-persisted `ToolResult` entries are reused verbatim;
  unresolved tool calls re-execute only when both `ToolStarted.replay` and the current generation's
  `Tool::replay_policy()` are `ToolReplay::Safe` (re-checking current `tool_call` hooks strictly for
  block/terminate policy while executing frozen `effective_args`), whereas `ToolReplay::Never`
  in-flight tools never re-execute and receive an explicit interrupted error `ToolResult` before the
  loop advances. `StopReason::Deferred` placeholders carry zero usage and redeem the persisted
  `DeferredHandle` via `Provider::fetch_deferred` with clamped `[500ms, 30_000ms]` backoff,
  `expires_at` fast-fail, transient poll retry without duplicate `POST` creation, abort cancellation,
  and single-charge terminal `Usage`. Consecutive crash-resume attempts record zero-usage
  `UsageAttribution::Adjustment` markers (`pi-rs.recoveryAttempt`) and trip a `CircuitBroken`
  breaker at `restart_limit` (default 5) if progress does not advance.
- **Settled manual-stop continuation (`continue_stopped`):** When a run is gracefully stopped by
  the user (`Esc` / `abort`, settling with `OperationFinished { outcome: Aborted }` and a trailing
  `StopReason::Aborted` assistant message) or halts on a `StopReason::Error` response without
  leaving an open crash record, `/continue`, `--continue --resume-run`, and RPC `resume_interrupted`
  fall through to `Session::continue_stopped()`, which omits trailing `Aborted`/`Error`
  assistant entries via durable `ContextEdit` records and invokes `Agent::continue_run()` from the
  preserved prompt or aborted `ToolResult` tail without blindly re-executing aborted tools.
Newest-first branch queries traverse ancestors lazily and stop at the requested limit or bound.
Cycle/missing-node checks still cover every visited ancestor. Filters may require a longer scan;
oldest-first queries and complete context projection still traverse the full selected path.

For ordinary new CLI sessions without a path or directory override, startup uses
`JsonlSessionRepo::allocate_new(cwd)` to select the Pi-compatible project directory and a
`<timestamp>_<id>.jsonl` filename. The CLI passes the allocated ID and path together. Allocation
is read-only; the directory and file are created only when the session first persists. Existing
flat files remain discoverable by `/resume`, which filters by the session header's `cwd`.

`JsonlSessionRepo::resolve_exact_id` owns the CLI's project-scoped session identity lookup and uses
the same directory/filename layout. Resolution is read-only: an existing ID yields its metadata, while a
missing ID yields a timestamped `..._<id>.jsonl` target without creating a directory. The chosen ID
then enters `SessionManager::create_session` through `CreateSessionOptions::session_id`;
its internal runtime target injects the ID into the new session header after generation preparation.
The product factory never sees the
storage target, keeping the adapter thin and deferred persistence intact.
`allocate_new(cwd)` separately generates a fresh UUID v7 and a `NewSessionTarget { id, cwd, path }`
without enumerating history or writing files. `Pi::create_project_session` uses that allocation
Interface, while explicit user IDs retain header-verified lookup, including renamed files and
duplicate-ID selection by newest modification time. Exact-ID lookup checks canonical
`_<id>.jsonl` / `<id>.jsonl` filenames first (verifying `header.id == id` and applying identical
newest-mtime tie-breaking) and falls back to full header scanning when no canonical filename
matches. Fallback scans keep only matching candidates and read their modification metadata;
directories with at least 64 JSONL candidates use up to 12 available CPU workers for header reads,
merging results in directory order to preserve stable timestamp ties. Small directories remain
serial, and no persistent index or cache-invalidation policy is introduced.

`SessionDocument::context()` derives model, thinking level, and active tools from the entire selected
path. Its default transform starts at the latest compaction; that compaction contributes its summary
and persisted `retainedTail`, followed by later entries. Deferred assistant handles are omitted.
Callers may apply additional entry transforms and register projectors keyed by `customType`. Because
Pi's agent-level message union is extensible, `SessionContext` preserves both standard and custom
roles losslessly, including unknown wire fields. `provider_messages()` applies the same projection as
Pi's `convertToLlm`, including branch/compaction wrappers and bash/custom messages.
The common default projection walks borrowed branch records and materializes only its output
messages. Custom transforms/projectors retain the owned-entry path required by their public
contract; this keeps plugin semantics unchanged while avoiding repeated full-record copies for the
ordinary resume path.
Interactive bash execution keeps the last 2,000 lines or 50KB in the session message. When that
tail is truncated, `pi-shell` streams the complete combined output to a temporary file and persists
its `fullOutputPath`, so restored context and NDJSON frontends can expose the same continuation
handle without placing the complete output in provider context.

Programmatic secret-bearing helpers use the separate `pi-shell::capture` primitive, not interactive
shell output capture. `ShellCaptureRequest` requires a timeout, abort signal and independent stdout /
stderr byte caps. It keeps raw streams separate, creates no output files, emits no transcript/log
chunks and returns exit status, stop reason and per-stream truncation structurally. Its Debug view
shows lengths only. Timeout, cancellation, overflow, I/O failure and dropped futures reuse the existing
process-tree guard; a descendant holding inherited pipes is still bounded after its parent exits.
The caller owns UTF-8 decoding, trimming and domain-specific error policy. This public, domain-neutral
seam does not alter ordinary shell-tool persistence or shell lifecycle contracts.

`validate_record_log()` and `reduce_lane_state()` mirror the newest Harness recovery reducer. They
reject contradictory operation, attempt, queue, tool, provisioned-entry, and deferred-handle logs,
then reconstruct pending input, deferred writes, unfinished steps, tool batches, effective
configuration, structural targets, overflow state, and terminal-failure provenance without mutating
storage. Opening a product session feeds the main lane through that reducer before restoring the
runtime. Accepted but unapplied deferred writes are committed, an initial user message that never
reached `message_end` and undelivered run queues become durable `next_run` items, and the interrupted
operation is closed as aborted. This reconciliation is idempotent across repeated opens.

Opening a session never performs provider I/O or blindly re-executes a tool. The current TypeScript
Harness scaffold rejects every recorded-session restore, while pi-rs deliberately provides the
stronger fail-closed reconciliation above. Automatic replay would be unsafe for a tool whose
external side effect completed before its result was persisted; a future opt-in replay adapter must
therefore require both a provider deferred-redemption capability and an explicit safe tool replay
policy rather than weakening open semantics.

JSONL loading repairs only a syntactically torn final append, using a sibling temporary file and
atomic rename. A complete schema-invalid final line and every malformed middle line are hard errors.
A valid final line missing its newline receives the newline before further appends.

New persistent sessions use a deferred `SessionStore` backed by an unmaterialized `SessionJournal`:
the header and validated mutations accumulate in pure `SessionState` until the first user or
assistant `message_end` (`SessionState::has_conversation` / `ValidatedBatch::contains_conversation`),
when `SessionStore` passes the header and complete backlog to `journal.materialize(&header, &backlog)`.
Startup followed by quit, interruption before that event, and shell-only use therefore leave no
empty session in the resume list. Existing/opened logs remain immediately durable, and an unsaved
log cannot be forked. Whole-session reload reuses the in-memory `SessionStore` so reloading plugins
and resources does not accidentally create or discard an unsaved session.
The same shared `SessionStore` is reused for already-materialized sessions: candidate preparation and
old-plugin shutdown must share one mutation sequence. Final shutdown checkpoints and usage records
therefore remain visible to the next generation instead of being overwritten by an independently
opened journal with an older sequence. Resuming the already-active storage key, including a
canonical path alias, follows the same ownership rule.
The CLI also retains the fully validated `SessionStore` used to recover the persisted cwd and hands
that handle to `SessionManager` (via `SessionSource::Store`); generation construction does not replay
the same JSONL file a second time. Settled sessions keep recovery query-first: the header is read directly, queue and
operation state come from indexed entries plus the record ledger, and runtime context walks only
the active branch. Interrupted-operation reduction may materialize a revision-scoped document, but
subsequent repairs advance the journal revision and context restoration still reads current indexed
state.

Command and input-hook transformations preserve two text views. The effective text remains the
standard user-message content used by Agent, provider projection, replay, and recovery. When it
differs, the submitted product-facing text is stored in the user message's namespaced
`piRs.displayText` extension and projected into product events, transcript history, and queue
snapshots. Pi v4 readers that ignore unknown fields continue to see the effective message, while
pi-rs resume and queue recovery do not expose private expanded prompts. Frontends do not parse or
reverse plugin-specific prompt formats; messages written before this metadata existed display their
persisted content as-is.

A prepared text submission fixes its user-message timestamp after input preprocessing. Session
admission persists `PreparedRuntimePrompt::user_message()` and the Agent receives that same prepared
value, even when durable run-start I/O delays execution. This removes independent Session/Agent
clock reads that could make otherwise identical live and recovered messages differ by a millisecond.
Text and image inputs retain the same rule without adding a journal mutation.

`before_agent_start` custom messages remain agent-level messages through lifecycle dispatch and
runtime state. For a normal prompt the submitted user message is emitted first, followed by custom
messages accumulated in hook registration order. The session Adapter persists them as Pi v4
`custom_message` entries, retaining `customType`, string-or-block content, `display`, and `details`;
only the provider-request seam projects them to ordinary user messages. Resuming a session restores
the custom role before the same request-time projection, so extension context and lifecycle events
do not silently turn injected messages into user submissions.

A role-preserving `message_end` replacement is the completed message for both live state and Pi v4
persistence. If the replaced message was provisioned before the run, the session journal records a
same-ID deferred-target correction before appending it. Recovery validation resolves that latest
target, so resume reconstructs the transformed user, assistant, or tool-result message rather than
the pre-hook value while ordinary display-text metadata remains intact.

`Session::ephemeral`, `Session::create_standalone`, `Session::open_standalone`, and
`Session::open_store` adapt the v4 tree to `PiRuntime` and return activated `Session` handles.
Configuration changes are v4 entries and completed
messages are persisted on `message_end`; generation-local prompts and resource diagnostics are not
duplicated into session storage. Opening restores data state only; executable plugins and resources
always come from the supplied runtime. Checkout, branch summaries, and compaction rebuild runtime
context immediately.
Preparation and `PreparedGeneration` are crate-private. `SessionManager` binds capabilities during
preparation and activates the new generation after old-generation shutdown. Generation factories
provide plugin context bindings through `PreparedSessionGeneration::bind_plugin_context(Arc<PiPluginContext>)`
and read-only observer bindings through `PreparedSessionGeneration::bind_generation(FnOnce(GenerationHandle))`;
callers do not activate generations directly.

The internal `pi-session` compaction Module separates computation from its two Adapters.
`runtime/compaction/algorithm.rs` owns deterministic token estimates, cuts over already-projected
entries, normalized-message formatting, summary prompts, validation, and the existing policy and
completer contracts. Its production code depends on core values rather than Session History or
`PiRuntime`. `session_adapter.rs` projects history once, establishes source-aware usage, delegates
cut computation, and enriches the completed preparation through the selected policy. It also
normalizes each summary message through the existing history converter and sequences normal or
split-turn summaries through the injected completer. Normalization does not use provider-context
repair, so serialization never synthesizes missing tool results. `runtime_adapter.rs` binds the
completer to `PiRuntime` and converts requests and responses. Crate-private `Generation` retains model pinning,
retry progress, cancellation, hooks, checkpoint persistence, and context activation. The crate-root
Interface, Coding policy, branch-summary reuse, and separate ephemeral retention policy are unchanged.

Session compaction follows current Pi preparation while preserving Rust's durable `retainedTail`
and source-entry provenance. Cuts operate on projected entries, not a flattened role list: user,
custom, bash and branch-summary messages start turns; results never start retained tool turns;
branch-summary adjacency and closed recovery-omission suffixes participate in cuts. Oversized turns
receive a separate prefix summary and previous summaries update incrementally. Preparation estimates
use provider usage plus trailing heuristics; edits and compactions invalidate usage by projected
source identity, not by arbitrary ordering of message timestamps. Heuristic fallback counts only the
effective system prompt. Product usage remains unknown until a new applicable assistant checkpoint.

`Session::compaction().compact` aborts and awaits an active run before manual compaction. Automatic compaction
runs before/after requests and between a completed tool result and the next request in the same run.
Text input interception and resource expansion precede the pre-prompt check, so handled input does
not compact or edit the previous turn. The prepared input keeps its generation lease through both.
The session composes this policy over any existing `AgentTurnControl`; successful in-run compaction
persists its checkpoint and replaces the run-local context, then reconciles Agent state after the run.
Summary failures are best effort; invalid token settings and failed recovery-omission writes are not.
Automatic checks use a valid final assistant's measured usage directly, falling back to estimation
for errors or zero usage and to edit-aware projection when needed. Stale pre-compaction messages do
not retrigger checks. Aborted runs and terminating tool results do not start post-run compaction.
Cancellation is registered before `compaction_start`, remains active through hooks, and is checked
again before persistence. Cancelling a summary does not erase queued input or already durable edits.

Overflow classification follows current Pi's provider patterns, including HTTP 413, provider-specific
bodyless errors, non-overflow exclusions, successful input overflow, and zero-output near-window
length stops. Explicit provider error-text classification (`ProviderErrorClass::{ContextOverflow,
Transient, Other}`) is owned by `Provider::classify_error` (defaulting to Pi's provider-neutral
tables in `pi-plugin`, with vendor overrides such as Cerebras's bodyless 400/413 rule in the
owning provider plugin and wrapper delegation across credential/gateway/routing overlays); Rust's
typed provider-error wrapper is removed before matching anchored error text. Window-based implicit
overflow (`usage > context_window` and zero-output near-window length stops) and recovery policy
remain in Session.
An early length stop below the selected model's original output limit can recover independently of
the context threshold. Only the selected model's applicable response can trigger recovery. Failed
attempts and associated tool results are durably omitted with ordinary v4 `context_edit` entries
before summarization; raw history remains intact even if a summary fails or is cancelled. Recovery
makes at most one compact-and-retry attempt and publishes a terminal recovery failure on repetition.
The budget resets on a delivered user message (including queued input) or an assistant response
ending with neither error nor length, not merely when an outer activity or pre-prompt check starts.
A successful overflow response is compacted without retrying it. Pre-prompt recovery also never
continues the old turn: the caller sends the new explicit input instead.

Coding injects a generation-local `CompactionSettingsResolver`; generic Session does not discover or
parse Coding settings. `compaction.modelOverrides["provider/model"]` uses exact case-sensitive keys
and independently falls back for `reserveTokens` and `keepRecentTokens`. Global/project merge and
trust remain settings-layer policy. Token settings are non-negative JavaScript-safe integers;
ordinary invalid fields fail even with valid overrides, while invalid unselected overrides stay
latent. Resolution is fallible against the captured active model on each compaction; toggles remain
global/ordinary and model switching/resume select the appropriate override without reconstructing
live registries.

Compaction and branch summaries use `PiRuntime::prepare_summarization_request` followed by isolated,
tool-free completion/retry. The helper pins the model and supported thinking, fits the model output
limit using current Pi input estimation and its fixed 4096-token/15% margin (32768-token fallback),
forces request-level `CacheRetention::None`, and creates a fresh routing identity unless explicitly
supplied. Prepared identity is reused across retries. Retention reserve settings do not cap summary
output. Ordinary provider-request defaults are unchanged; explicit tiny-output thinking budgets also
follow the legacy Bedrock ceiling-minus-1024 and Anthropic zero-to-1024 fallback. Native providers
must rebuild for the `ProviderRequest` layout change; the existing exact source fingerprint rejects
old artifacts before constructor lookup, without changing descriptor symbols or loader policy.

Length-limited responses and tool calls are rejected as incomplete summaries. Conversation
serialization omits assistant thinking and system prompt state, preserves Pi's text-block joining
and UTF-16 truncation, and is shared by branch summaries. Branch preparation traverses the entire
abandoned raw branch (including older checkpoints), budgets message text rather than billed usage,
and preserves Pi's important-summary allowance. `SessionCompactionPolicy::prepare_branch` defaults
to `prepare`; Coding accumulates file operations, including the first over-budget inspected entry,
but does not interpret extension-owned `fromHook` metadata as Coding metadata. File/tool-name policy
remains in Coding. `scripts/compaction-current-oracle.mjs` executes the pinned current TypeScript
source to generate preparation, serialization, overflow and branch evidence; its fixture records
source hashes and the catalog-only shim for a missing unrelated legacy model data file.

Normal assistant turns classify provider failures with the same current Pi transient/terminal
rules. Numeric statuses and socket codes retain identifier boundaries, and subscription/plan quota
failures take precedence over HTTP 429. Connection-closed and current upstream stream failures are
transient. An enabled retry persists the failed assistant for audit, removes only that terminal failure
from the next live provider context, publishes retry start/end product events, and waits with an
abortable exponential backoff. Context overflow takes the one compaction-recovery path before
ordinary retries, so it cannot consume both policies or create a compaction loop. Standalone
compaction and branch-summary completions reuse the generation's retry policy without mutating the
agent transcript. Shared HTTP transport retries configured transport failures and retryable status
codes independently at the wire boundary, honors server retry delays up to the configured cap, and
keeps header/body timeouts abortable. It also owns the thin provider-neutral failure boundary:
transport errors retain their original source chain while exposing only a query-free request
origin, and non-success responses prepend the HTTP status before passing through the complete,
unmodified raw response body. The shared layer does not infer vendor JSON schemas, cap response
body length, or discard unknown response fields, and Provider Adapters do not independently
flatten HTTP failures.

The unified `Plugin` interface includes Pi's ten `session_*` extension hooks: start, info
change, before switch/fork/compact/tree, compact success or failure, shutdown, and tree completion.
Agent hooks and Session hooks run on one instance with one ID, prepared and registered once per
generation. Callback contexts remain domain-specific. Session observer failures are isolated into
`PluginDiagnostic`; before-hook results chain in registration order, the last non-empty
result wins, and the first cancellation short-circuits, matching Pi's extension runner.

`Generation` retains the runtime's `Arc<PluginDriver>` and directly invokes its `session_*`
methods. Session identity and generation are immutable data supplied through `SessionDispatchContext`;
the driver builds callback contexts from that metadata and its generation-bound capability epoch.
Agent and Session failures share one ordered `PluginDiagnostic` sink, exposed through
`diagnostics` and `take_diagnostics`. `PiRuntime::plugin_diagnostics` includes that sink together
with the independent Provider driver's diagnostics. Generation-local subscriptions observe the same
records outside the diagnostic mutex; sessions bind before startup and release subscriptions on shutdown.
Typed callback failures retain their actual adapter source path and raw error message separately from
the contextual diagnostic display string. RPC projects the raw message, not nested `Display` wrappers.
This does not change hook classification: Pi's `tool_call` propagates without an extra diagnostic,
whereas `user_bash` reports once and fails closed; ordinary observer failures allow later hooks to run.
There is no separate Session driver or dispatch wrapper.
`SessionOptions` configures session policy, not plugin sources.
The complete replacement generation is prepared before the old generation receives
`session_shutdown(reload)`. Preparation failure leaves the old generation running; successful
activation emits shutdown on the old instances, start on the new instances, then publishes the
replacement. Registries remain immutable and there is no in-place Session-only reload.

During shutdown, ordinary session mutations are blocked while still-valid plugin contexts may
append their final custom state entries and usage. Context retirement happens after shutdown hooks,
including on cancellation; repeated shutdown cannot run those hooks again. This matches current
Pi's shutdown-before-extension-invalidation order while retaining Rust's transactional preparation.

Plugin-context scalar and point queries use narrow reads owned by `Agent`, `Generation`, and
`SessionStore`: current model/thinking/running state does not clone the transcript, activity checks do
not clone the frontend snapshot, and session id/name/label/entry/header reads do not reconstruct a
`SessionDocument`. Coherent multi-entry inspection remains the explicit `SessionSnapshot` path.

`SessionManager` is the multi-session product module above crate-private `Generation`. It owns the
injected `SessionGenerationFactory` and keeps its active-session map private. Its public acquisition
interface is `create_session(CreateSessionOptions)` and `open_session(source, OpenSessionOptions)`.
Creation options combine `SessionPersistenceConfig::{Ephemeral, Journal, Repository}`, optional
ID/header metadata/wire fields, and generation overlay; opening accepts a locator,
`SessionSource::Opened(OpenedJournal)`, or `SessionSource::Store(SessionStore)` without replaying an
already-loaded journal.
Open options apply only to a newly acquired handle, preserving reuse of already-active keys.
Ordinary acquisition, replacement, close, and shutdown operations remain exclusive. UUID-addressed
isolated-session preparations share the read side of that lifecycle gate, so parallel tool calls can
build children concurrently while still excluding replacement, close, and shutdown. Opening an
already-active storage key reuses its `Session`; creating or switching to a key owned by another
handle fails before any session lifecycle transition starts. Acquisition and replacement operations
retain their lifecycle guard through registration or replacement publication even if their original
caller is cancelled, so a competing operation cannot claim a candidate key mid-transition. Manager
shutdown waits behind that guard, then drains and closes every managed handle.

## Memory systems

pi-rs has two deliberately separate persistent-memory mechanisms. The default provider
(`provider: "wiki"`, via `plugins/features/pi-plugin-memory`) mounts an immutable versioned
read-only Wiki shared between Coding sessions (when `features.memory` is enabled) and `pi-daemon`;
the opt-in `pi-plugin-memory-hermes` provider (`provider: "hermes"` in `<agent-dir>/memory.json`)
targets **NousResearch/hermes-agent**, pinned to
[`e629c900`](https://github.com/NousResearch/hermes-agent/tree/e629c900a87622ddcc31f67a4b4a756b239fbaf0).
It no longer uses the Pi-Hermes extension's policy-only prompt, correction regex, or
direct-completion/CLI review protocol.

Global `MEMORY.md` and `USER.md` remain canonical under
`<agent-dir>/memory/hermes/` (automatically migrating legacy `<agent-dir>/pi-hermes-memory/`), accompanied by optional `STANDING.md` (when
`standingInstructionsEnabled: true`) and global `SOUL.md` persona context (resolved in order:
`soulPath` → `<agent-dir>/SOUL.md` → `<global-dir>/SOUL.md`, never scanned from project
directories, and appended via `before_agent_start` ahead of memory blocks without overriding
`SYSTEM.md`). Their contents are frozen at session start and appended to the
effective prompt; writes update files but not that session's frozen prompt. The unified `memory`
tool supports add/replace/remove and atomic operation batches, targeting memory (default) or user.
It never selects a project target from cwd: repository-owned instructions belong in
`AGENTS.md`, while repository procedures belong in trusted repo-local skills.
Defaults are 2,200/1,375 Unicode characters. Capacity errors return the current entries so the
calling Agent can consolidate and retry without launching another Agent. Following Hermes's
[memory tool](https://github.com/NousResearch/hermes-agent/blob/e629c900a87622ddcc31f67a4b4a756b239fbaf0/tools/memory_tool.py),
capacity, missing-match, and atomic-batch consolidation failures share one invocation-local budget
across targets. The first three failures may return entries/retry guidance; the fourth and later
return only `success: false`, `done: true`, and a stop-retrying message. This is a terminal memory
response, not an Agent-loop termination. A successful write (including duplicate/no-op success)
resets the counter; a new foreground or detached invocation starts at zero. Ordinary standalone
validation, ambiguous standalone matches, and content-safety failures do not consume this budget.

Hermes's fail-closed write governance is implemented inside `core_memory/approval.rs`:
`backgroundDeleteGate` defaults to `true` (background reviews may commit pure `add` directly, while
background `replace`, `remove`, or atomic batches containing `replace`/`remove` stage to atomic
`0600` JSON files under `<global-dir>/pending/memory/`), and `writeApproval` defaults to `false`
(when enabled, all memory mutations stage regardless of origin). Mutations are dry-run validated
and threat-scanned before staging so invalid or poisoned writes fail immediately without entering
the queue; staged entries return `staged: true, done: true` without consuming consolidation retry
budget. `/memory [pending | approve <id|all> | reject <id|all> | status]` manages the queue,
re-scanning content and checking target-file fingerprint drift before committing.

Internally, `pi-plugin-memory-hermes` is organized as an acyclic set of deep domain modules behind
a thin plugin facade (`lib.rs`, `preparation.rs`): `security/` (pure content scanner and prompt
sanitization), `core_memory/` (Tier 1 Markdown store, `STANDING.md`, `SOUL.md`, `ApprovalQueue`,
consolidation), `index/` (Tier 2 derived SQLite schema v5 engine, memory mirror, 4-shape session
search, raw anchor search), `skills/` (skill library, project scoping, read guards, Curator),
`providers/` (`ExternalMemoryProvider` port, `MemoryCoordinator`, `HttpMemoryProvider`), `review/`
(scheduler, detached transport, invocation leases), and thin `tools/` and `commands/` adapters.
Per-file locks, conflict checks, atomic replacement, content scanning, and the derived SQLite FTS
index remain in the store.

As the default memory provider (alongside opt-in `hermes`), `plugins/features/pi-plugin-memory`
provides a domain-neutral, read-only Wiki memory library (`provider: "wiki"` in `<agent-dir>/memory.json`,
default when `memory.json` is absent or omits `"provider"`)
with zero dependencies on `pi-coding`, `pi-daemon`, `pi-daemon-kernel`, or `pi-plugin-memory-hermes`.
Its single-truth store (`<agent-dir>/memory/wiki-store/`, `0700`/`0600`, symlink-free) holds immutable published
revisions (`revisions/rev-XXXXXX/{index.md, pages/**, manifest.json}` with SHA-256 digests), an atomic
pointer (`current-revision.json`), an online staging inbox (`inbox-notes/<ts>-<id>.md` written via
`wiki_note_save`), two-phase session byte cursors (`cursors.json`), and isolated Dreaming staging runs
(`staging/<run_id>/{candidates/, workspace/, diff.md, report.json}`) serialized under `.publish.lock`
(`fs2`). Online sessions mount published Wiki revisions strictly read-only (`before_agent_start` injects
bounded `index.md` + pending `inbox-notes/`, while `tool_call` blocks direct mutations to `revisions/**`,
`current-revision.json`, `cursors.json`, `staging/**`, and `.publish.lock`), and also owns the
domain-neutral three-phase zero-shell Dreaming Map-Reduce engine and orchestration service
(`DreamService`, `run_wiki_dream` over host-neutral `DreamHostFactory`, `DreamOutcomeObserver`,
`ActiveSessionsProvider`, and `AutoDreamGate` ports; `AnalyzerSandboxPlugin` /
`OrganizerSandboxPlugin`; cross-process `.dream.lock`; unified Three-Gate state in
`<store_dir>/dream-state.json`; `/dream` slash command + `parse_dream_command` + completions; and
`WikiMemoryPlugin` lifecycle-managed Auto-Dream driven by `input`/`agent_start`/`agent_settled` and
`session_start`/`session_shutdown` hooks). `domains/coding` wires `CodingDreamHostFactory` into
`WikiMemoryPlugin` (`auto_dream_enabled` for `Tui`/`Rpc` sessions) without knowing `pi-daemon`;
`domains/daemon` adapts `DreamService` with `DaemonDreamHostFactory`, `DaemonDreamObserver`
(Feishu `/panel` Digest/Review cards, >7d `task_checkpoints` pruning, redacted logs), and IM
`/dream` parsing via `parse_dream_command`; and `apps/pi-cli` keeps entrypoints strictly isolated
(`pi memory ...` and local `/dream` operate strictly on local `wiki-store/` + `pi-coding`, while
`pi daemon dream ...` targets a running daemon over `daemon.sock`).

Tier 2 session search uses SQLite schema v5 (`sessions` with `source`, `parent_session_id`, and
`title`; `messages` with monotonic `seq`, `role IN ('user','assistant','system','tool')`,
`tool_name`, `tool_call_id`, and bounded `tool_args`; `message_fts` `trigram-v2` indexing
`content`, `tool_calls`, and `tool_args`, upgraded idempotently from v4). In default (`Legacy`)
mode, `session_search` exposes Hermes's four retrieval shapes: **Browse** (no query/session_id),
**Discovery** (FTS5 + short-CJK LIKE fallback with `parent_session_id` lineage deduplication),
**Read** (`session_id` exact/`@session:`/prefix with pagination and comma-separated `role_filter`),
and **Scroll** (`session_id` + `around_message_id` or `seq` with `window` and `prev_anchor`/`next_anchor`
cursors). Opt-in `anchors` mode remains preserved independently.

An optional external memory provider (`ExternalMemoryProvider` port) may be paired alongside the
always-on built-in memory store through `MemoryCoordinator` — either programmatically via
`HermesMemoryOptions::external_provider` or via JSON `externalProvider` (`kind: "http"`,
`HttpMemoryProvider` with request-time `apiKeyEnv` expansion). All external hooks (`initialize`,
frozen `system_prompt_block`, per-turn `prefetch`, async `sync_turn`, `on_pre_compress`,
`on_session_end`/`shutdown`) are bounded (default 8s prefetch / 10s sync) and fail-open, run every
returned text block through `security::sanitize_prompt_text`, register declared static tools during
`Plugin::register()`, and skip subagent prefetch unless `allowSubagentPrefetch: true`. This lives
entirely inside `pi-plugin-memory-hermes` without introducing a fourth Pi plugin lifecycle.

Memory writes and session-start snapshots use Hermes's strict threat-pattern set from the pinned
revision. Scanning is bounded to 65,536 Unicode characters, checks invisible/bidirectional
carriers before NFKC normalization, and then checks normalized text for injection, promptware,
exfiltration, persistence, and hard-coded-secret shapes. The existing provider-specific credential
detectors remain an additive Pi safety check. At session start, a risky on-disk entry is replaced
only in the frozen prompt snapshot with a `[BLOCKED: ...]` marker naming the matched patterns. Its
original text remains in the canonical file and live store so it can be inspected or removed;
already-blocked markers are not wrapped again.

Read-modify-write mutations derive parsing and drift checks from one checked UTF-8 snapshot under
the per-file lock. A leading UTF-8 BOM is ignored and removed by the next successful write. Invalid
UTF-8 or another read failure returns a normal failed memory result and leaves the original bytes
unchanged. `replace`, `remove`, and atomic batches refuse files that cannot round-trip through the
entry format or contain an impossible over-limit entry, save the exact bytes to a
`MEMORY.md.bak.*`/`USER.md.bak.*` recovery file, and return remediation details. `add` reloads the
same checked snapshot while allowing mild external formatting drift, preserving that content when
it appends the new entry. Fingerprint checks around publication still catch writers that race after
the checked read.

Review scheduling is plugin-owned and session-local. User messages increment the memory counter
(default 10; resumed user count is hydrated from the active branch). Model iterations separately
increment the skill counter (default 10), reset by skill_manage use. A successful final response
at `agent_settled` combines due flags into one detached review. There is at most one review per
parent. A new foreground request, compaction, reload, or shutdown cancels it; foreground waits at
most two seconds for acknowledgment. `/refine [focus]` starts the same review explicitly and
bypasses `reviewEnabled`, interval counters, and deferred scheduling. A focus string is appended to
the private request as the user's priority; an empty conversation or already-running review does
not start another fork.

`agent_settled` remains the Pi-compatible notification that session orchestration is idle; it is
only an asynchronous review scheduling point, not a memory commit barrier. The hook returns after
the review has been admitted. No memory-specific completion fields or assistant-message lifecycle
events are added to the Pi contract.

Managed children have `SessionExecutionOrigin::Subagent`, preserved across reload and nested
delegation. They receive the configured frozen memory snapshot as inherited reference context and
may use read-only search surfaces such as `memory_search`, but they cannot mutate durable memory.
The subagent launch policy removes `memory` from inherited and explicit child tool sets; the Hermes
tool-call hook independently blocks it for any managed child that reaches the registry through a
custom or stale generation. Hermes also skips child review counters, autonomous reviews, startup
backfill, and opt-in lifecycle flushes. The parent session is the sole owner of ordinary durable
memory writes. This policy belongs to the two feature plugins; generic session orchestration only
supplies provenance.

Hermes background-review Agents are not ordinary managed children. They are bounded private
ephemeral forks with a freshly constructed `HermesReviewPlugin`, a parent-owned mutation allowlist,
and no session/review-scheduling hooks, so they may commit reviewed memory receipts without gaining
delegation authority or recursively scheduling another review.

Live transcript indexing and startup backfill are derived, cancellable background jobs owned by
the memory provider instance. A new foreground run cancels both before model work starts;
compaction and shutdown cancel and boundedly join them before final indexing/checkpoint work.
Managed children retain live transcript indexing but never launch startup backfill. Blocking index
work receives the originating run/provider cancellation signal and checks it before database work,
between backfill files, within message insertion loops, and before transaction commit, so dropping
an interrupted transaction rolls it back. All provider instances targeting the same canonical
SQLite path share an in-process write coordinator. Schema setup, memory mirroring, session writes,
metadata updates, and checkpoints therefore serialize instead of racing into `database is locked`;
transactions remain scoped to one mirror sync or one session replacement rather than the complete
backfill scan.

Hermes remains one package with two internal responsibilities. `HermesMemoryPlugin` owns tools,
commands, prompt injection, foreground invocation budgets, review scheduling and cancellation.
For each automatic review, explicit consolidation, or lifecycle flush, it constructs a fresh
`HermesReviewPlugin` and attaches it to the private Agent's tool hooks. That plugin has no prompt,
session, or review-scheduling hooks. Each instance owns its consolidation budget and successful
skill-read witnesses. The generation's tools locate this typed state by `RunId` through a
Hermes-private weak directory; RAII leases remove entries on completion, error, timeout,
cancellation, dropped futures, and eventual generation release. Foreground state is bounded by
`agent_start`/`agent_end` with session-specific shutdown cleanup. Shared storage and rule code do
not imply shared execution state. `origin` is only a diagnostic label, never the authority to enable
autonomous skill rules. Missing or mismatched invocation ownership rejects Hermes mutation-tool
execution rather than silently falling back to unrestricted writes. Standalone tool calls have no
Agent invocation and retain their explicit standalone behavior. This is a deliberate Rust plugin
execution design, not an additional installable plugin or a change to Hermes review thresholds.

The sole review transport is a bounded, in-process Agent fork. It pins the current generation,
inherits the effective system prompt, provider authentication, and, by default, the current model
and thinking settings, then replays structured parent history. A configured model that resolves to
a different model starts with thinking off and without the parent's token-budget overrides unless
the review configuration explicitly selects a thinking level. A missing or ambiguous optional
review model falls back to the current model instead of suppressing review. A successfully selected
different model uses an older-text digest plus at least 24 recent messages, keeping tool-call/result
groups together. It shares advertised tool definitions
for cache parity but checks an execution allowlist before argument preparation and execution.
The default allowlist is memory, skill_manage, skill_view, skills_list and the available Pi file
read/search tools. `reviewExtraTools` can opt in other tools only within the parent's active-tool
ceiling. Shell and general file writes are not executable by default. Tools receive no mutable
parent-session, model-control, UI, or child-launch capabilities. This is an invocation boundary,
not a sandbox for trusted native code.

Review uses 16 model/tool iterations, a default aggregate 600,000 input-token budget, and a
120-second timeout. It creates no managed child session or review JSONL file, emits no parent
agent/session hooks, and cannot recursively schedule a review. Its completed assistant, metered
tool, and private compaction calls are aggregated and appended to the parent ledger as one
`background_review` usage adjustment, without adding any parent message or context entry. Session
totals exposed by the TUI, `/session`, and RPC include that adjustment. Cancellation and timeout return the completed,
tool-balanced review-message prefix, so successful writes from earlier complete tool groups remain
available for receipt-based reporting; an interrupted partial group is omitted. Only successful
mutation receipts are reported, not assistant claims. `memoryNotifications` accepts `off`, `on`
(default), or `verbose` (and legacy booleans): `off` suppresses successful action notices, `on`
uses compact generic/tool messages, and `verbose` includes bounded argument previews. Review
failures remain visible independently of this action-notification setting. The reusable
direct-completion API remains available to other plugins; it is
not an alternative review transport, and there is no subprocess fallback.

Long review contexts use detached, in-place LLM compaction after the first provider response and
its complete tool-result group, preserving the initial cache replay. The plugin supplies Hermes's
default model-window profile: 75% of effective input capacity below a 512,000-token window, 50%
otherwise, with the 64,000-token floor capped at 85% of effective capacity when binding, along with
configurable `compaction` tuning (`thresholdRatio`, `protectFirst`, `protectLast`,
`tailTokenBudget`, `summaryMaxTokens`, `maxIneffectiveAttempts`, `failOpen`) and Hermes's structured
five-section summary template (`Goal`, `Constraints & Preferences`, `Progress`, `Key Decisions`,
`Remaining / Open Items`) passed through `EphemeralCompactionOptions::summary_instructions`. The
runtime retains the protected prefix, a token-bounded recent tail with complete tool groups, and
the newest user request verbatim. Summary calls contain no executable tools, image data, or
reasoning traces, and bound oversized tool results in the summary transcript. Transcript estimates
and output caps use model limits; actual input/cache usage is charged to the review's existing
budget. When `fail_open_on_summary_error` is enabled (Hermes default), invalid, empty, truncated,
or failed summary calls retain the original context and count against `max_ineffective_attempts`
(default 2) instead of aborting the review; when disabled (runtime default), they stop only that
review without committing a partial summary.
No private session database, compaction entry, rotation, or lifecycle hook participates. The
summary call contributes only to the parent review's aggregate usage adjustment. If model-window
metadata is unavailable, compaction stays off and the review retains its iteration/input/time bounds.

Automatic review selects memory-only, skill-only, or combined learning instructions. The
plugin-owned prompt assets preserve Hermes e629c900's learning rules; skill-only and combined
reviews use the same complete skill policy. User corrections to style, format, or workflow belong
in the relevant skill body as well as memory when appropriate. Review prefers a relevant skill
loaded in this conversation, then an existing class-level umbrella, then a supporting file, and
creates a new umbrella only when none fits. References, templates, and runnable scripts have
distinct roles and need a pointer from SKILL.md. Fresh reads precede changes to existing files;
a read-guard refusal permits one fresh read and one retry. Verified fixes and successful retry
patterns are reusable; unresolved attempts, transient setup failures, blanket negative tool
claims, and one-off task narratives must not become durable procedures. With no learning signal,
review may save nothing. In combined mode, protected skills do not prevent independent memory
updates. These instructions are appended only to the private review request, preserving the
parent system prompt and tool definitions.

Skills are active procedural memory: review may create class-level skills and improve existing
ones using verified procedures, corrections, and pitfalls. Global creations live below
`<agent-dir>/memory/hermes/skills`; project creations (including background review) live below the active Git
checkout's `.hermes/skills` and require the same project-trust decision used for discovery.
Trusted `.agents/skills` remains the cross-tool repository root. New skill-tool creations receive
versioned `curator.json` provenance. Foreground creations are user-managed; background review
creations are curator-managed. `/curator adopt <name>` explicitly grants management of a global
skill; `project:<project-name>:<skill-name>` or `--scope project` targets the current trusted
checkout. There is no migration, compatibility reader or automatic adoption of old metadata.
Background edits require managed provenance, unchanged whole-package hashes, an unpinned skill,
and a successful read of the exact existing file during that review. User-owned and externally
changed skills fail closed. Supporting files use relative, non-symlink paths. Autonomous deletion
requires an existing `absorbed_into` skill and moves the complete source into its root's hidden
`.archive` directory, excluded from ordinary skill discovery.
Pi-native skill roots and immutable catalog ownership stay with `SkillsPlugin`; reload is required
before newly created skills appear as `/skill:` commands.
The learning prompts use Pi's `/skill:<name>` syntax and skill tools' `content` field. They leave
protected-skill corrections to foreground user action. Memory instructions retain the Pi
policy against storing temporary task progress or secrets.

Hermes owns a separate library-wide Curator module, adapted from the same pinned upstream
`agent/curator.py` and `tools/skill_usage.py`. This is a deliberate Rust product addition, not
Pi conformance. It processes immediate skill packages in the global Hermes root and the current
trusted Git checkout's `.hermes/skills`. These are independent libraries with identical ownership
checks; no historical project registry is scanned. Supporting autonomous project skills is a
deliberate extension of upstream Hermes, which excludes repository-owned skills from curation.
The project `.agents/skills` root, bundled/hub installs, external roots, missing/invalid provenance, pins and externally edited
packages are excluded. In particular, no bundled/hub ownership manifest or bundled pruning is
introduced. Provenance records creation, activity, usage/view/patch counts, active/stale state,
ownership, pinning, and a hash of every package file except the provenance itself.
`SkillsPlugin` exposes an optional semantic invocation observer; Coding composition connects Hermes
usage persistence without putting storage policy in the catalog or session.
Invocation and foreground activity observers cover both managed roots and identify packages by
path, so same-named skills in different scopes do not share activity. Successful foreground
`read`/`skill_view` calls also record activity. Maintenance reads do not
refresh inactivity age. Catalogs remain generation-local and immutable: `/reload` is required
after creations, archive, restore or rollback.

The generation-owned Curator worker is enabled by default, checks every 30 seconds, and runs
only in idle user sessions with no queued input: default interval 168 hours, minimum idle time
2 hours, stale after 30 days and archive after 90 days. Its first eligibility check seeds the
clock without doing maintenance. Durable timestamps, pause state and last-report identity are
independent per skill root. Pausing the global library does not pause the project library.
The worker checks both roots independently and skips absent project roots. Process-held
foreground activity leases cover both existing roots and protect long requests across sessions;
OS file locks serialize maintenance and package publication. Foreground work/compaction cancels
an in-flight private run; shutdown/reload cancels and joins the worker.

Optional model consolidation defaults off. It uses the existing bounded ephemeral Agent with
a dedicated prompt, no parent history, no inherited Agent/session hooks, at most eight model
iterations, a default 200,000 input-token budget and 120-second timeout. Only skill tools may
execute; advertised schemas retain the normal ephemeral-session contract. Dry-run denies all
mutations, including usage/provenance/scheduler/report writes inside the skill library. Model
usage is still attributed once to the parent as `task=curator`, without transcript messages or
a new resume entry. Actual changes are reported from successful tool receipts. Consolidation
pins its scope and root in private invocation state. Each library runs separately: listing,
viewing, creation, edits and consolidation targets must stay inside that bound scope, and omitted
create scope defaults to it. Ordinary background-review consolidation also stays within one scope.
Consolidation checks ownership again at publication, requires fresh exact-file reads, and refuses source
retirement until all supporting-file content is preserved in the destination.

`/curator` and the standalone `pi curator` adapter share the same command/policy implementation.
Status, adoption, pinning, local pruning, pause/resume, archive/restore and backup/rollback need
no provider. The standalone adapter resolves the existing project trust policy before passing
cwd and trust into the same scope selector. `status`, `run`, `pause/resume`, backup and listing
commands default to global plus the current trusted project. `--scope global|project|all` narrows
that selection; single-object mutations and rollback require one scope. Bare names/IDs and a
bare rollback retain global semantics; project skill, archive and backup IDs carry the
`project:<project-name>:` prefix. Multi-scope output is keyed by library identity.
Model-backed CLI runs use the normal session/provider construction path. Every
maintenance pass that changes packages first snapshots all eligible packages under that root's `.backups`;
archives retain complete packages, and restore never overwrites an existing destination.
Rollback validates targets before mutation, takes a safeguard snapshot, and archives replaced
versions. It refuses externally edited/pinned targets and never removes unrelated newly created
skills. Partial snapshots without a completion marker are not selectable. Archives, backups and
reports are retained without automatic deletion; exact storage format and retention are Rust
adaptations, not full Hermes CLI/storage compatibility.

Legacy project-memory Markdown remains indexed read-only so existing data is not deleted, but the
project-memory mutation/switch surface is retired. Failure notes, FTS/session search, manual
memory-management commands, and optional standing instructions are retained as Rust product
extensions, not claims of Hermes Agent command/storage parity. No existing user memory or skill
files are deleted by the change.
`/memory-preview-context` shows the actual frozen prompt. `/refine [focus]` is the Hermes-compatible
manual entry to the shared background review path. Explicit
`flushOnCompact`/`flushOnShutdown` enable extra best-effort review at lifecycle boundaries
(minimum six user requests; 30/10-second bounds); both default off. These lifecycle flushes add an
urgency preface to the same complete combined memory-and-skill policy used by automatic review.
The old correction regex and
automatic capacity-consolidation Agent are removed.

Detached review compaction, managed-child review suppression, and per-invocation consolidation
failure limits have deterministic regressions, including the complete review/read/summary/
memory-write handoff, an unchanged parent message tree, and one parent usage adjustment. Private plugin tests cover shared hook/tool run
identity, no parent hooks or registration, fail-closed validation, concurrent review isolation,
fresh read witnesses, and state release across completion/error/cancel/timeout/drop/reload.
Provider-request regressions check the learning rules and action priority in all three automatic
review modes. They verify policy delivery, not a scripted provider's ability to learn. Prompt wording, JSON configuration, Pi-native skill metadata/catalogs, and filesystem conflict
protection remain Rust adaptations. This aligns Hermes's core memory semantics (Tier 1 frozen
snapshots + `SOUL.md`/`STANDING.md`, write-approval/delete-gate staging, Tier 2 4-shape SQLite
session search, multi-provider coordination, and fail-open structured context compaction) while
preserving Pi's generation, trust, and runtime invariants.

Hermes is the first-party memory plugin registered by `pi-coding`. It implements the ordinary
`Plugin` Interface, including `Options` and `prepare`; there is no memory-specific factory, marker trait,
prepared-provider wrapper or loader crate. Its construction is synchronous; background work still
starts through Session hooks and is cleaned up on shutdown. Embedders can register it through
`PiRuntimeBuilder::prepare_plugin::<HermesMemoryPlugin>` without a memory-specific host.

`HermesMemoryOptions` contains optional user overrides for additional historical-session scan roots
and an optional programmatic `external_provider: Option<Arc<dyn ExternalMemoryProvider>>` injection
point (skipped by serde).
Coding passes default options; it no longer derives scan roots from configured or active session
paths. Hermes reads `sessionRoots` from `memory.json`'s `providers.hermes` object or the existing
`hermes-memory-config.json` document. Explicit options override the selected document, and an
explicit empty list clears extra roots. The dedicated document retains its existing precedence
over the profile object. Roots are deduplicated; relative paths resolve from `agent_dir`, absolute
paths stay absolute, and empty paths or malformed lists fail preparation before storage creation.
These roots supplement `<agent_dir>/sessions`; they are not an authoritative inventory of all
session locations. Custom historical directories must now be configured explicitly. This is a
deliberate Rust/Hermes discovery policy change; live session indexing still consumes session
snapshots through the existing lifecycle callbacks.
`PrepareContext` supplies the workspace/cwd, agent profile directory through `agent_dir()`, and
resolved project trust through `project_trusted()`.
The plugin adds that profile's default `sessions` root, reads its configuration, and constructs
unpublished storage and plugin state. Coding prepares it once before cross-plugin wiring so tool
activation and Hermes-managed Skills use the same enablement decision. It shares the resulting
ordinary Plugin instance between Agent and Session callbacks, and repeats preparation for every
candidate product generation. Failed preparation leaves the previous generation published.

Both `pi-plugin-memory` and `pi-plugin-memory-hermes` validate the `<agent-dir>/memory.json`
document's outer shape. Generic `settings.json` parsing neither decodes nor merges memory policy,
and project settings cannot redirect durable memory. The versioned document retains `enabled`,
`provider`, `providers.<id>` and `recall`. Missing configuration (or an omitted `provider`) defaults
to `"wiki"` (`HermesMemoryPlugin::prepare` returns `Ok(None)` on `"wiki"` and initializes storage
only when `"provider": "hermes"` is explicitly configured); `enabled: false` skips storage
initialization. An enabled unknown provider, including the retired `"local"` id, rejects preparation instead of falling back or migrating data. Unselected provider subtrees remain opaque
and ignored. Legacy recall budgets are still parsed and validated for configuration compatibility;
Hermes did not consume them, and they no longer have a public runtime options type.
`hermes-memory-config.json` retains precedence over `providers.hermes`. This is a Rust product
configuration contract, not a Pi upstream behavior.

`HermesMemoryPlugin::configured_enabled` exposes read-only selection for Desktop skill management;
it validates the same document but never opens stores, migrates files or starts workers. An unknown
provider remains unselected in this read-only view. The product feature ceiling skips preparation
entirely when memory is disabled, including when `memory.json` is invalid. Existing memory files
are preserved. Provider-neutral storage, retrieval and record contracts remain absent; additional
memory implementations can use ordinary plugin factories without adding a new lifecycle.

The plugin-facing custom-entry capability permits an atomic extension-state append while the Agent
itself owns the prompt operation. `SessionStore` still assigns the shared mutation sequence; busy
compaction, switch, fork, and tree operations remain rejected. This preserves Pi extension-state
semantics without weakening other session mutation gates. The ordinary capability continues to
return only success, while the concrete first-party `Session::navigation().append_custom_record` interface
returns the committed `SessionRecord` when a product feature needs its assigned id and sequence for
a durable cursor.

`SessionContext::launch_isolated_session` is a deliberate Rust product extension seam rather than
Pi core workflow policy. It creates a fresh `Session` through the same
`SessionGenerationFactory`, starts one user-message run, and returns a generation-bound opaque
handle with `wait` and `abort`. Optional initial active tools, model, and thinking level inherit
from the caller when omitted. `SessionManager` resolves those values into one complete
`SessionInitialState`, rejects any tool selection outside the caller's active-tool ceiling,
and passes it through the generation request for product-policy validation. `SessionSlot`
applies that state before session construction, so the first provider request, initial model/thinking
records and header tool selection agree. The generation
overlay also marks the child as `SessionExecutionOrigin::Subagent` before any hook runs. That
transient origin survives live generation replacement and nested children. The overlay also carries
an independent tool allowlist into `PiRuntimeBuilder::allowed_tools`: generation construction filters
tool definitions, executable lookup, and discovery metadata while preserving commands and providers.
Ordinary selection changes cannot widen that catalog. The child grant contains its selected tools
plus the parent's currently visible deferred tools for a nonempty selection; an empty selection grants
none. This lets codemode/tool_search reach deferred tools without enabling ungranted entry points.
Live reload retains the grant even when the entry point is deselected. Isolated restore validates
parent provenance before activation, reconstructs selected permissions from the initial header tool
selection (or the first `ActiveToolsChange` in older v4 logs), and admits deferred tools from the
current parent's visible catalog. Later selection changes do not replace that original grant.
Plugin activation, including MCP auto-enabling, then follows the
same policy for user and child sessions within these catalogs. The caller's
`Session` is never replaced. The manager registers
the isolated handle like every other active session so key ownership, plugin-context binding, and
shutdown remain centralized; frontends retain their explicitly returned primary `Session` rather
than deriving presentation ownership from the manager inventory. An owner-scoped
`IsolatedSessionObservation` exposes only the child's id, location, snapshot, ordered event subscription,
and observation of its own isolated descendants. This lets product frontends display live child
activity without exposing prompt, abort, replacement, or other control operations and without
promoting the child to a frontend-owned `Session`. Isolated files live below the
owning session's sibling directory and therefore do not enter the top-level resume listing. Closing
an owner closes its registered isolated descendants. Completed child logs remain outside top-level
resume discovery; a frontend may resolve one through its parent link as a read-only snapshot without
registering or resuming it as a primary session. For an explicit Desktop stop action, the Adapter
uses its observed child-to-parent metadata to resolve the directly owning managed `Session` and
invoke that owner's isolated-session abort (`children().abort(...)`); the observation capability itself remains read-only,
and the child is not promoted into frontend ownership. This also preserves immediate ownership for
nested children instead of routing every cancellation through the root. Persistent turn handles,
agent-tree ownership and message routing are feature-owned layers over this interface. Persisted
direct-child reattachment is the same manager-owned operation described below. Parallel isolated
launches prepare their complete runtime generations concurrently;
the manager's lifecycle gate prevents an owner replacement, close, or shutdown from racing those
preparations, and the UUID-derived keys avoid active-key collisions. Once the child and its initial
turn are registered in the isolated-session table, launch releases that shared gate before awaiting
live-turn admission so an idle freshness refresh on the child can acquire the exclusive gate without
deadlocking, and live-turn readiness follows `Session` generation replacements.

Isolated turn tasks have manager-owned, abort-on-drop supervisor handles. A prompt panic becomes
an explicit retained terminal failure rather than an unobserved task exit. Launch cancellation and
normal abort keep polling the same prompt to preserve its persistence and settlement cleanup.
A managed Stop invalidates its captured admission signal before aborting activity, including for
idle descendants that may be preparing a new child. Stop waits for the turn receivers captured by
that sweep, not turns independently admitted afterward. Shutdown/close signal all relevant turns
before joining any. A cancelled registry-drain future
retains the handles and tree membership for another drain. Waiters capture only a result channel,
not the manager or task owner, so waiting cannot prevent owner-drop cancellation. Explicit shutdown
is the awaited cleanup contract; dropping the manager requests task cancellation only. Cooperative
cleanup has no new hard deadline, and a non-cooperative hook may still block it. A completed child
session remains registered and may accept another follow-up turn. Idle messages stay in its
manager-owned mailbox until that next turn; active messages use the durable session queue. Each
turn outcome reports a usage delta rather than the child's lifetime aggregate. This does not make
all session lifecycle hooks cancellation-safe or repair an Agent's state after arbitrary native
plugin panics.

`IsolatedSessionOptions.context` defaults to `Fresh`; `Fork` initializes the child from the
caller's active branch after its existing compaction/context projection. An optional positive
`fork_turns` limit retains only that many recent complete user-originated turns; it is invalid with
fresh context, and `None` retains the complete effective fork. Truncation begins at a user, shell,
or typed custom-message boundary so it cannot detach an assistant tool call from its result.
During a running tool
batch, the cutoff precedes the requesting assistant message, including the triggering user input
but excluding the entire active tool batch even when a sibling has already returned. MessageEnd
persistence is awaited before tool dispatch; the cutoff matches the active assistant against the
durable/in-memory branch rather than waiting for sibling tools. No pending-tool failures are
invented for that excluded batch. Histories then evolve independently; cwd/files remain shared.

`SessionContext::isolated_fork_point()` captures the last entry in that safe prefix as an
`IsolatedForkPoint { parent_session_id, parent_entry_id }`, returning `None` for an unsaved or empty
parent branch. `IsolatedSessionOptions.fork_point`
pins later forks to that entry in the calling session's immutable tree. Later parent messages,
branch navigation and compaction do not change the selected prefix. Foreign session IDs, missing
entries, and fork points paired with fresh context fail before child preparation. The host owns
cutoff and projection; plugins carry only typed session/entry identities, not JSONL reconstruction.
The fork point is not session-resume authority or a new persisted entry type. ABI 21 adds the
turn-limit field; the fork-point capability itself was added in ABI 19. Existing descriptor checks
and process-pinned library lifetime remain unchanged.

The host seeds a prepared child before lifecycle activation using a v4 custom entry
`pi.isolated_context` containing the parent session id and effective `AgentMessage` history.
This is a deliberate Rust divergence from pi-subagents' branch-file copy: the host snapshots the
session store instead of copying its file. Both ordinary and isolated forks reject unsaved parents;
normal tool dispatch follows assistant persistence, so first-turn delegation can still fork.
Seed messages preserve images, retained compaction summaries and unknown
wire extensions. They do not replace child model/thinking/tools, contribute ancestor usage to child
billing, or trigger first-response materialization. Reload/replay projects the seed back into context;
child compaction expands its messages and treats ancestor usage as an obsolete context checkpoint.
An estimated seed at or above the child's known context window fails before launch, with instructions
to compact the parent or choose fresh context; initialization never silently truncates the seed.
The seed remains separate from child-authored message entries and returned run outcomes. Native ABI
17 includes the context-mode field; ABI 18 adds aggregate usage to managed isolated-session
outcomes. Exact-build plugin compatibility and pinned-library lifetime are otherwise unchanged.

The same host seam can reattach a persisted direct child as an idle managed isolated session. The
reattachment path must be directly inside the owner's generated `isolated/` directory, and the
child's durable isolated-context provenance must name that owner. Reattachment rebuilds the child
generation with `SessionExecutionOrigin::Subagent`, registers control under the current owner, and
does not start or replay a model turn. This is product-internal session orchestration rather than a
new native-plugin capability or Pi v4 record variant.

`pi-plugin-subagents` is the first policy module over that seam. This is a deliberate
Rust product design, not a compatibility port of legacy Pi or `nicobailon/pi-subagents`. It exposes
six parallel-safe tools: `spawn_agent`, `send_message`, `followup_task`, `wait_agent`,
`interrupt_agent`, and `list_agents`. The old `subagent` direct/workflow shape, static DAG
schema, supervisor RPC tools, background receipts, and workflow persistence entries are not
registered or interpreted.

The model is the dynamic orchestrator. Conditions and loops are ordinary model decisions after a
tool result; parallelism is multiple `spawn_agent` calls in one assistant tool batch;
`wait_agent({ mode: "any" })` is the equivalent of `Promise.race`, and `mode: "all"` is a
barrier. A wait timeout is a normal snapshot and never cancels work. This keeps the runtime
language small and prevents JSON workflow structure from becoming a second, less capable
programming language.

An agent identity names one reusable managed isolated session. A turn identity names one active or
completed prompt within that session. `spawn_agent` always returns asynchronously with an exact
agent id and the admission state; an immediately admitted launch also returns its initial turn id,
while a queued launch acquires that identity only after admission. `followup_task` starts a new turn
when the child is idle and joins the active turn's durable follow-up queue when it is running.
`send_message` never starts a turn:
an active child receives durable steering, an idle child retains the message in its next-turn
mailbox, and a child may address its immediate parent as `parent`. `interrupt_agent` cancels only
the current turn, or cancels a queued launch before session creation, leaving an already-created
agent session available for another follow-up. `list_agents`
returns a read-only descendant-tree snapshot.

Each terminal turn produces one typed `TaskReport` with outcome, nullable turn id, bounded summary,
truncation marker, and turn usage. Summary text is capped at 16 KiB before it can enter the parent
context. Unless `spawn_agent(detached: true)` opted out, the report is delivered as a semantic
`agent_settled` message and triggers or joins the parent's next run. A concurrent explicit
`wait_agent` consumes the same snapshot as its synchronization result and suppresses duplicate
automatic delivery. Launches, continuations and joined reports carry the managed parent's captured
Stop signal through asynchronous preparation and actual admission. A delayed report uses its own
turn's signal, not a later turn's. Native plugin ABI 52 adds these guarded session capabilities;
native plugins must be rebuilt for this ABI. Parent-only `agent_settled` and `agent_message` records
are excluded from forked child prefixes.

Control operations require exact ids and direct ownership; prefixes and model-supplied arbitrary
session ids are rejected. The runtime maps child session ids to launch records before the first
provider request, so nested permissions come from host state rather than inherited prompt text.
A caller may control its direct children and inspect its descendant tree. Every parent/child
`send_message` first appends one `pi.subagents.event` custom entry to the root session. The existing
`SessionRecord` is the event envelope: its `id` is the stable event identity, its shared `seq` is the
durable order/cursor, and its timestamp and parent link retain ordinary branch semantics. The typed
payload contains the root, recipient session, sender, and message; no parallel `AgentEvent` storage
type or subagent-specific revision exists. Delivery then projects the event into the recipient as a
typed `agent_message` carrying `sourceRecordId`/`sourceRecordSeq`.

`wait_agent` observes the runtime's change watch for agent-state and collaboration-message updates
before reading the authoritative root and recipient snapshots; there is no direct `Session`
handle or session-runtime crate dependency inside `pi-plugin-subagents`. A wait result
claims matching unconsumed event records and returns their content. Before the next provider
request, the context hook recognizes those event ids in the persisted `wait_agent` result and
removes the redundant `agent_message` projection, so the model observes the content once whether
the message arrived before or during the wait. Without an explicit wait, the ordinary durable
semantic projection remains visible. The feature-owned Module owns this policy together with
admission, turn monitors, snapshots, and shutdown cleanup; the six tool Adapters only validate
arguments and call that Module. This is a deliberate Codex-inspired Rust product design, not legacy
Pi conformance.

The generation-local agent catalog parses the bundled `scout`, `worker`, `reviewer`, `oracle`, and
`delegate` Markdown definitions through the same strict frontmatter loader used for global
`agents/` and nearest trusted project `.pi/agents/` overrides. Definition frontmatter owns `name`, `description`,
`aliases`, `systemPromptMode`, `inheritProjectContext`, `allowNestedSubagents`,
`maxSubagentDepth`, `tools`, `excludeTools`, `model`, `thinking`, `inheritSkills`,
`skills`, `skillPath`, `defaultContext`, and `timeoutMs`; the body owns role instructions.
Omitted runtime selections inherit from the immediate parent and all child tool sets remain below
the parent's active-tool ceiling. The mutating `memory` tool is removed from managed children.
Canonical names beat aliases, ambiguous aliases fail generation construction, and model/thinking
compatibility is validated before launch.

Child prompt specialization adds an ordinary-child or explicitly authorized fanout boundary and an
escaped active-agent identity while preserving XML `<project_context>`, `<skills>`, `<cwd>`, and
read-only memory suffixes. Non-fanout profiles do not receive `spawn_agent`; authorized
profiles receive the collaboration tools only when those tools are within the parent's capability
ceiling. Skills use the generation-local projection Interface with `AgentPluginContext` session
identity, preserving narrowed skill sets and private `skillPath` roots across initial spawns,
multi-turn `followup_task` continuations, and post-restart reattachment. The launch record retains
the resolved profile, so a reload cannot mix a pre-reload launch with a post-reload definition.

`spawn_agent` accepts Codex-shaped `fork_turns: "none" | "all" | "<positive integer>"`.
`none` selects fresh context, `all` selects the complete safe fork, and a number selects that many
recent turns. Omission preserves the profile's `defaultContext` policy. Model and thinking are
profile-only selections: a launch cannot override them. Agent-definition Markdown frontmatter is
the configuration authority, and omitted `model` or `thinking` settings inherit the immediate
parent selection. Explicit profile selections pass through the same catalog resolution and
reasoning-compatibility checks before launch.
An omitted profile fork preference falls back to fresh only when the caller has no persisted
branch, while explicit `all` or numeric inheritance fails. The provider-context hook removes inherited parent collaboration calls,
results, and collaboration notices but retains ordinary tool pairs and the child's own later
collaboration history. The private first-line launch marker is stripped before provider use.

The shared runtime enforces an inherited maximum depth, 64 cumulative spawns per root session, and
8 simultaneously active agents per root session. Excess initial launches enter a root-local FIFO
queue instead of failing; queued records remain visible and interruptible, and only admitted
launches consume active capacity. Root-local accounting prevents unrelated parent sessions from
blocking one another. The default maximum depth is 4; `PI_SUBAGENT_MAX_DEPTH`, then
`<agent-dir>/extensions/subagent/config.json`, may override it, and a profile may only tighten the
inherited ceiling. Profile `timeoutMs` bounds each turn. Invalid configuration fails candidate
generation transactionally.

Every turn monitor records only that turn's usage delta to its immediate parent. Nested usage
therefore rolls upward once per turn without double-counting earlier turns in the same child
session. Agent snapshots retain cumulative child usage plus the last typed task report. Monitor
tasks are owned and drained by the session plugin; graceful owner close aborts live turns while
giving active turn monitors a bounded drain window to finish persisting their checkpoint and
`SessionContext::record_usage` adjustment (suppressing post-close parent notifications), and reload
or hard process restarts remain recoverable.
Each agent mutation appends a versioned `pi.subagents.agent` checkpoint to the root session.
Version 2 writes one full `init` record per agent (including lineage, the resolved profile, and
initial task) followed by compact `update` deltas for state, child-session binding, bounded reports,
usage, and warnings, while remaining readable alongside legacy version 1 full snapshots. A tombstone
prevents a failed spawn from being resurrected.

During `session_start` on a primary user session (including generic `pi` harnesses without
custom factory hooks), the plugin rebuilds the root-local tree and spawns a cancellable monitor to
reattach materialized child sessions without making provider requests. Previously `starting`,
`running`, or `interrupting` turns reconcile to `interrupted` with an explicit no-replay report;
the user may continue them through a new `followup_task` turn. After top-down child reattachment,
recovery reconciles persisted child usage bottom-up via `IsolatedSessionHandle::usage()` against
the immediate parent's committed `SessionContext::usage_adjustments()` (ABI 50), backfilling any
unrecorded child delta once without double-counting prior turns or already-committed adjustments and
healing zeroed interrupted-turn reports before releasing restored handles to follow-up callers. Only
a durable `queued` initial launch that has no child session is resubmitted, in its original
root-local FIFO order. This
deliberately provides Codex-style agent-conversation recovery rather than execution-stack recovery,
so an uncertain tool call is never repeated implicitly. Collaboration messages are recoverable
from root-session event records and their target-session projections. Only active wait registrations
used to suppress concurrent automatic completion reports and the brief in-flight claim before a
wait result is persisted remain process-local.

The generic isolated-session capability now owns a persistent child session with multiple typed
turn handles. It supports non-starting message delivery (including typed custom messages via
`IsolatedSessionHandle::send_custom_message`), idle mailbox retention, queued follow-ups,
turn-specific wait, turn-specific abort, and idle child reattachment
(`SessionContext::restore_isolated_session`) while keeping concrete `Session` and internal `Generation`
values hidden from plugins. Native ABI 38 exposes custom-entry receipts, intended session paths,
custom isolated-message delivery, and isolated-session reattachment on `SessionContext`; ABI 20 and
ABI 21 added persistent turn handles and bounded fork turns. They add no Pi v4 record variant: messages, queue
records, assistant/tool pairs, and usage adjustments continue through the existing session schema.

The Desktop projection uses current-context message ordinals and block indices for
both snapshot and live item IDs, including invisible messages in the ordinal count. Stream updates
carry cumulative block text so a snapshot ahead of queued events cannot duplicate text. Prompt
boundaries, compaction and missed-event recovery reset projection state from an authoritative
subscription snapshot rather than merging ordinals across different contexts. Snapshot refresh
retains the event receiver: covered message/tool updates are skipped while queued lifecycle,
error, usage and notice events still run. Snapshot errors remain distinct notice items. Actual
generation replacement retains its existing latest-generation subscription swap. These are
frontend projection identities, not
persisted Pi entry IDs or a change to the Pi v4 wire schema. Child presentation separates context
provenance from conversation items. Both live and stored isolated snapshots expose `contextOrigin`
(mode, parent thread, nullable parent entry and child seed entry IDs), with the immutable
`pi.isolated_context` history projected separately as `inheritedContext`. The default child timeline
excludes inherited history, while retaining the original message ordinals for live reconciliation.
Projection tracks retained inherited messages across compaction instead of blindly dropping a fixed
prefix or matching message text. The seed's optional parent entry ID records the safe creation
boundary; older seeds remain readable with an unknown boundary. Fresh children store only their
parent identity in a non-message `pi.isolated_origin` custom entry, preserving lazy materialization
and keeping ancestry observable even when an unsaved parent has no JSONL file. Both metadata
entries use the existing v4 custom-entry extension seam, with no native plugin ABI change.
Provider context, billing and fork/fresh execution semantics are unchanged.
Desktop keeps this snapshot outside the shared live item array and exposes it through a collapsed,
read-only provenance banner. It reads the child's captured seed, never the current parent thread;
later parent updates cannot alter it. Inherited collaboration records use static tool disclosures
rather than loading live descendant conversations. The selected conversation receives its own
inherited-context snapshot directly, without a shared conversation Context or child-view loader.
Streaming reducers preserve untouched row objects; authoritative replacement invalidates pending
resume hydration, including same-ID replacement. This is a deliberate Rust Desktop presentation
design, not parity with Pi's subprocess-based example extension.
The other five tools use ordinary tool presentation. There is no
workflow-item or legacy-tool projection. Isolated child files remain outside top-level resume
discovery; live control remains with the owning session.
Each `Session` has one replaceable current `Generation`. Its internal `SessionSlot`
accepts one validated `ResolvedSessionTransition` under the manager lifecycle write guard, dispatches
`session_before_switch` or `session_before_fork`, settles the active agent, prepares the complete
next product generation, binds it to the target `SessionStore`, completes any fallible publication
validation, emits old `session_shutdown`, emits
new `session_start`, and only then publishes the new generation through a Tokio watch channel.
Cancellation before the manager lifecycle gate is acquired performs no preparation. After
acquisition, ordinary caller cancellation drops only the caller's result while the guarded
replacement finishes publication, including prepared import publication. Direct internal transition
futures retain ordinary cancellation semantics, so dropping one before publication releases its
candidate and rolls back any owned stage. Manager shutdown is different: its manager-wide signal cancels
and rolls back an unpublished replacement before shutdown waits for that same gate, preventing an
active replacement-generation startup hook from deadlocking process exit. Explicit per-session close
uses a slot-local signal with the same pre-gate ordering and cannot be bypassed by a replacement that
has just acquired the gate. Preparation failure leaves the current generation open, while a successful replacement
closes stale `Generation` handles so they reject later mutations. New,
resume, reload, and fork use this transaction. Fork creates a Pi v4 branch copy before
preparation and removes it if candidate preparation fails. Publication validation is the last
fallible step before lifecycle transition. `GenerationShutdownGuard` closes the current generation
when shutdown returns or is cancelled, while candidate activation commits generation-external
state before awaiting `session_start`. The lifecycle APIs expose only forward execution for those
effects. A validation error
therefore drops the prepared candidate and its publication guard while the current generation remains
open. Successful replacement keeps the Pi order `old session_shutdown → new session_start → watch
publication → publication commit`.

`SessionStore` / `SessionHistory` expose `main_branch_snapshot` (backed by
`SessionState::create_main_branch_snapshot_mutations`), a read-only projection
of the active branch, lane pointer, name, and labels into consistently sequenced mutations.
`pi-session-jsonl`'s native v4 import stage (`stage_session_import`) copies exact bytes into a
create-only destination with destination-owned writable permissions, including a complete final line
without a newline or an ignored torn tail, and returns a `pi_session_core::StagedJournal`.
Validation records required tail repair without changing staged bytes, and the shared `JsonlJournal`
writer applies that repair immediately before its first append. Rollback (dropping the uncommitted
`StagedJournal` or `StagedPublicationGuard`) permanently retires the staged writer so retained
`SessionStore` clones cannot reopen a discarded path. Cleanup moves the destination to a
transaction-unique same-directory quarantine name before comparing file identity, removes only the
owned object, and preserves an object installed at the public path.

The first-party `SessionTransferPlugin` owns `/export`, `/import`, and `/share` command policy,
including safe self-contained HTML serialization, path expansion, confirmation, and GitHub
CLI/viewer-URL behavior. JSONL export omits abandoned branches and runtime records and clears
parent-session provenance from the exported header without changing the source log. `/import`
uses `pi_session_jsonl::stage_session_import` (returning `StagedJournal`) rather than a duplicate
codec. A thin plugin-owned `PreparedImport` (`PreparedSessionSwitch`) wrapper splits
`staged.into_parts()` into `(OpenedJournal, StagedPublicationGuard)`, builds a `SessionStore`, and
transfers the log and publication guard into the managed replacement transaction (with zero
`as_any` backend downcasting). The transaction reuses the exact shared `SessionStore`, retains the
publication guard when caller cancellation detaches ongoing work, validates its owned identity after
preparation and before the irreversible lifecycle sequence, drops it on switch cancellation,
preparation failure, or validation failure, and commits it synchronously after the new generation is
published. That validation is the final portable pathname identity observation. An external writer
with parent-directory mutation rights can replace the path during later lifecycle hooks because the
operating systems provide no conditional pathname-to-watch publication primitive. The exact shared
writer identity remains pinned, so later appends reject a mismatched public path without deleting
its replacement. The generic session runtime still opens only validated v4 storage, and the CLI
renders the generic confirmation without switching on transfer command names.

Ordinary managed resume opens the selected native v4 path directly after `session_before_switch`
permits the transition. It does not create a derived destination or replacement-specific notice.
Explicit `/import` validates and stages a native v4 source, retains the publication guard when caller
cancellation detaches ongoing work, validates the owned identity after preparation, and commits only
after the new generation is published. Close, shutdown, cancellation, preparation failure, and
publication validation failure discard the unpublished destination while leaving the source unchanged.


This ownership is a deliberate Rust plugin-first decomposition of Pi's
`core/session-export.ts` and `core/agent-session-runtime.ts::importFromJsonl`. It preserves the
existing Rust v4 wire format, lazy session materialization, and resume event ordering. Rust callers
use `pi_session_jsonl::stage_session_import` for the shared staging transaction and
`pi_plugin_session_transfer::export::export_branch` for transfer presentation; interactive imports
remain `/import` commands.

## Scheduled tasks

`pi-plugin-schedule` is a first-party feature over the same managed isolated-session capability.
`SchedulePlugin` registers the typed `schedule` tool and `/schedule` command;
The same `SchedulePlugin` owns a cancellable, generation-local worker activated only by
`session_start` and joined during `session_shutdown`. A single factory registration in `pi-coding`
supplies both callback families. Factories never start timers or open task storage. Failed preparation keeps the old
worker; successful reload cancels/records active work before retiring its context and starts a
fresh worker in the new `session_start`. Child launch waits for the manager's registration gate.
There is no scheduler binary, fourth plugin lifecycle, OS cron
installation, or scheduling policy in `pi-core`/`pi-session`.

Task definitions and execution records live together in the plugin-owned, versioned
`<agent-dir>/schedule/jobs.json` or trusted `<cwd>/.pi/schedule/jobs.json`. Project trust gates all
project schedule reads and writes. Job listing and management remain cwd-scoped; dispatch requires
the currently open session's complete workspace to match the saved workspace.
One-shots, fixed intervals, and five-field cron with explicit IANA timezones are durable;
an idle primary session claims due work, while isolated origins cannot manage schedules or start
workers. Creation snapshots model/thinking/tools; request-time credentials and the host's current
capability ceiling remain authoritative. Every dispatch creates a fresh managed session, preserving
ordinary resource/plugin construction and lazy Pi v4 persistence without copying parent history.
Semantic notices carry results through the existing frontend stream; the plugin never writes stdout.

An OS metadata lock and atomic file replacement commit a consumed occurrence and its running record
before dispatch. A per-job OS lock spans execution and terminal recording across processes/windows.
Missed windows coalesce; claiming advances the next occurrence rather than replaying a backlog.
An orphaned attempt becomes `unknown` only after acquiring its run lock, and its effects are never
automatically replayed. Shutdown/timeout abort and drain a child before releasing the lock; an
unconfirmed cancellation pauses the job. Terminal history/output are bounded independently of the
normal isolated-session transcripts. All workers stop with their Pi processes. This is a deliberate
Rust product addition inspired by Hermes, using upstream Pi's resource-start/shutdown contract from
`legacy/pi/packages/coding-agent/docs/extensions.md`.

The generic isolated-session launch path owns cancellation until it returns a control handle.
If it is dropped during child preparation or `session_start`, any activation that has begun finishes
under the manager lifecycle guard and the newly registered but unclaimed child is then closed. Once
the prompt has started, dropping the launch aborts that unclaimed prompt while preserving its managed
cleanup path, including when a scheduler's generation is shutting down. This is generic child
ownership, not knowledge of the scheduling plugin, and does not change native ABI or Pi v4 records.

## Computer Use

Computer Use connects the normal Pi agent loop to the official `cua-driver mcp` stdio
server through `pi-plugin-mcp`. Cua owns desktop/browser observation, input, batching and
its daemon/session protocol. Pi owns model selection, tool execution, cancellation and the
ordinary transcript. There is no nested task agent, candidate compiler, separate decision
model, or in-process Cua SDK dependency. See [Computer Use setup](../plugins/features/pi-plugin-mcp/README.md#cua-driver).

The server is configured in the existing global or trusted-project `mcp.json`; its official
tool schemas become `mcp__cua_driver__*` when the configured name is `cua-driver`. Default
codemode exposure supplies a server directory; scripts inspect the schemas and negotiated instructions
through `describeNamespace`. Explicit direct exposure declares the schemas to the model and adds
namespace instructions to provider requests. The official `get_guide` tool provides details on demand, without
copying or translating Cua's workflow into Pi-owned actions. Mutating or unannotated MCP
tools run sequentially; tools explicitly annotated read-only may run in parallel. These are
generic MCP rules, not switches on Cua tool names.

A persistent MCP transport lets Cua manage its implicit session. Retiring the transport
cleans up that session; a replacement generation prepares a new connection through the
existing MCP lifecycle. Pi does not create trusted embedded-host sessions on a public daemon
connection. On macOS the installed Cua app retains OS grants and owns the desktop daemon.
The model observes the actual result before reporting completion; a successful tool response
alone does not prove the user's goal was achieved. Cancellation is best effort and does not
undo a delivered desktop action.

This deliberately replaces the former `gui_task`, `/computer`, `computerUse` settings and
`Features::computer_use` ceiling. Old settings remain unknown JSON fields if left on disk;
they neither enable desktop tools nor select a decision model. Existing session records are
not rewritten. Cua now follows ordinary MCP configuration trust, tool selection and session
inheritance, including the fact that `Features::none()` does not disable explicitly configured
MCP servers. To disable it, disable or remove its MCP entry and reload the session.

## Event ordering

```text
agent_start
turn_start
message_start/end(user)
message_start/end(custom*)       `before_agent_start` registration order
message_start/update*/end(assistant)
tool_execution_start*      source order
tool_execution_update*     may interleave
tool_execution_end*        completion order
message_start/end(tool)     source order
turn_end
... next turn ...
agent_end
agent_settled                     session-owned; after all automatic continuation
```

Listeners execute and settle in subscription order. Low-level Agent idle state is published only after `agent_end` listeners finish. Product settled state is published only after every `agent_settled` plugin callback finishes; callback failures are diagnostic and do not suppress that event. Durable journal commits (`SessionStore` write-ahead `materialize`/`append`, including `ToolIntentSink` pre-execution `StepAttempt`/`ToolStarted` records) complete before `SessionState::apply` and product event publication.

## Current validation

The workspace includes an end-to-end test where two delay tools complete in reverse order. It proves:

- provider and tools were plugin-registered;
- tool completion events use completion order;
- tool-result transcript entries use source order;
- the next provider request sees source-ordered tool results;
- Agent returns to idle.

Runtime fault isolation, transport resilience, and diagnostic observability are additionally enforced across layers:

- **Panic containment and terminal recovery:** `pi-plugin` wraps synchronous and polled asynchronous Agent, Session, Boundary, and Provider callbacks in `catch_unwind` (`PluginDiagnostic`), `ToolScheduler` converts panics in `prepare_arguments`, `validate_arguments`, and `execute` into structured `ToolResult` errors while preserving `tool_call`/`tool_result` pairing, `pi-runtime` isolates panicking slash commands as `RuntimeError::Command`, and `apps/pi-cli` installs a process-wide atomic panic hook that restores raw/alternate-screen terminal state before delegating to the panic printer.
- **Transport timeouts and generative invariants:** `ReqwestTransportConfig` separates TCP connect timeout (default 30s), OS TCP keepalive (default 30s), initial header timeout, and per-chunk `stream_idle_timeout` (`PI_HTTP_STREAM_IDLE_TIMEOUT_SECS`, default 90s remote when `timeout` is unset). Property-based (`proptest`) suites verify arbitrary chunk splits in `SseDecoder`, interrupted/malformed tool-argument events in `StreamAssembler`, and arbitrary torn-tail/branch/compact/fork sequences in `SessionState`, `SessionStore`, and `Session`, alongside a 1,000-turn `SessionManager` soak and file-descriptor leak gate (`soak_stability`).
- **Flight-recorder telemetry and `pi doctor`:** `pi-telemetry` keeps its default feature set strictly zero-disk; opting into the `flight-recorder` feature (enabled by `pi-coding` and `pi-cli`) adds `FlightRecorderSink`, which maintains a bounded in-memory ring buffer and lazily writes size-rotated, credential-scrubbed JSONL spans below `<agent-dir>/logs/telemetry.jsonl`. `ProductSessionFactory` gates the recorder off until `bind_generation` confirms `generation.history().is_persistent()` (unless overridden by `PI_TELEMETRY_LOG=1`), keeping `--no-session` runs strictly disk-free. `pi doctor [--json]` inspects host native ABI/build fingerprints, storage locks, installed native plugins, offline auth readiness, workspace session integrity, and recent error spans without network calls or secret exposure.

## Next milestones

1. Add publisher signatures, Git/OCI sources, update/rollback, and CAS garbage collection to the
   native package manager.
2. Continue current-Pi conformance at product seams with deterministic regressions before
   adding broader provider and terminal compatibility coverage.

## Desktop skill-file management

Settings → Skills is a deliberate Desktop management addition, not a Pi terminal UI
compatibility claim. `pi-coding::skills::desktop_skill_library` prepares a disk catalog
without creating a session or initializing memory/provider/native plugin code. It shares
`runtime_skill_options` with generation construction, uses the existing project trust
service and scoped settings, and reads only already-installed package skill resources
through `pi-js-package-manager::installed_skill_paths` (no install scripts or network).
The global view excludes project resources; an untrusted project view keeps them hidden
and cannot create/import project skills. The effective agent directory and Hermes roots
come from their existing owners. A trust-store read may acquire its existing lock.

`pi-plugin-skills::management::SkillLibrary` owns file discovery, validation and mutation
beside the existing skill parser/collision policy. Diagnostics remain visible as editable
file rows. The Tauri Adapter exposes fresh list/read and create/import/save/trash operations,
serializes management requests off the async executor, and keeps file management separate from the
live session's `command_specs()` used for completion. React owns only presentation and transient drafts.
Browsing does not invoke activity observers or update Curator metadata.

Editing preserves the complete source (including unknown frontmatter), checks a SHA-256
revision before atomic replacement, and preserves file permissions. These optimistic
checks detect normal editor conflicts; they are not a filesystem sandbox or a guarantee
against an adversarial process racing filesystem operations. New/imported packages never
replace an existing destination. Import copies either a complete skill directory or one
Markdown document, rejects symlinks and special files, and is bounded to 2048 entries /
32 MiB (documents 2 MiB). Management refuses mutations through symlink paths; such skills
remain viewable/copyable. Package deletion moves the package to the OS Trash, while a
standalone Markdown or configured library-root document moves only that file. It never
silently falls back to permanent deletion. Curator provenance is not rewritten to disguise
manual changes; Hermes' existing external-change protection remains authoritative.

Save/create/import/delete update disk and the settings list only, never mutate an active
runtime generation. The settings UI warns that existing sessions are not refreshed and
recommends restart/new conversation. A general Desktop generation reload UI remains separate.
The panel uses the existing Settings shell, theme tokens, list/button styles and i18n;
leaving settings, switching sections or discarding a dirty draft requires confirmation.


## Shared plugin UI

`pi-plugin` defines `UiNode` trees, `UiSurfaceFrame` documents, interactions and one `UiCommand`
transport envelope, without a Ratatui dependency. ABI 33 adds custom mouse requests/results and
retained component identities. ABI 32 adds overlay placement/visibility,
focus release and per-region painted bounds/focus snapshots. ABI 31 adds the `Custom` leaf and ordered
`CustomInput` events for plugin-drawn content. ABI 30 separates surface lifecycle, product
presentation and host-operation commands. Semantic controls remain the default; the Node host
also adapts upstream `Component.render(width)` through `PiComponentAdapter`. It pins one
`@earendil-works/pi-tui` dependency and resolves both supported Pi package scopes to that instance.
The upstream terminal loop is never started. Supported interfaces and remaining differences are
described in [plugin UI](plugin-ui.md).

Availability is a property of the complete presentation adapter, not the mode label alone:
`hasUI` is true for TUI mode with an installed `PluginUiBridge`, and for RPC mode with a bridge
that supports semantic confirmation. The stdio RPC bridge supports confirmations, selection, text
input, multiline editing, notifications, status, text widgets, titles and editor replacement,
including startup hooks. It does not enable declarative
terminal surfaces. Print, JSON and ACP report UI unavailable.

Semantic dialogs are separate from declarative surfaces. `PluginUiBridge::dialog` answers typed
requests for both Rust and JavaScript plugins; `None` means unsupported and `Cancelled` means the
user dismissed the dialog. Existing confirmation-only frontends retain their `confirm` and
`supports_confirm` implementations through the default dialog adapter. `UiContext::can_confirm`
reports that capability. A dismissed or failed confirmation is a refusal. Without a bridge,
confirmations in non-TUI modes resolve to no. Legacy Pi likewise leaves arbitrary custom terminal
components, component widgets, headers and footers inactive in RPC mode.

`apps/pi-cli::tui::extensions::surface` owns layout, focus, per-node editing/selection/scroll state,
completion selection, terminal input and rendering for both Rust and JavaScript plugins. Input and
Editor reuse `ComposerInput`, Select/completions reuse `SelectionList`, and Markdown uses the app's
Rust Markdown renderer. Node IDs preserve local state through document updates; a different ID or
kind mounts fresh state. For semantic controls, ordinary typing, cursor movement, focus and
scrolling run locally even while a plugin callback is busy. The bridge emits semantic
change/submit/activate/cancel/shortcut notifications after applying input. Queued changes coalesce;
submissions retain their order. A `Custom` component owns its internal editing state in JS and
receives encoded keyboard/paste events through `CustomInput`; its interaction requires a Node
round trip. Rust still owns region focus, clipping, composition and physical terminal output.

Mounted Custom nodes opt into mouse input independently of keyboard interaction. Their
`instanceId` identifies a retained component across rendered revisions and changes on replacement.
The surface's private mouse Module hit-tests the painted, clipped rectangles while retaining the
unclipped content origins, including scroll offsets. It sends cell-based `CustomMouse` requests;
the owner answers each request with a correlated `MouseResult`. The adapter also answers discarded
requests as cancelled. Only a matching live owner, request and component may apply a reply;
an intervening focus change cannot be overwritten by a late focus request.

Rust owns press/release/click synthesis, consecutive click counts, capture, overlay occlusion and
global focus. `PiComponentAdapter` delegates nested hit testing to the pinned Pi components and
retains nested targets behind opaque IDs, including the keyboard-delegating container. A handled
press keeps its target through release; capture also routes input outside its bounds, where local
coordinates may be negative. Ordinary content reflow preserves the original gesture transform:
selecting a setting can change its description height before release. Declined events use native controls and then app fallback subject to
modal boundaries. An event awaiting a reply never starts app selection or scrolling speculatively.
Widget/header/footer factories use this same adapter without acquiring keyboard focus on mount.

The terminal loop keeps rendering and processing product events while ordered pointer/keyboard
input waits for a mouse result. Ctrl+C/Ctrl+D remain available. The pending input queue is bounded
at 1024 events; a two-second deadline, overflow, hiding, replacement, retirement,
terminal focus loss, resize or terminal takeover cancels the affected gesture. Cancelled
mouse input is not replayed as an app click, and stale replies are ignored. These cancellation and
deadline rules are deliberate host behavior for the asynchronous bridge; Pi's component callback
itself remains synchronous. High-frequency events retain their order rather than being silently
coalesced. Mouse callbacks are available in mounted regions, not transcript-only renderers.

The CLI keeps the complete presentation implementation under `tui/extensions/`: `bridge` adapts
generation capabilities into the frontend channel, `surface` owns protocol state and reduces each
request to an optional product `Effect`, `host` owns physical terminal/OS operations, `startup`
temporarily drives the same surface before session activation, and `graphics`/`transcript` are
private rendering implementations. Startup and the normal run loop never interpret
`UiCommand` independently; both consume `surface::Effect`, so owner admission, wake, focus,
close and retirement policy have one implementation.

`UiSurfaceCommand` contains wake, close, focus, unfocus and mouse-result replies. After owner admission, product commands
leave the surface as `Effect::Product { command, .. }` and correlated `UiHostRequest` values
leave as host effects. Product commands are not translated into a second command vocabulary.
Startup applies available presentation changes and defers remaining commands through the same
admission path, so retirement before activation also rejects queued product commands. These
categories describe execution ownership, not a new permission system; callback capabilities and
`hasUI` keep their existing scope. Rust and Node consume one shared valid/invalid command corpus
in `crates/pi-plugin/tests/fixtures/ui-commands.json`, covering channel dispatch, field names,
numeric types, unknown fields and retired-generation rejection at the JS adapter.

Documents are scoped to a surface owner and revision. Equal revisions may only repeat an identical
document; older revisions cannot replace the current tree. Queued interactions remain valid only
while the same region/node/kind survives and are dispatched against the current revision. The JS
adapter also checks the actual sent frame and live mount identity before invoking a callback.
Native callbacks use the same exchange through `UiContext::custom`. Its future owns the component
and closes the surface on completion, cancellation, error, panic or drop. The generation's
`PluginContextEpoch` closes tracked owners at retirement; late owners cannot remount. Failed reload
preparation leaves live UI intact. UI state is transient and is never serialized into session JSONL.

`ExtensionUI` owns mounts and one completion/cancellation path for both `custom(node)` and
`custom(factory)`. The factory defaults to the editor region; `overlay: true` requests an overlay.
`PiComponentAdapter` owns the component, local input target, rendered lines and cursor conversion.
It disposes once, including when an asynchronous factory resolves after cancellation. Component
render/input/mouse errors settle their own custom operation without retiring unrelated mounts.
Mouse results honor `render: false`; explicit render requests and host refreshes still rerender.
`ExtensionTranscript` reuses that adapter within its existing row cache, retains separate call/result
components for `lastComponent`, and invalidates on width changes and explicit redraw requests.
Rows release components on replacement, removal and retirement. There is no additional UI manager,
transport or plugin lifecycle.

Persistent widget/header/footer factories also reuse `PiComponentAdapter`. Factories run once;
refresh/resize rerenders the retained component. Replacement, clearing and retirement dispose it,
and a failing slot is removed without retiring other mounts. `ExtensionFooter` scopes branch
polling/subscriptions to its footer lifetime and reads status/provider data through the generation
context. Custom footers replace automatic status presentation. String-array widgets use the same
styled `Custom` leaf as factories.

Overlay anchors, positions, margins and offsets are resolved by the app against the final viewport
and measured content. Surface owners retain hidden region state while excluding it from input and
painting; hiding also drops its queued interactions. A shared focus target/history restores eligible
regions when an overlay hides or retires, and explicit focus raises its stacking order. Noncapturing
overlays do not take focus when shown. `Unfocus` can restore previous focus, release it to the
composer or target another visible region of the same owner. Rust verifies that the source still
has focus before applying the transfer, so background components cannot steal focus by releasing it.
Both startup and the active loop publish region bounds immediately after painting,
allowing JS handle queries and local component focus appearance to follow Rust state.
The Node host reevaluates dynamic overlay option functions on refresh/resize; this intentionally
extends the current local upstream behavior of evaluating the function only when opening.
Temporary hiding retains the component; permanent handle `hide()` removes the region but leaves
the custom operation pending until `done`, cancellation or retirement, matching upstream lifetime.

Message, entry and tool renderers may return semantic trees or Pi components; Markdown transformers
still return text. `Custom` carries styled lines, optional local cursor coordinates and input flags.
Rust parses SGR styling into cells and clips the pre-laid-out rows without wrapping or executing
their escape sequences. Rust encodes semantic Image and Link nodes from final clipped rectangles;
images use Kitty or iTerm protocols with alt text on unsupported terminals. Arbitrary JS terminal
control, upstream editor subclasses and the complete upstream theme engine remain unsupported.

The rich searchable multi-selector is a `UiNodeKind::MultiSelect` control in this same runtime.
`UiContext::multi_select` and `ctx.ui.multiSelect` are wrappers around `custom`; there is no
independent multi-selection request channel or app-level prompt state.

Standard select/confirm/input/editor helpers compose the same Panel and control nodes in native
Rust and JavaScript. Matching upstream Pi, they mount inline in the `Editor` region framed by
theme-colored top/bottom `DynamicBorder` lines (keeping the transcript above and footer below
visible), separate multiline descriptions from the title, and include keyboard hints. Explicit
`{ overlay: true }` custom components mount in the `Overlay` placement and retain centered rounded
borders, padding, and a dimmed modal backdrop. Input and result semantics are unchanged.

The app services the same channel during `session_start`, before the session frontend exists,
then transfers the component state, pending events and input decoder to the full TUI. The native
input stream retains Unicode, IME/bracketed paste and fragmented terminal-reply decoding. As a
deliberate `pi-rs` product divergence from upstream Pi (which hides the hardware cursor by default
in favor of an SGR 7 reverse-video software cursor), the TUI enables the real terminal hardware
cursor by default when `settings.showHardwareCursor` is unset so terminals with edge background
bleed (such as Ghostty's default `window-padding-color = extend`) do not stretch a column-0
reverse-video cell into the left window margin; explicit `showHardwareCursor: false` or
`PI_HARDWARE_CURSOR=0` still opts back into the software cursor. Only
focused `Custom` nodes receive reconstructed key/paste sequences; terminal replies remain local.
Rust owns title, progress/program status, clipboard,
suspend and external editor execution, including terminal restore/reacquisition. Built-in
light/dark/system palette selection affects the shared renderer. Editor configuration stays in
Rust; JS generation preparation no longer receives theme paths or external-editor configuration.
Print and JSON use inactive UI defaults. RPC supports semantic confirmation, selection, text input,
multiline editing and notifications.
The CLI TUI is currently the renderer for declarative surfaces and Pi terminal components;
other frontends need their own surface adapter before enabling those operations.

### Semantic transcript Presentation IR, First-Class Ratatui TUI Plugin SDK, and Activity channel (ABI 40 / ABI 43)

Complementing the interactive `UiSurfaceFrame` protocol above (which serves mounted JS widgets,
dialogs, overlays, and legacy Pi JS components), **ABI 40** introduced a stateless,
frontend-agnostic transcript presentation layer and generic background activity channel, and
**ABI 42 / ABI 43** established a two-tier UI plugin architecture separating cross-frontend semantic IR
from first-class Rust Ratatui TUI plugins:

- **Stateless `Presentation` IR (`pi-plugin::presentation`):** Plugins describe tool cards and
  custom-message cards as pure semantic trees (`Presentation { frame, icon, header, body, footer,
  collapsible }`) supporting `FrameStyle` (`Plain`, `Boxed`, vertical `Rail`, `Bordered`),
  `StatusIcon` (`Spinner`, `Symbol`), and `ViewBlock` (`Line`, `Paragraph` with optional head/tail
  truncation, `Markdown`, `Code`, `Diff` with split-pane/context/truncation metadata, recursive
  `Tree`, `Image`, `KeyValues`) with zero Ratatui or ANSI coupling. This IR stays lean and shared
  across CLI, Desktop, and JavaScript extensions. `ToolPresentationContext` carries read-only call
  arguments, results, optional `fallback_detail` / pre-execution `preview` payloads,
  `ActivityLookup`, and user `PresentationPreferences` (`density`, `icon_set`). Colors use
  `StyleColor::Semantic`, theme-customizable `StyleColor::Slot { key, fallback }` (resolved
  against optional `"slots"` in custom `theme.json`, with automatic semantic fallback and
  256-color quantization), or `StyleColor::Rgb`.
- **Opt-in Ratatui TUI Plugin SDK (`pi-plugin`, `features = ["ratatui"]`, Ratatui ABI 4):** Default-off feature
  backed directly by `ratatui-core` + `ratatui-widgets` (zero `crossterm` or OS terminal I/O;
  default builds of `pi-plugin`, `pi-runtime`, `pi-plugin-manager`, `pi-plugin-tidy`,
  `pi-plugin-starline`, `pi`,
  `pi-coding`, `pi-session`, and `pi-eval` remain 100% `ratatui-core`-free). Plugins implement
  the companion `TuiPlugin` trait alongside `Plugin` without altering any core trait layout or
  vtable, registering composable hooks into an immutable generation-local `TuiRegistry` (stored in
  `FrozenRegistries` via a feature-independent type-erased slot). Every `TuiRegistry` dispatch seam
  isolates plugin panics via `std::panic::catch_unwind` and exposes split
  `transcript_revision()` vs `region_revision()` stamps so region-only updates do not invalidate
  transcript caches:
  - `TranscriptMiddleware` (full-transcript layout composition, folding, grouping, custom gaps,
    declarative `TuiSpotHover` / click `TuiSpot` hit-testing returning `TuiEffect`, full
    `TuiLifecycleEvent` observation, `state_revision()` + `item_dynamic_stamp()` cache keys, and
    `next_repaint_in_ms` / `TuiRepaintHandle` async repaint wakeups),
  - `ToolWidgetRenderer` & `MessageWidgetRenderer` (composable direct-Ratatui tool/message cards
    with stock fallback),
  - `MarkdownMiddleware` (`preprocess`, `transform_inline`, `render_code_block`, `decorate_blockquote`),
  - `TuiCopyFilter` (post-processing screen selection copies, e.g. stripping box borders),
  - `TuiRegionWidget` (direct `&mut Buffer` rendering into `Header`, `AboveEditor`, `BelowEditor`,
    and `Footer` host regions alongside JS `ExtensionSurface`, with optional `revision()`,
    `drain_effects()`, `hover_cursor`, `handle_mouse`, and `on_tui_event` lifecycle hooks;
    returning `desired_height == 0` for `Footer` falls back cleanly to the stock Pi footer, and
    the host preserves transient error status rows below active custom `Footer` regions
    automatically),
  - `TuiEditorHint` (optional right-aligned composer top-border hint strings merged with native
    composer hints such as `paste again to expand`),
  - `TuiOverlay` launched asynchronously from commands or region interactions via
    `TuiOverlayLauncher`, declaring `TuiOverlayPlacement::BottomPane` (generic
    `BottomPaneView::PluginOverlay`) or `TuiOverlayPlacement::Popover` (anchored floating bubble
    clamped to terminal bounds, rendered above the composer/footer with declarative
    `PopoverOutsideClick::{DismissAndConsume, DismissAndPassthroughExcept, Ignore}`), receiving
    `handle_key(key, area)`, `handle_paste(text)`, and `hover_cursor`, and returning
    `TuiOverlayUpdate::{Handled, Ignored, Complete, CompleteWithEffect, Cancel, CancelWithEffect}`,
  - Shared chrome helpers in `pi_plugin::ratatui::chrome` (`DISPLAY_MATH_ENVIRONMENTS`,
    `truncate_width`, `paint_line_with_bg`, `centered_window`, `selector_query_matches`, `BoxChars`,
    `clip_scrollable_view_with_offset`).
  - Host services (`TuiHost`) expose host theme tokens, width-aware cached entry/tool rendering,
    Markdown (backed by `StreamingMarkdownCache` when streaming), unified/split diffs honoring
    `DiffRenderRequest::context_lines`, syntax highlighting, LaTeX math rendering, `TuiRepaintHandle`
    wakers, host-owned UI `extension_statuses()`, and scrollable viewport state
    (`TuiHost::{scroll_offset, clip_scrollable_view}`, `TuiLayoutEnv::expanded_tool_max_lines`,
    `TuiScrollRegion` / `ScrollClipMeta` / `ScrollClippedView` on `RenderedView` and `RenderedBlock`)
    using `ratatui-core` types exclusively—without duplicating session or domain metrics in
    `pi-plugin`. `TuiEffect` additionally supports `ResetScroll { key }`, HTTP(S)-only `OpenUrl`,
    draft-preserving `RunCommand` (allowing plugins to invoke `/model`, `/thinking`, `/tree`, etc.
    without hardcoding host view enums in `pi-plugin`), and `RequestRepaintAfterMs` timer repaints.
    `apps/pi-cli` owns `tool_scroll_offsets: HashMap<u64, usize>` (cleared on collapse, `Ctrl+O`,
    `TuiEffect::ResetScroll`, clear, and session rebind), routes mouse-wheel events to hovered
    `TuiScrollRegion`s first (mapping logical rows through `wrapped_row_starts`), and automatically
    chains through to outer transcript scrolling at top/bottom boundaries.
- **Plugin-Owned State, Shared `pi-tui-support`, & Optional Settings Ports (ABI 49 / Ratatui ABI 5):**
  `pi-plugin` stays free of host settings persistence (`PrepareContext` and `CommandContext` carry
  only domain-neutral `Environment`) and free of Coding/Git/Workspace concepts.
  `SessionContext::context_budget()` and `SessionContext::pending_messages()` alongside existing
  `context_usage()` / `entries()` / `header()` / `ModelsContext` capabilities let statusline plugins
  maintain their own session/model/thinking/compaction/usage state directly through standard
  `Plugin` lifecycle hooks. Shared non-ABI utilities for first-party TUI plugins (atomic temp+rename
  JSON settings store, `.git/HEAD` branch probe, token/duration formatting, diff context extraction)
  live in `plugins/tui/pi-tui-support` (`pi-tui-support`, zero `ratatui` dependency). Plugins that
  support persistent preferences (`TidySettingsStore` and `StarlineSettingsStore`) define their own
  domain-neutral port and work purely in memory when no store is injected; built-in `pi-coding`
  (`ratatui` feature) and standalone `cdylib` builds both attach file-backed stores persisting to
  `<agent_dir>/{tidy,starline}.json` and trusted `<cwd>/.pi/{tidy,starline}.json` without leaking
  settings concepts into `pi-plugin` or `pi-settings`.
- **Native `cdylib` Ratatui Plugins (ABI 49 / Ratatui ABI 5):** External dynamic-library plugins enable
  `pi-plugin = { ..., features = ["native", "ratatui"] }` and annotate `impl Plugin` with
  `#[pi_plugin::native_plugin(ratatui)]`, emitting both `pi_plugin_create_v49` (headless fallback)
  and `pi_plugin_create_tui_v49` (constructing `(Arc<dyn Plugin>, Arc<dyn TuiPlugin>)` from one
  shared `Arc<Self>`). `NativePluginDescriptorV1` carries layout-invariant `ratatui_abi_version`
  (`RATATUI_PLUGIN_ABI_VERSION = 5`) and `ratatui_fingerprint` (derived in `crates/pi-plugin/build.rs`
  from `RATATUI_PLUGIN_ABI_VERSION`, `ratatui-core`/`ratatui-widgets` versions, and target/rustc
  metadata) verified by `pi-plugin-manager` before resolving the Ratatui constructor; plain native
  `cdylib` plugins without `ratatui` load cleanly in TUI hosts, and Ratatui `cdylib` plugins load
  cleanly in headless hosts.
- **Composable Presenter middleware chain:** During generation construction, `RegisterContext`
  registers `ToolPresenter` and `MessagePresenter` instances into the frozen `PresentationRegistry`
  (exposed via `PiRuntime::presenters()` and `SessionCatalog::presenters()`). Later-registered
  presenters run first and receive a `next: &dyn Fn() -> Option<Presentation>` continuation,
  allowing third-party plugins to replace, wrap, or transform another plugin's IR (for example
  swapping `FrameStyle` or attaching badges) without forking the owning plugin. Presenters declare
  `subscribes_to_activities()` (`false` by default) so frontends keep settled static tool cards
  cached across spinner ticks while live activity-backed cards update smoothly.
- **Generic `Activity` push channel & Cooperative Task Suspension (`pi-plugin::activity`, `pi-agent`, `pi-session`):**
  Feature plugins publish and clear domain-neutral `ActivitySnapshot` records through
  `SessionContext::publish_activity` / `clear_activity`, including `ActivityStatus::Suspending`
  (`is_in_flight = true, is_spinning = true`) and `ActivityStatus::Suspended` (`is_in_flight = true,
  is_spinning = false`). `AgentLoop` supports cooperative safepoint suspension via `SuspendSignal`
  and `ToolCallPatch::suspend` (`ToolCallSuspend`): in-flight sibling tools settle cleanly with zero
  dangling `ToolCall`s, queued `steering`/`follow_up` messages stay frozen (requeued by `Session`
  into `QueueKind::NextRun`), the run settles with `AgentLoopStop::Suspended` and Pi v4
  `OperationOutcome::Completed` (zero schema changes), and callers resume in place via
  `Session::continue_suspended` or `IsolatedSessionHandle::continue_suspended`. Both
  `pi-plugin-subagents` (`pause_agent` / `resume_agent` and `/subagents:suspend` /
  `/subagents:resume`) and `pi-daemon`'s `ApprovalGatePlugin` use this single suspension primitive.
  On Unix TUI suspension (`Ctrl+Z` / `UiHostOperation::Suspend`), `apps/pi-cli` coordinates with
  `pi_shell::suspend_active_shell_groups()` / `resume_shell_groups()` via an RAII resume guard so
  active `pi-shell` child process groups freeze and resume alongside the TUI without touching
  `pi-mcp` stdio servers or detached helpers.
  `Session` (via internal `Generation`) stores the current activity table in `AgentSessionSnapshot::activities`
  and broadcasts `AgentSessionEvent::ActivityUpdated` / `ActivityRemoved` to every attached frontend.
  For managed child sessions, `IsolatedSessionHandle::subscribe_progress()` exposes a read-only
  `IsolatedSessionProgressSubscription` backed by weak session handles (`WeakSession`) so background
  progress bridges never create shutdown/drop reference cycles.
- **Cooperative Tool Detachment, `LiveRuntimeScope`, & Unified Background Tasks (`pi-core::detach`, `pi-plugin`, `pi-agent`, `pi-session`, `pi-shell`, `pi-tool-support`, `pi-plugin-bash`, `pi-plugin-powershell`, `pi-plugin-codemode`, `pi-coding`, `pi-plugin-starline`, `apps/pi-cli`):**
  Execution control separates three orthogonal signals: `AbortSignal` (destructive kill/cancel),
  `SuspendSignal` (run-level safepoint pause freezing queues), and `DetachSignal` (`DetachHandle` /
  `DetachSignal` in `pi-core`, carried on `ToolContext::detach_signal()` alongside
  `ToolContext::is_nested()`). Triggering `Session::detach_active_tools()` /
  `Agent::detach_active_tools()` (bound to `Ctrl+B` / `AppAction::BackgroundTask` /
  `"app.task.background"` in `apps/pi-cli`) signals only the active tool batch without aborting work
  or freezing `steering`/`follow_up` queues: detach-capable tools reserve background capacity, call
  `DetachSignal::acknowledge_detached()`, and settle an immediate normal `ToolResult` (zero dangling
  Pi v4 `ToolCall`s); unstarted later calls in sequential or multi-wave parallel batches settle with
  an explicit skipped `ToolResult`, and queued steering messages drain immediately on the next turn.
  Nested tool execution (`InvocationNestedExecutor`, e.g., inside `codemode`) always receives
  `DetachSignal::none()` and `is_nested() == true`.
  - **First-class `LiveRuntimeScope` & `/reload` barrier (`pi-session`, `pi-plugin`, `pi-agent`):**
    `pi-session` upgrades `LiveRuntimeScopeId` into a live conversation scope (`LiveRuntimeScope`)
    with `ScopePhase::{Pending, Live(Arc<Generation>), Reloading, Closed}`, a unified `scope_abort`
    cancellation tree, and a `ScopeActivityMirror` injected into `Generation` before activation
    (preserving `src/runtime/` → `src/management/` boundary isolation). Ordinary single-generation
    `SessionContext` / `ModelsContext` / `UiContext` handles still strictly retire via
    `PluginContextEpoch::retire()`. Long-lived user-session background managers upgrade via
    `SessionContext::upgrade_to_scope()` → `ScopeContext::{scope_id, scope_signal, resolve_live}`.
    On `SessionShutdownReason::Reload`, `SessionSlot` transitions `Live(G1)` → `Reloading` before
    shutting down `G1`, inherits active `ActivitySnapshot`s directly into `G2`'s initial
    `AgentSessionEventHub` snapshot (zero TUI flicker), and enters `Live(G2)` strictly after `G2`
    completes `session_start` activation and slot publication—waking any waiting `resolve_live()`
    calls onto `G2` with zero `Retired` errors while releasing `G1`'s registries. Failed reloads
    roll back without leaving `Live(G1)`; `Quit | New | Resume | Fork` and slot drop immediately
    close the scope, abort `scope_abort`, and clear activities.
  - **Detached nested execution & generation rebinding (`pi-plugin`, `pi-agent`):**
    `ToolContext::detach_nested_lifetime(bg_abort)` transfers `InvocationLifetime` ownership into a
    `DetachedNestedGuard` (skipping `ToolScheduler`'s post-execution `close()/settle()`), mutes and
    drops foreground `NestedEvents`, switches both in-flight and future nested cancellation sources
    from foreground `run_signal` to `bg_abort` via a `watch::Sender<AbortSignal>`, materializes the
    launch-time `allowed` tool whitelist, drops `G1` registries/driver immediately, and resolves new
    nested tool invocations dynamically through `Agent`'s `LiveTargetResolver` (implemented by
    `LiveRuntimeScope`) while pinning launch `Environment` (`cwd`/`WorkspaceSnapshot`) and launch
    tool permissions (new tools added on reload stay denied; tools removed on reload fail clearly).
  - **Unified `BackgroundTaskRegistry` & `BackgroundTasksPlugin` (`pi-tool-support`):**
    Shell (`bash`/`powershell`) and `codemode` background tasks share one generation-surviving
    `Arc<BackgroundTaskRegistry>` (owned by `ProductSessionFactory`) with monotonic IDs (`bg-1`,
    …), RAII `SlotReservation` concurrency capping (default `8`), `ScopeContext::resolve_live()`
    completion delivery behind `CompletionDispatcher`, one unified AI tool `bg_task`
    (`list`/`status`/`stop`), zero-token slash commands `/tasks` and `/bg` (`list`/`stop`/`log`),
    and `BackgroundTaskSettledPresenter` for bounded `custom_type: "background_task_settled"` push
    notifications (<= 30 lines / <= 4 KiB tail, `trigger_turn: Some(true)`, suppressed on manual or
    tool stop). Starline's Activities pill/popover (`"shell" | "codemode"`), Tidy activity groups,
    `present_shell_tool`, and `CodemodePresenter` all render live linked activities.
  - **Detachable shell ownership (`pi-shell`, `pi-plugin-bash`, `pi-plugin-powershell`):**
    `execute_detachable` and `execute_configured_detachable` return
    `ShellOutcome::{Completed(ShellResult), Detached(Box<DetachedShell>)}`, transferring the live
    `ProcessTree` (preserving Unix `ACTIVE_SHELL_PGIDS`), rolling `OutputCapture` temp log, and
    remaining timeout budget to a background worker registered in `BackgroundTaskRegistry`.
  - **Top-level `codemode` detachment (`pi-plugin-codemode`):**
    Bare `CodemodeTool` / `CodemodeOptions::default()` (`background_tasks: false`) does not enable
    detachment. When enabled in primary user TUI/RPC sessions, `codemode`
    accepts optional `background?: boolean` (JSON parameter or `// @options: {"background": true}`)
    with a 1500ms startup probe and responds to mid-execution `DetachSignal` (`Ctrl+B`). Handoff
    waits for the current VM job and is deferred while replaying. Detaching atomically swaps the
    VM's admission reservation from
    `FOREGROUND_WORKERS` (default `2`) to `BACKGROUND_WORKERS` (default `4`,
    `PI_CODEMODE_MAX_BACKGROUND_WORKERS`) to prevent foreground starvation, severs the foreground
    `Esc` `CancelRelay`, deletes the active `CodemodeReplayLog`, enforces a default `1h` (`3600s`,
    `PI_CODEMODE_MAX_BACKGROUND_TIMEOUT_SECS`) background timeout cap when unspecified, streams
    `console`/`text`/`[call]` lines to `pi-codemode-*.log`, and resolves `models.*`,
    `store::persist_with_session`, and post-detach `SessionContext::record_usage` through
    `ScopeContext::resolve_live()` across `/reload`.
  - **Deliberate `legacy/pi` divergence & Phase 2 reserved seams:** Bare `BashTool`,
    `PowerShellTool`, and default `CodemodeOptions` do not enable background execution by default.
    Configured background execution is gated in `ProductSessionFactory` to
    `!is_subagent && matches!(presentation_mode, PresentationMode::Tui | PresentationMode::Rpc)`.
    Isolated `Subagent` sessions, single-shot `Print`/`Json` modes, and `domains/daemon` keep
    `background_tasks: false` (strictly synchronous) while `DetachSignal`, `CompletionDispatcher`,
    and options gates preserve clean opt-in seams for future external-wake / daemon Inbox routing.
- **User display & composer preferences (`pi-settings` & `/settings`):** `presentationDensity`
  (`comfortable` / `compact`), `presentationIconSet` (`unicode` / `ascii`), `expandedToolMaxLines`
  (`0..=500`, default `24`, `0` = unlimited, additionally viewport-clamped to
  `max(6, transcript_budget_height / 2)` for stock Pi and Ratatui plugin expanded tools), and
  `pasteCollapseLines` (`0` = off, `2..=10` custom threshold, default `11` matching Pi's `>10`
  lines / `>1000` chars rule) persist in `settings.json` and are editable interactively in
  `/settings`. Native composer paste collapse folds large pastes into Pi-compatible
  `[paste #N +L lines]` / `[paste #N C chars]` placeholders (skipping path-like single-line
  pastes), arms re-paste in-place expansion with a top-border `paste again to expand` hint, and
  expands all placeholders on submit, follow-up, external editor (`Ctrl+G`), dequeue, and history
  navigation.
- **Plugin-first ownership & thin `apps/pi-cli` shell:** `pi-plugin-subagents` owns its
  `SubagentPresenter` and child progress observation. All nine built-in coding tool plugins and
  feature tool plugins own their own `ToolPresenter` implementations (aggregated in
  `pi_coding::builtin_tool_presenters()`). `apps/pi-cli` is a thin, plugin-agnostic terminal shell
  owning terminal setup, alternate-screen/OSC management, width-aware transcript caching,
  `Presentation` IR rendering, `TuiHost` / `TuiOverlayHost` / `TuiEffect` execution, and generic
  `BottomPaneView::PluginOverlay` hosting—with zero plugin-specific (`tidy_*`, subagent, etc.)
  rendering code in `apps/pi-cli`.
- **Self-contained Tidy plugin (`plugins/tui/pi-plugin-tidy`):** First-party Ratatui plugin
  wired into `pi-coding` strictly behind `features = ["ratatui"]` (default `enabled: false` in
  `<agent_dir>/tidy.json` + trusted `<cwd>/.pi/tidy.json`, toggled via `/tidy on|off` or `/tidy`
  interactive settings overlay; yields automatically to an external native `"tidy"` plugin or a JS
  extension claiming `/tidy` while disabled, with zero tidy schema in `pi-settings`, zero tidy code
  in `apps/pi-cli`, and zero dependency in headless `pi-coding` / `pi-eval` / `pi-daemon`). Under
  default features (zero `ratatui-core`), it exposes pure config/icons/clean-copy/highlighting/diff/
  nested-call helpers and headless `/tidy` commands; an optional `tidy-cdylib` example
  (`features = ["native"]`) preserves native `cdylib` export parity. Under `features = ["ratatui"]`
  (enabled by `apps/pi-cli` and `bindings/pi-napi` via `pi-coding/ratatui`), `TidyPlugin`
  implements `TuiPlugin` to own all `rail`/`frame` chrome (spanning the full transcript content
  width with zero redundant outer margin and mapping `outputPad` `0`/`1` symmetrically to inner
  horizontal card padding),
  vertical rhythm, side-by-side split diffs, Markdown/LaTeX transforms, inline hex color swatches,
  ruled code blocks and blockquote copy chips, 3-level tool & carrier-thinking groups with pinned
  tools and background job status, whole-turn folding (`collapseTurns`) with continuous open-turn
  rails derived from durable run summaries (Ratatui ABI 7), mouse hover
  `TuiSpot`s (OSC 22 pointer), full-buffer `TuiCopyFilter`, `/tidy turn [number|last]`, scoped
  `/tidy [global|project] ...` subcommands with smart project-override default resolution, and the
  live-preview 30-setting `/tidy` / `/tidy settings` `TuiOverlay` with inline `Tab` scope switching.
  Tool-result timestamps capture each tool's execution completion, independently of the
  source-ordered result-message delivery. Tidy anchors measured durations at completion and
  unions overlapping intervals without counting time spent waiting after a tool intent.
  Legacy results stamped at batch start fall back to intent start plus measured duration.
- **Self-contained Starline plugin (`plugins/tui/pi-plugin-starline`):** First-party Ratatui
  plugin wired into `pi-coding` behind `features = ["ratatui"]` alongside `pi-plugin-tidy` (default
  `enabled: false` in `<agent_dir>/starline.json` + trusted `<cwd>/.pi/starline.json`; toggled via
  `/starline on|off` or `/starline` interactive settings overlay; yields automatically to an
  external native `"starline"` plugin or a JS extension claiming `/starline` while disabled, with
  zero Starline code in `apps/pi-cli` and zero dependency in headless `pi-coding` / `pi-eval` /
  `pi-daemon`). Under default features (zero `ratatui-core`), it owns config decoding,
  `StarlineSettingsStore` / `FileStarlineSettingsStore`, self-contained session/model/thinking/
  compaction/usage/TPS state tracking via standard `Plugin` lifecycle hooks (`session_start`,
  `model_select`, `thinking_level_select`, `session_info_changed`, `session_*compact*`,
  `session_tree`, `agent_start`, `message_end`, `tool_execution_end`, `agent_settled`) plus
  canonical billed-usage reads via `SessionContext::usage()` (including tool-result, summary, and
  out-of-band adjustment records) and live `TuiLifecycleEvent::UsageRecorded` updates (Ratatui ABI
  6), fast
  `.git/HEAD` + debounced non-blocking Git/runtime background probes, and `/starline` commands; an
  optional `starline-cdylib` example (`features = ["native"]`) preserves native `cdylib` export
  parity. Under `features = ["ratatui"]`, `StarlinePlugin` implements `TuiPlugin` on the same shared `Arc<Self>`
  to render a Starship-style clickable pill `Footer` (`model`, `thinking`, `cwd`, `git`, `runtime`,
  `context`, `cost`, `queue`, `subagents`, `tps`, `session`, `duration`,
  `extension_statuses`) with OSC 22 hover pointers, `TuiEffect::RunCommand` navigation, anchored
  `TuiOverlayPlacement::Popover` detail cards (`model`, `thinking`, `context` breakdown via
  `SessionContext::context_budget()`, `git` working-tree status, `queue` via
  `SessionContext::pending_messages()`, `subagents`, `tps` throughput history), optional
  `TuiEditorHint`, and a live-preview `/starline` settings overlay; JS `ExtensionSurface` custom
  footers still take precedence when a legacy JS footer extension is active. Native Rust plugins
  also project keyed footer status pills into `ExtensionSurface` via `UiNotification::Status { key,
  text }` without domain-specific coupling in `apps/pi-cli`.
- **Self-contained spend budget gate (`plugins/features/pi-plugin-budget`):** Protects paid API
  allowances across interactive sessions, subagents, compactions, and unattended daemon wakes using
  only standard `Plugin` hooks (ABI 47: `input`, `turn_start` + `session.abort()`, `turn_end` +
  `continue_run: Some(false)`, `message_end`, `session_start`, `session_before_compact` /
  `session_compact`, `session_before_tree` / `session_tree`) and `/budget`, with zero changes to
  `pi-plugin` ABI or `pi-settings`. Configuration lives in `<agent_dir>/budget.json` (`0600` on
  Unix, content-hash hot-reloaded across processes, explicit `[start, end]` cycles with calendar-month
  anchor-preserving `autoRenew` plus optional sliding pacing windows) and durable accounting lives in
  `<agent_dir>/budget.db` (`0600`, SQLite WAL, `BEGIN IMMEDIATE`). OAuth/flat-rate subscription
  providers (`github-copilot`, `openai-codex`, `kimi-coding`, `anthropic-oauth`, and dynamic
  `"type": "oauth"` entries in `<agent_dir>/auth.json`) are excluded from `global` pools unless
  explicitly configured under `providers.<id>`. `ProductSessionFactory` shares one lazy
  `BudgetService::from_agent_dir` across parent and isolated subagent sessions (skipping built-in
  registration if loaded as a native `cdylib`), while `DaemonSessionRunner` attaches a
  deduplicated `OutboundLevel::Digest` owner alert sink on `DurableOutbox` and tags daemon ledger
  events with `origin = "daemon"`.
- **JavaScript Presentation IR middleware bridge (`UiSurfaceSnapshot` / `UiSurfaceFrame`):**
  JS extensions can register declarative presenters via `pi.registerToolPresenter({ matches, present })`,
  `pi.registerMessagePresenter({ matches, present })`, or an inline `present` callback on
  `pi.registerTool(...)`. During async transcript snapshots, Rust projects each item's
  `PresentationPreferences`, live `activity`, and Rust-computed `basePresentation` into
  `UiTranscriptItem.payload` (`UiSurfaceSnapshot::presentation_preferences` also carries active user
  preferences). Inside Node.js, matching JS presenters execute in reverse registration order with a
  synchronous `next()` continuation whose innermost step returns a deep clone of Rust's
  `basePresentation`, then return validated `Presentation` JSON on `UiTranscriptRender.presentation`
  (coexisting with legacy `UiTranscriptRender.root` / `renderCall` / `renderResult` /
  `registerMessageRenderer`). Rust renders JS-returned `Presentation` IR through the exact same
  `tui::presentation` pipeline—including `"slots"` theme overrides, 256-color quantization, OSC-8
  hyperlinks, and local 10fps `StatusIcon::Spinner` animation—with zero blocking IPC in TUI draw
  frames. This is a deliberate Rust architecture improvement over legacy Pi's direct
  string-returning tool renderers.

## Always-On daemon and Channel plugins

The Always-On daemon is split into an independent domain under `domains/daemon/` with two
workspace crates (`pi-daemon-kernel` and `pi-daemon`) so external touchpoints (IM bots, loopback
webhooks, cron/alarm triggers, and attached local TUIs) share durable queuing, unattended
guardrails, Lean Wakeup memory, and notification policy while consuming zero LLM tokens and zero
idle session RAM between discrete wakes:

- **Inward dependency boundary & Sleep-Run composition:** `domains/daemon/kernel`
  (`pi-daemon-kernel`) depends only on `pi-core`, `pi-plugin` (`features = ["channel"]`),
  `pi-utils`, bundled `rusqlite` WAL, `fs2`, and `axum`—never on `pi-coding` or `pi-workspace`,
  while `domains/coding` (`pi-coding`) has zero `pi-daemon` or `pi-daemon-kernel` edges (both
  directions enforced by `crates/pi/tests/dependency_graph.rs`). `pi-daemon-kernel` owns
  `storage/`, `inbox/`, `timers/`, `signals/`, `memory/`, `permissions/`, `outbox/`, and
  `runtime/` (defining the `DaemonSessionHost` port and NDJSON IPC DTOs `pi_daemon_kernel::ipc`). `domains/daemon`
  (`pi-daemon`) re-exports `pi_daemon_kernel::*` and implements `DaemonSessionHost` on
  `host::DaemonSessionRunner` (preserving `CodingDaemonSessionRunner` as a compatibility alias),
  starting Owner sessions in `<agent_dir>/daemon/home`, running strictly native-Rust-only (skipping
  configured JavaScript extensions with a one-time diagnostic warning rather than failing background
  wakes), and evicting idle `Session`s from memory after a 5-minute `idle_ttl`
  (`DEFAULT_DAEMON_SESSION_IDLE_TTL`) while preserving their Pi v4 `.jsonl` journals and
  `.thread.json` / `.workspace.json` sidecars on disk for seamless rehydration. `apps/pi-cli`
  composes `DaemonEngine`, `DaemonSessionRunner`, `GlobalTimerTicker` (`CodingTimerSource`), and
  `ChannelPluginDriver` behind
  `pi daemon <start|run|service|status|stop|reload|pair|handoff|worktree|dream|logs|doctor|signals>`,
  `pi approve`, and `pi reject`. `@pi-rs/cli` (`packages/pi`) forwards `daemon`, `attach`,
  `approve`, and `reject` directly to the native `pi` binary (or NAPI `runPi` with a disabled
  callback) without booting the Node `ExtensionHost`.
- **Private directory guard, exclusive locking, crash supervisor, single-writer logging & OS services:**
  `PrivateDaemonDir::open` enforces single-OS-user isolation on `<agent_dir>/daemon/` (`0700`
  directories, `0600` files), rejecting `/`, `$HOME`, `..` traversal, symlinks, and
  group/world-writable directories, and acquires a non-blocking exclusive `fs2` lock on
  `daemon.lock` *before* touching `daemon.sock` or `state.db`. Only after holding `daemon.lock`
  does `DaemonEngine::bind` unlink any stale `daemon.sock` left behind by an abnormal `SIGKILL`,
  bind a fresh `UnixListener` (`0600`), and call `DurableInbox::recover_orphaned_claims` so
  interrupted `claimed` wakes transition back to `pending` with `recovered_from_crash = true`. On
  clean shutdown, `daemon.sock` is unlinked before `daemon.lock` is released. `DaemonLogWriter`
  (`domains/daemon/kernel/src/storage/log_writer.rs`) provides single-process rotating (`10 MiB`
  default, up to `3` archives `daemon.log.1..3`, `0600`) and secret-redacting (`redact_sensitive_text`)
  logging across `DaemonSessionRunner`, `DaemonEngine`, `OutboxDispatcher`, and
  `ChannelRuntimeContext::log` (`ChannelLogSink`), consumed read-only without acquiring `daemon.lock`
  by `pi daemon logs [-n <lines>] [-f|--follow]` (tracking `(dev, ino)` + byte offset across
  rotation/truncation) and `pi daemon doctor [--online] [--json]` (7 offline checks including
  `signals.json` permissions/schema + optional live
  `probe_connectivity`, using `DaemonStore::inspect_readonly` and `SqliteBudgetStore::open_readonly`
  so diagnosis runs cleanly while the daemon is live). `run_supervisor` supervises the daemon worker
  with `1s, 2s, 4s, 8s, 16s, 30s` exponential backoff (resetting after a `60s` healthy uptime window)
  and halts immediately without restarting on clean shutdown, `DaemonError::AlreadyRunning`,
  `DaemonError::InsecurePath`, or `DaemonError::FatalStorage` (`EXIT_FATAL_STORAGE = 78`).
  `pi daemon service <install|uninstall|start|restart|status>` manages dual-platform user services:
  macOS `launchd` (`~/Library/LaunchAgents/io.pi-rs.daemon[.short-hash].plist` with
  `--service-managed` capturing fatal exit codes `64`/`75`/`77`/`78` into redacted `0600`
  `service-error.txt` and exiting `0` to halt `KeepAlive` cleanly) and Linux `systemd --user`
  (`~/.config/systemd/user/pi-daemon[-short-hash].service` with `RestartPreventExitStatus=64 75 77 78`
  and `loginctl` Linger diagnostics); `pi daemon start` delegates to the installed OS service unless
  `--direct` is passed.
- **Five Always-On primitives (`<agent_dir>/daemon/state.db`, SQLite WAL schema v5):**
  1. **`DurableInbox` & `PairingService`:** Intercepts one-time 6-digit owner pairing codes (`10m`
     TTL, `5`-guess lockout), recomputes `sender.is_verified_owner` exclusively from authoritative
     `owner_pairings` in `state.db` (dropping unallowlisted non-owner messages before any session
     boots), enforces 24-hour `(channel_id, dedupe_key)` idempotency, 15-second `coalesce_key`
     burst alert batching, claim-time contiguous same-thread `Prompt` backlog coalescing (up to
     `MAX_COALESCED_PROMPTS = 16`, never reordering past `ApprovalDecision`, `Control`, `Alert`,
     `TimerWake`, or signal wakes) plus optional idle-thread `daemon.promptDebounceMs` coalescing,
     user-selectable `MidRunPromptMode` (`batch` [default] vs `steer`, toggleable via global
     `settings.json`, `/steer-mode`, or `/panel`, with one-shot `/steer <text>` override and
     residual-steer reconciliation), and guarantees at most one active `InboxClaim` per `ThreadKey`
     within `DaemonEngine`'s bounded `max_concurrent_runs` pool (default `4`).
  2. **Dual-mode timers (`GlobalTimerTicker` + `DueTimerSource`):** Unifies user cron/interval
     schedules (`pi-plugin-schedule` via `CodingTimerSource`, retaining per-job OS `flock` handles
     inside `TimerJobLease` until claim execution settles) with agent-scheduled bounded `follow_up`
     alarms (`FOLLOW_UP_DEPTH_METADATA_KEY` on `Environment`, capped at `max_chain_depth = 8` and
     reset to `0` on any human `Prompt` or `ApprovalDecision`).
  3. **Lean Wakeup Wiki memory, `wiki_note_save`, `checkpoint_save`, & Three-Phase Dynamic Dreaming (`WikiMemoryStore`, `DreamService`, `dreaming_runner`, `dreaming_sandbox`):**
     `DaemonHomeMemory` retains `0700`/`0600` `<agent_dir>/daemon/home/instructions.md` (and optional playbooks), while `WikiMemoryStore` (`<agent_dir>/memory/wiki-store/`, auto-migrating legacy `daemon/home/{index.md, notes/}` losslessly into `rev-000001` on first startup without touching `instructions.md`) owns all Always-On Wiki knowledge. `DaemonSessionRunner` disables `pi-plugin-memory-hermes` (`features.memory = false`), reshapes the base system prompt into a lean Always-On prefix (freezing `<daemon_runtime>`, sanitized `SOUL.md`, `USER.md`, and `instructions.md` for Prefix Cache stability), and dynamically appends the live read-only Wiki `index.md` (bounded `<= maxIndexBytes`), pending `inbox-notes/`, and 48h Outbox/`TaskCheckpoint` context on every wake. Published Wiki revisions are strictly read-only in online sessions (readable even inside `read_only` workspaces); Owner sessions record durable notes into `inbox-notes/` via `wiki_note_save` (disabled in `Plan` mode and during untrusted signal wakes), while `instructions.md` remains constitutionally hard-denied on background wakes. Models persist progress before sleeping via `checkpoint_save` (`task_checkpoints` in `state.db`). Background Dreaming delegates Three-Gate evaluation, unified `<store_dir>/dream-state.json` persistence, and ephemeral Map-Reduce execution directly to `pi-plugin-memory`'s `DreamService` (`Gate 1`: time/idle/empty-inbox/cooldown/60s throttle + Daemon `AutoDreamGate`; `Gate 2`: non-empty `inbox-notes/` OR `unanalyzed + analyzed_pending_reduce >= minSessions`; `Gate 3`: `.dream.lock` & no `pending_review` in `review` mode), running an ephemeral (`SessionPersistenceConfig::Ephemeral`, zero `.jsonl` persisted), zero-shell (`AnalyzerSandboxPlugin` / `OrganizerSandboxPlugin` with zero `bash`/`powershell`/`codemode`/`outbox_send`/`schedule`/`workspace_enter`) three-phase Map → Global Reduce → Deterministic Verification & Auto-Repair (`index.md` ceiling, relative Markdown link check with at most 1 repair turn, linear-time secret hard-reject) → Atomic Publish pipeline with two-phase `cursors.json` resume across mid-batch `BudgetService` aborts; `DaemonDreamObserver` handles daemon-only side effects (>7d `task_checkpoints` pruning, redacted logs, and `auto` Digest + `[↩ 回滚]` or `review` `[✅ 应用更新]` / `[❌ 丢弃]` Feishu ControlPanel cards with Owner auth).
  4. **Lazy managed Git worktrees (`ManagedWorktreeService` + `workspace_enter`):** Lightweight Q&A
     wakes stay in `<agent_dir>/daemon/home` with zero Git overhead. Calling `workspace_enter`
     promotes an Owner session into `read_only` or `isolated_worktree` mode
     (`<agent_dir>/daemon/worktrees/<workspace>/<short-id>` on branch `pi/<short-id>`), dynamically
     rebinding `ToolContext` and blocking writes in `read_only` mode or on secondary live roots in
     multi-root workspaces. `prune_clean_idle` removes clean idle worktrees while strictly
     preserving any worktree with uncommitted/untracked changes or unmerged commits ahead of its
     base commit.
  5. **0-token deferred permissions, declarative rules, `AsyncRiskClassifier`, & `ApprovalGrant`s
     (`UnattendedPolicy`, `PermissionRuleSet`, `PermissionConfig`, `RiskClassifier`,
     `AsyncRiskClassifier`, `ApprovalService`, `ApprovalGatePlugin`):** Combines Claude Code-style
     orthogonal `OwnerPermissionMode` (`default`, `accept-edits`, `auto` [default], `plan`,
     `dont-ask`, `bypass`), additive `settings.json` `permissions` rules (`deny` > `ask` > `allow`,
     where project `.pi/settings.json` overlays require project trust, merge additively, and can
     never drop global `deny`/`ask`, escalate `defaultMode`, or weaken global `autoClassifier`),
     permanent built-in high-risk `ask` guardrails (`rm -rf`, `git push`, `git worktree remove`,
     `git branch -D`, `sudo`, sensitive credential paths, writes to
     `~/.pi/agent/{workspaces,models,settings,signals}.json`, `curl | sh`), and an optional
     async context-aware cheap-model `AsyncRiskClassifier` (`DaemonLlmRiskClassifier`, configured
     via global `permissions.autoClassifier.{enabled, model, timeoutMs}`). In direct-Owner `Auto`
     mode, read-only tools/shell, allowlisted rules/build commands, and `isolated_worktree` source
     edits bypass the classifier at 0 latency; only ambiguous side-effect calls (non-readonly
     unallowlisted `bash` and out-of-worktree file writes) invoke
     `context.session.complete(DirectCompletionRequest, signal)` with `thinking_level = Off` and
     bounded output tokens (`<= 128`), memoized per `(run_id, tool_call_id)` across `tool_result`
     sibling lookahead and `tool_call`, skipped when an explicit `ApprovalGrant` already matches,
     monotonic (never widening `codemode` or mutating MCP tools), and strictly Fail-Closed to
     `DeferForApproval` on timeout, provider error, or unparseable output. Compound shell commands
     are evaluated asymmetrically (`deny`/`ask` and
     high-risk guardrails inspect every sub-segment and command substitution; `allow` rules fail
     closed on unquoted compound operators and non-`/dev/null` redirections). Background wakes
     always hard-deny standing `schedule` mutations, clamp `bypass` to `auto`, and keep conservative
     `default` fallbacks. When an unattended run defers (and no live `InlineApprover` is attached),
     `ApprovalGatePlugin` blocks tool execution, persists a valid `ToolResult`, sets
     `terminate = true` on `ToolResultPatch` so the agent loop stops at **0 extra LLM turns**,
     records a `TaskCheckpoint` and `PendingApproval`, and enqueues an `ApprovalRequest` Outbox
     card. Resolving the approval (via IM button or `pi approve <id>` / `--remember` / `pi reject <id>`)
     either mints a short-lived (`15m`), single-use `ApprovalGrant` bound to `(session_id,
     tool_name, canonical_args_hash)` or—for safe non-high-risk calls via `ApproveForSession`—
     atomically persists the suggested narrow rule into global `settings.json` `permissions.allow`
     through an injected `RulePersister` callback and hot-updates active sessions immediately.
  6. **`DurableOutbox` & 48h anti-nag ledger (`OutboxDispatcher`, `RunOutboxContext`):** Enforces
     Silent Runs (`ReplyPolicy::SilentUnlessActionable` emits nothing unless `outbox_send` was
     called), personal `QuietHoursConfig` holding and digest-merging `Digest`/`Progress` deliveries
     while letting `DirectReply`, `Urgent`, and `ApprovalRequest` bypass immediately,
     `LocalRetained` settlement when no owner route is paired, lease-protected retry backoff,
     persisted `control_panel_json` (SQLite v4 on `outbox_items`) for declarative control-panel
     deliveries, and a `<3,500`-byte 48-hour rolling notification + `TaskCheckpoint` prompt summary
     injected via `before_agent_start` (evicting dead-lettered items so failed alerts are never
     suppressed).
  7. **Orthogonal Proactive Signal Router & Fail-Closed Execution Ceilings (`signals/`,
     `DaemonSessionRunner`):** SQLite schema v5 adds `signal_rule_state`, `signal_card_handoffs`,
     and persisted `signal_policy_json` / `output_target_json` on `inbox_events` and
     `pending_approvals`. `SignalConfig` (`<agent_dir>/signals.json`, `0600`, no symlinks, shallow
     `presets`, bounded compiled regexes, mandatory positive filter unless `allowMatchAll: true`)
     feeds `SignalRouter` in `NotifyingInboxSink::admit` for `InboundKind::ObservedSignal`.
     Non-matching chatter drops with 0 SQLite writes and 0 LLM tokens; first-match wins stops
     even on paused, cooled-down, or daily-capped (`maxWakesPerDay` in local timezone) rules.
     `dispatch: forward` runs a 0-Token burst-coalescing fast path directly from `BoundDaemonEngine`
     to `DurableOutbox`; `dispatch: wake` runs in an isolated session thread
     (`ThreadKey::thread("signal", rule_id, Some(coalesce_bucket_id))`) fenced by orthogonal
     `SignalExecutionPolicy` ceilings (`intersect_permission_mode`, global `permissions.allow`
     ignored, optional rule-scoped `ceiling.allowReadOnly`—union-merged from `presets` and `rules`,
     fail-fast validated to forbid mutating/side-effect/orchestration tools, bare wildcards, and
     shell compound/substitution/redirection injection, and evaluated at Step 6b of
     `UnattendedPolicy::evaluate` strictly after constitutional guards, global/signal `deny`/`ask`,
     non-worktree write fences, `wiki_note_save` denial, and Step 6 high-risk shell guardrails so
     blessed read-only CLIs/MCP tools execute even under `Plan` mode—non-worktree writes
     hard-denied even under `AcceptEdits`, `<agent_dir>/signals.json`
     and `daemon/home/{index.md, notes/**, playbooks/**}` strictly read-only, `channel_thread_context`
     locked to the original `source_thread`, approval cards pinned to `default_owner_route()`
     with `ApproveForSession` omitted and rejected server-side, `<untrusted_signal>` prompt fence,
     and full `ApprovalDecision` ceiling/target restoration across eviction and restart). Delivering
     an `ownerDm` signal report or approval card records `(owner_channel, owner_dm, card_msg_id)`
     in `signal_card_handoffs`; the Owner's first quote-reply in DM atomically executes
     **Transfer & Detach**—migrating session/`.workspace.json`/worktree ownership to the DM
     quoted thread in interactive Owner mode while rotating `coalesce_bucket_id` so subsequent
     group signals stay isolated. Optional per-rule/preset `ceiling.model` (`<provider>/<model_id>`)
     switches signal sessions against the offline model catalog with graceful fallback to the
     default model (manual `/model` overrides keep precedence).
  8. **Zero-Private Ephemeral Guest Facade (`ceiling.isolation: "guest"`, `match.guestMentionBot: true`,
     `guest_sandbox.rs`):** Opt-in per-group non-Owner `@Bot` responses run inside a physically
     isolated, ephemeral Guest sandbox without bumping `CHANNEL_PLUGIN_ABI_VERSION` (v5) or SQLite
     `SCHEMA_VERSION` (v5). Config loading fails fast unless `isolation: "guest"` pairs with
     `dispatch: wake`, `permissionMode: plan`, `workspaceAccess: none`, `workspace: None`,
     `allowReadOnly: []`, `outputTarget: sourceThread`, `replyPolicy: alwaysReport`, and
     `playbook.skill: None` (omitted `outputTarget`/`replyPolicy` default to `sourceThread` /
     `alwaysReport` for Guest rules; `guestMentionBot: true` requires `isolation: "guest"` and
     forbids `senderKind: botOnly`; optional `ceiling.escalateToRule` must target an enabled,
     non-self `Standard` + `Wake` + `OwnerDm` rule). External `ObservedSignal` payloads can never
     spoof `guestMentionBot: true`: only `NotifyingInboxSink` after `PairingService` classifies a
     group `InboundKind::Prompt` as `NotOwner` (in both `Batch` and `Steer` modes, excluding 6-digit
     pairing codes and P2P DMs) calls `SignalRouter::route_guest_bot_mention` (returning a
     `guest-signal:` receipt prefix so `pi-plugin-feishu` `follow_up_without_mention` never
     activates Guest threads or non-Owner replies), while `pi-plugin-feishu` enriches human `@Bot`
     `ChannelPrincipal.display_name` via `ChatMemberNameCache`. `DaemonSessionRunner` preloads and
     validates any configured `playbook.file` fail-closed before calling the LLM, then executes
     Guest claims on a dedicated stripped `guest_manager` (`Features::none()`,
     `discover_native_plugins = false`, `discover_prompt_resources = false`, `trust_override =
     Some(false)`, zero extensions, MCP, skills, prompt templates, or workspace config, empty
     `0700` `daemon/guest-sandbox` cwd, `CreateSessionOptions::ephemeral()` writing zero
     `.jsonl`/`.thread.json`/`.workspace.json` files and hidden from `list_sessions` and Dreaming
     Wiki). `GuestSessionPlugin` replaces the entire system prompt infallibly via
     `RunSystemPrompt::without_section_updates().with_text(...)` (zero
     `USER.md`/`SOUL.md`/`instructions.md`/Wiki/Outbox/`SYSTEM.md`/`AGENTS.md` leaks; optional
     preloaded public `playbook.file`/`playbook.instructions` only), activates only
     `["channel_thread_context", "escalate_to_owner"]` (with `channel_thread_context` locked to
     `source_thread`), and hard-blocks all other tool calls in `tool_call`. `escalate_to_owner`
     enforces a 1-per-turn atomic cap, never returns Owner data or target rule IDs, invokes
     `SignalRouter::dispatch_escalated_rule` when `escalateToRule` is configured (respecting
     target pause/cooldown/daily cap), and gracefully falls back to a 0-Token `OwnerDm` card when
     unconfigured or when the target rule is unavailable.
- **Strict single-owner admission:** Every channel message from an unpaired or non-owner principal
  is dropped silently at `DurableInbox` admission by default (0 LLM tokens, 0 sessions, 0 pending
  approvals); P2P strangers, control commands, and unconfigured groups remain strictly blocked,
  while explicitly whitelisted groups with `match.guestMentionBot: true` + `ceiling.isolation:
  "guest"` route non-owner `@Bot` prompts solely into the zero-private ephemeral Guest sandbox
  (Owner `@Bot` in the same group retains full interactive Owner routing, and 6-digit pairing codes
  continue to pair).
- **`ChannelPlugin` & `ChannelPluginDriver` (Native ABI 47 / Channel ABI 5):** Touchpoint adapters
  (`LocalWebhookChannelPlugin` serving Bearer-authenticated loopback `POST /v1/signals/{source}`
  alongside backward-compatible `POST /v1/inbox/{source}`, first-party `pi-plugin-feishu`, and
  external native `cdylib` plugins such as Slack/Telegram) implement `pi_plugin::channel::ChannelPlugin`
  (`NativePluginKind::Channel = 3`, `CHANNEL_PLUGIN_ABI_VERSION = 5` adding
  `InboundKind::ObservedSignal` and per-channel `watch_groups` support on top of ABI 4 `ControlPanel`
  IR, `ControlAction::{Command, PanelAction}`, `InboxReceipt::sync_reply`, `OutboundDelivery::control_panel`,
  `ChannelCapabilities::control_panel`, and `ChannelLogSink` / `ChannelRuntimeContext::log`, ABI 3
  `ApproveForSession`, ABI 2 `OutboundAttachment`, `pi_channel_plugin_create_v47`,
  `#[pi_plugin::channel]` / `#[pi_plugin::channel_plugin]`). `ChannelPluginDriver` snapshots the
  active immutable generation `Arc` lock-free across `.await` for `deliver`, `update_live_progress`,
  and `read_thread_context`, while `swap_generation` (`pi daemon reload`) validates the complete
  replacement generation before draining retiring connections. Standalone `pi-cli` session runtimes
  skip `Channel` plugins completely at zero cost.
- **Synchronous zero-Token control panel path (`ControlPanel` & `DaemonSessionRunner::handle_control_action`):**
  `DaemonEngine` intercepts `InboundKind::Control { action: ControlAction::Command | PanelAction }`
  for verified owners *before* enqueueing to `DurableInbox` or booting an LLM session, invoking
  `DaemonSessionHost::handle_control_action` with `DaemonControlContext` (zero LLM tokens, works even
  while budget-blocked or queued). `domains/daemon/src/host/control_panel.rs` serves `/panel`,
  `/status`, `/mode`, `/model` (offline via `pi_coding::load_offline_model_catalog`), `/workspace`
  (read-only preset switching), `/budget` (`BudgetService`), `/dream [force]`, `/approvals`, `/jobs`
  (read-only `pi-plugin-schedule` listing), `/signals` (`panel:view("signals")` + Owner-only
  `panel:signal_toggle` persisted in `SignalRuleStore` without mutating `signals.json`, capped at 6
  priority toggle buttons with CLI hint), and `/help`, returning a `ControlReply { toast,
  updated_panel, fallback_markdown }` synchronously within `<3s` for `card.action.trigger` callbacks
  or enqueueing a `DirectReply` carrying `OutboundDelivery::control_panel` (`outbox_items.control_panel_json`).
- **First-party pure-Rust Feishu/Lark channel (`domains/daemon/plugins/channels/pi-plugin-feishu`) & host bridges:**
  - **Pure outbound WebSocket long-connection (`pbbp2`):** `FeishuChannelPlugin` negotiates WSS
    endpoints via `POST /callback/ws/endpoint`, speaks a zero-`protoc` protobuf v3 `pbbp2` wire codec
    with multi-fragment reassembly, `ping`/`pong` keepalive, immediate reconnect on pong timeout
    before falling back to exponential backoff (and `2 × PingInterval` stale-connection detection
    triggering fresh endpoint handshakes), `< 3s` event/card ACKs, `ChannelLogSink` structured
    diagnostics, `probe_connectivity` (redacted `tenant_access_token` + `bot/v3/info` +
    `/callback/ws/endpoint` readiness probe), and graceful cancel-drain on `pi daemon reload`.
    `FeishuChannelPlugin` depends strictly on `pi-plugin` (`features = ["channel"]`) and standard
    HTTP/WS crates (never `pi-daemon` or `pi-coding`), and also supports external `cdylib` packaging
    via `examples/feishu_cdylib.rs` (`--features native`).
  - **1A/2A routing, passive `watch_groups`, Schema 2.0 `/panel` cards & 3s synchronous card callbacks:** P2P messages default
    to the main session and fork on `root_id`; group messages verify `@Bot` against cached
    `bot_open_id` (`GET /bot/v3/info`) and reply with `reply_in_thread: true`. For groups listed in
    `FeishuOptions.watch_groups`, non-`@Bot` messages (including third-party app bots carrying
    `app_id` / `open_id` / `user_id`) pass fail-closed self-loop checks (ignoring self `app_id`,
    cached `bot_open_id`, or unidentifiable `app` senders), extract text/`post`/simplified+Schema-2.0
    `interactive` cards via shared `extract_interactive_card_title_and_body`, and emit
    `InboundKind::ObservedSignal` while preserving interactive `@Bot` priority for humans. For
    human senders in `watch_groups` and `read_thread_context`, a shared bounded
    `ChatMemberNameCache` (`src/members.rs`, 10-minute TTL, 64-chat cap, passive mention harvesting
    + `GET /open-apis/im/v1/chats/:chat_id/members` with 400ms inbound WS-ACK budget and negative
    caching on missing-scope `403`/`99991671`/`99991672`/`99991679`) enriches
    `ChannelPrincipal.display_name` with graceful degradation to `ou_xxx`. When
    `read_thread_context` targets an `om_*` anchor in a non-topic group that is a standalone
    top-level message (`root_id == None && parent_id == None`) with zero replies, it falls back to
    the anchor plus preceding same-chat messages up to `limit` in chronological order (stopping
    pagination early once buffered) while preserving strict thread filtering for real threads and
    empty results for unknown anchors. Inbound slash
    shortcuts (`/panel`, `/status`, `/mode`, `/model`, `/workspace`, `/budget`, `/dream`,
    `/approvals`, `/jobs`, `/signals`, `/help`, `/stop`, `/adopt <id>`) bypass LLM queuing via
    `InboundKind::Control`, `build_control_panel_card_json` renders `ControlPanel` IR into Schema 2.0
    `column_set` / `select_static` cards, and `card.action.trigger` handles both Schema 2.0 approval
    buttons (`Approve` / `Reject` / embedded `revise_form`), live Stop buttons, and `kind: "panel"`
    callbacks synchronously within 3s, returning warning-only toasts without mutating the card on
    non-owner clicks (`receipt.ignored`) or busy threads and updating the panel card in-place on
    owner decisions.
  - **CardKit v1 streaming + `PATCH` auto-fallback & lossless 300ms live progress bridge:**
    `DaemonEngine` taps a lossless unbounded channel from `DaemonLiveEvent`s into a 300ms throttled
    bridge driving `ChannelPluginDriver::update_live_progress` (immediately flushing terminal
    `AwaitingApproval`/`Completed`/`Failed`/`Interrupted` transitions). `FeishuChannelPlugin` creates
    CardKit v1 Schema 2.0 streaming cards (`streaming_mode: true`) with per-thread monotonic
    `sequence` updates, >28KB UTF-8/code-fence safe Markdown chunking, and unconditional
    `PATCH /cardkit/v1/cards/:id/settings` (`streaming_mode: false`) close on every exit path;
    `FeishuCardMode::Auto` latches a transparent fallback to `PATCH /im/v1/messages/:id` on
    `403`/`99991672` missing-scope errors. `NotifyingInboxSink` also automatically enqueues a
    `DirectReply` confirmation receipt whenever `AdmitOutcome::Paired` binds a new owner.
  - **Bidirectional attachments & `OutboxSendTool` security fence:** Inbound images (`image` /
    multi-image `post`) and files download with a 1.2s fast-path ACK budget (and bounded async
    fallback) into `0700`/`0600` `<agent_dir>/daemon/attachments/feishu/<message_id>/` (7-day
    startup GC; SQLite `state.db` stores only local paths, never raw image bytes). `DaemonSessionRunner`
    loads staged images via `pi-media` into `SessionInput.images` and includes local path hints for
    non-image files. Outbound attachments (`outbox_send` `path`) are fenced at the host: Owner
    sessions canonicalize paths against active workspace / worktree / `daemon/attachments` / temp
    roots and block sensitive paths (`~/.ssh`, `~/.aws`, `auth.json`, `mcp-auth.json`,
    `channels.json`, `state.db`, `.env*`) before uploading via `POST /im/v1/images` (embedded `img`
    in card) or `POST /im/v1/files` (follow-up `file` message).
  - **`<agent_dir>/channels.json` + `<agent_dir>/signals.json` (`0600`), `watch_groups` sync & atomic reload (`apps/pi-cli`):**
    `apps/pi-cli` loads `<agent_dir>/channels.json` and `<agent_dir>/signals.json` inside
    `ChannelDiscoveryConfig` (rejecting symlinks, non-regular files, and Unix modes with
    `mode & 0o077 != 0`, auto-deriving `FeishuOptions.watch_groups` via
    `SignalConfig::watch_conversations_for_channel`, defaulting `attachment_dir` to
    `<agent_dir>/daemon/attachments/feishu`, and falling back to
    `FEISHU_APP_ID`/`FEISHU_APP_SECRET`/`FEISHU_DOMAIN`/`FEISHU_CARD_MODE` when no `"feishu"`
    section is configured). During `IpcRequest::Reload` (`pi daemon reload`), candidate channels
    and candidate `SignalConfig` are validated and staged *before* `ChannelPluginDriver::swap_generation`;
    live `SignalRouter` and `watch_groups` commit only after swap succeeds, guaranteeing atomic
    rollback with zero split-brain on any validation or plugin error.
- **`daemon.sock` NDJSON streaming & takeover seam:** Beyond management requests (`Status`,
  `Reload`, `Stop`, `Pair`, `Approve`, `Reject`, `Revise`, `Handoff`, `WorktreeList`,
  `WorktreePrune`, `TriggerDream`, `ListSignals`, `SetSignalPaused`), `daemon.sock` serves `ListSessions`, `SubscribeSession` (streaming an initial
  `DaemonSessionSnapshot` followed by live `TextDelta`, `MessageAdded`, `ToolStart`, `ToolEnd`,
  `ApprovalRequested`, `ApprovalResolved`, `RunStarted`, and `RunFinished` frames until client
  detach), `SteerSession`, `InterruptSession`, and `ReleaseSessionLease` (aborting/awaiting any
  in-flight turn and closing the daemon's live session lease to hand back `{ session_id,
  session_jsonl_path, cwd, worktree_path, branch }` for race-free local `--resume` takeover).
