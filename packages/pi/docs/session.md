# Session history, runtime and management

`Session` supports the `context_edit`, `turn_end`, and `agent_before_settle` behavior from
`legacy/pi/packages/coding-agent`. Native plugins use the same session transaction as JavaScript
extensions. These features require a session; a standalone `Agent` has no durable journal and its
`turn_end` callback remains observational.

## Module ownership

| Module / Crate | Location | Responsibility |
| --- | --- | --- |
| Session Core | [`crates/pi-session-core`](https://github.com/pi-rs-community/pi-rs/blob/HEAD/crates/pi-session-core/README.md) | zero-disk, zero-tokio v4 values, pure JSONL codec, `SessionState` / `ValidatedBatch` tree & lanes, projection, pure recovery reduction, async `SessionJournal` / `SessionRepository` / `OpenedJournal` / `StagedJournal` / `StagedPublicationGuard`, `CommitDurability`, `SessionLocation`, `InMemorySessionRepository` |
| Session Runtime | `crates/pi-session/src/store.rs`, `src/runtime/` | cancel-safe write-ahead async `SessionStore`, crate-private `Generation` (`LifecyclePhase`, `SessionLifecycle`, `RunFlags`, `SessionConfigState`), read-only `GenerationHandle` / `WeakGenerationHandle`, activity, delivery, configuration, context, compaction, provider-delegated error classification, and events |
| Session Management | `crates/pi-session/src/management/` | `SessionManager`, `SessionManagerError`, `Session`, `WeakSession`, grouped borrow handles (`SessionConfig`, `SessionQueue`, `SessionNavigation`, `SessionCompaction`, `IsolatedSessions`), `RepositorySessionFactory`, `SessionReplacement`, child lifetime, and cross-generation observation |
| Plugin Adapter | `crates/pi-session/src/plugin/` | `PiPluginContext`, `PluginContextBinding`, generation binding, and async/read model/session/UI capabilities |
| Local JSONL Adapter | [`crates/pi-session-jsonl`](https://github.com/pi-rs-community/pi-rs/blob/HEAD/crates/pi-session-jsonl/README.md) | optional local `.jsonl` async `JsonlJournal` (`SyncPolicy::{Strict, Boundary}`), `JsonlSessionRepo`, and `stage_session_import` |

`pi-session` is strictly zero-disk and re-exports `pi-session-core` at the `pi_session` crate root.
Runtime depends on `pi-session-core` and executable `pi-plugin` contracts. Management composes
Runtime; the Plugin Adapter translates capabilities to Runtime/Management operations. Runtime has
zero `runtime/` → `management/` coupling and never imports concrete storage adapters. The
dependency diagram and invariants are in
[the architecture guide](https://github.com/pi-rs-community/pi-rs/blob/HEAD/docs/architecture.md#session-modules).

`pi_session::SessionStore` owns a session's recorded history behind a cancel-safe, write-ahead async
journal writer with non-blocking `RwLock` reads (readers never wait on journal I/O). Commits run on
the store's Tokio executor so caller cancellation never leaves external storage ahead of memory.
Deferred persistent journals materialize lazily on the first user or assistant message
(`SessionState::has_conversation` / `ValidatedBatch::contains_conversation`), passing the header and
complete backlog to `SessionJournal::materialize(&header, &backlog)`; write failures roll back
without advancing in-memory state. Subsequent appends carry a `CommitDurability` hint (`Durable` for
assistant responses, side-effecting tool boundaries, and operation completion; `Buffered` for
intermediate turn/lifecycle records), and `SessionStore::sync()` flushes any buffered writes on
graceful close or eviction (allowing storage adapters like `pi-session-jsonl`'s
`SyncPolicy::Boundary` to coalesce `fsync` at turn boundaries while preserving process-crash
durability). `SessionHistory` provides its read-only view, `SessionDocument`
holds a complete history snapshot, and `SessionLocation` (`Ephemeral`, `Memory`, `File`, `Opaque`)
classifies storage location and deduplication identity. Direct storage operations return
`HistoryError`; product operations use `SessionError` (`SessionError::from` crosses the seam).
`ForkPosition` lives in `pi-core` and remains available through its plugin/session re-exports.
Neither change alters serialized v4 or plugin messages.

## Session entry points

Product hosts create sessions with `SessionManager::create_session(CreateSessionOptions)` and open
them with `SessionManager::open_session(source, OpenSessionOptions)`. Creation options choose the
persistence target via `SessionPersistenceConfig::{Ephemeral, Journal, Repository}`
(`CreateSessionOptions::ephemeral()`, `journal(...)`, `repository()`), optional ID, durable header
`metadata`, top-level header `wire_fields` (for example Pi v4 `"cwd"` supplied by Coding via
`pi-workspace`), and transient `SessionGenerationOverlay`. Live session transitions via
`Session::new_session(NewSessionOptions)` delegate storage and header allocation through
`SessionGenerationFactory::allocate_new_session` (defaulting to
`SessionPersistenceConfig::Repository` when `SessionGenerationFactory::session_repository()` is
configured), while explicit-target replacement uses `Session::replace_session(CreateSessionOptions)`.
Opening accepts any locator implementing `IntoSessionLocator` (`String`, `&str`, `PathBuf`, etc.,
resolved by `SessionGenerationFactory::open_session_store` / `RepositorySessionFactory`),
`SessionSource::Opened(OpenedJournal)`, or `SessionSource::Store(SessionStore)`. An already-active
storage key returns its existing `Session` handle; opening options apply only when constructing a
new one. `SessionManager` owns generation preparation, capability binding, activation, and
replacement.

Use `session.prompt(text)` or `session.prompt(SessionInput::new(text).with_images(images))` for
user input. Commands and input hooks run once; the result is `PromptOutcome::Agent`, `Handled`,
or `Queued`. While a durable run accepts messages, unhandled input is queued as steering.
`session.run_messages(messages)` accepts structured messages, skips text preprocessing, and
waits for the full `AgentLoopOutcome`, including settled callbacks. `steer` and `follow_up`
retain their explicit delivery timing.

Independent runtime embeddings can use `Session::ephemeral(runtime, options)`,
`Session::create_standalone(runtime, persistence, options)`,
`Session::open_standalone(runtime, opened, options)`, or `Session::open_store(runtime, store, options)`;
all return activated `Session` handles. Internal `Generation` preparation and activation are
crate-private. Generation factories bind plugin contexts via
`PreparedSessionGeneration::bind_plugin_context(Arc<PiPluginContext>)` and register read-only
pre-activation observer bindings via `PreparedSessionGeneration::bind_generation(FnOnce(GenerationHandle))`
when capabilities or observers must be wired before `session_start` hooks run.

## Grouped borrow handles

`Session` groups domain operations into five lightweight borrow handles whose mutating methods are
all `async fn`:

- `session.config()` → `SessionConfig<'_>`: model/thinking/active-tool selection, queue modes,
  auto-compaction/auto-retry toggles, session name, and settings updates.
- `session.queue()` → `SessionQueue<'_>`: clear, move, cancel, and enqueue structured messages.
- `session.navigation()` → `SessionNavigation<'_>`: tree checkout, branch summaries,
  `edit_context`, `set_label`, custom entries/records/messages, and usage attribution.
- `session.compaction()` → `SessionCompaction<'_>`: manual `compact`, `compact_with_result`,
  explicit compaction append, and compaction abort.
- `session.children()` → `IsolatedSessions<'_>`: launch, restore, wait, send, follow-up, abort,
  and observe managed isolated child sessions.

## Session ownership and read views

Long-lived frontends use `Session::observe()` for the initial `AgentSessionSnapshot` and subsequent
`SessionUpdate` values. `Event` carries an `AgentSessionEvent`, `(epoch, revision)`, and a durable
`run_id` on run-bearing events. The publisher captures that ID; it does not change if another
run starts before delivery. Streaming deltas are correlated by stream or tool call.
`Reset` supplies an authoritative `AgentSessionSnapshot` after replacement or lag. Reload increments the
epoch even when the session ID stays the same. `SessionObservation` handles subscription switching
and revision filtering; frontends own their presentation. `observation.snapshot()` is the baseline
from subscription or the last reset, not a continuously reduced view; `observation.current_generation()`
returns the read-only `GenerationHandle` for that generation, and `session.snapshot()` reads the
latest full snapshot. `recv()` is cancellation-safe and returns `None` after final closure, once
queued final events have been drained. Lag resets state without replaying missed transient events.

Generation-pinned consumers use `session.snapshot()` / `session.subscribe_run()` (returning
`AgentSessionSubscription` yielding `RevisionedAgentSessionEvent`) and remain pinned to that
generation. Refresh on lag and ignore events at or below the snapshot revision. Consumers that
require zero-lag synchronous publication order (such as RPC) install a `SessionEventObserver` via
`Session::observe_events` or `GenerationHandle::observe_events`. Historical messages are shared
through `Arc<Vec<Message>>`; retaining a snapshot preserves completed history while new chunks
update the separate stream handle.

`session.catalog()` (`SessionCatalog`) exposes models, tools, diagnostics, prompt/resource metadata,
and the generation-local `Environment` (`env()`). `session.history()` (`SessionHistory`) exposes
immutable journal records, context, and branch queries. Read the current tool selection from
`session.snapshot().agent.active_tools` and registered tool definitions from
`session.catalog().tool_specs()`. Read-only `GenerationHandle` / `WeakGenerationHandle` values
expose `id`, `location`, `history`, `catalog`, `desired_active_tools`, `is_closed`, and
`observe_events` without exposing mutations, execution, abort, or shutdown. Route changes through
`Session` and its grouped handles; plugin adapters use `session.plugin_context(scope)` for
generation-bound capabilities. Standalone `Agent`, `PiRuntime`, and `SessionStore` remain available
when no product session is needed.

`session.wait_for_idle().await` covers input preparation, Agent execution, retries, compaction,
`agent_before_settle`, and the final settled callbacks/event. It uses the same state as
`session.is_idle()`. A plugin may still deliver to the durable run during `agent_before_settle`;
that delivery window closes before settled callbacks begin. The low-level Agent's idle state
does not imply that the Session is idle.

Configuration setters on `session.config()` prepare and validate the entire change, commit the
journal batch asynchronously, then apply memory changes and publish the updated snapshot. A failed
validation or deterministic write does not partially change the live configuration. A model switch
and its necessary thinking clamp are recorded together, in `ModelChange` then `ThinkingLevelChange`
order. Batching retains the existing Pi v4 JSONL failure recovery rules and lazy first-conversation
persistence; it does not add cross-line power-loss atomicity.

## Edit model context

Append an edit with `session.navigation().edit_context(target_id, replacement).await` while idle,
or propose a `context_edit` draft in either boundary hook while a run is active:

```ts
pi.on("turn_end", (event) => ({
  entries: [
    ...event.entries,
    {
      type: "context_edit",
      targetId: event.messageEntryId,
      replacement: { content: "A shorter version of the assistant response." },
    },
  ],
}));
```

`replacement: null` omits the target from model context. A content replacement changes only
content: role, usage, tool identity, timestamps and unknown message fields are preserved. Text
replacements for assistant/tool-result messages become text blocks. Targets must be earlier
user, assistant, tool-result or custom-message entries on the selected branch. The latest edit
wins. Original records remain in history, and checking out a point before an edit restores the
previous projection.

Edits persist in the v4 JSONL journal and survive resume. Compaction snapshots carry optional
`retainedEntryIds`, so later edits can address retained original entries even after repeated
compaction. Older v4 snapshots use an ordered message-match fallback.

## Request another response before settlement

```ts
export default function (pi) {
  // Generation-local example state: verify once in each run started by a user.
  let verificationRequested = false;
  pi.on("before_agent_start", () => { verificationRequested = false; });
  pi.on("agent_before_settle", (event) => {
    if (event.outcome !== "completed" || verificationRequested) return;
    verificationRequested = true;
    return {
      entries: [
        ...event.entries,
        {
          type: "custom_message",
          customType: "verify-result",
          content: "Verify the result against the original request and report any remaining gaps.",
          display: false,
        },
      ],
      continue: true,
    };
  });
}
```

Both hooks receive `entries`, `continue`, `outcome` and `context`. Context contains typed projected
entries with provenance, agent messages, provider messages, pending messages and `canContinue`.
JavaScript receives the corresponding camelCase Pi wire fields. `turn_end` additionally receives
`messageEntryId`, `toolResultEntryIds`, the response/tool results and `turnIndex`.

Handlers run in registration order. Returning `entries` replaces the accumulated draft list;
include `...event.entries` to keep prior proposals. A new preview is built after every handler.
Invalid drafts remain visible for a later handler to repair; a final invalid batch is discarded
without partial journal writes. Handler failures are diagnostic events. JavaScript in-place
changes to the entries array survive a thrown handler, matching Pi.

Supported draft types are `custom`, `custom_message`, `context_edit`, and
`compaction: { summary, firstKeptEntryId, details?, usage? }`. A null `firstKeptEntryId` retains
no old messages. Preview construction validates edits and computes the projected context without
writing the journal. Final proposals are revalidated and committed as one batch.

The assistant and its tool results are persisted before `turn_end`. Valid drafts are applied
before the next provider request. Explicit continuation defers follow-up messages while steering
retains its normal delivery priority. `agent_before_settle` runs after post-run retry, compaction
and queued continuations; `agent_settled` fires only after this boundary finishes without another
run. Abort and the existing turn controller's stop decision take precedence over continuation.
A request to continue without runnable context produces a diagnostic rather than an empty loop.

Automatic compaction ignores usage checkpoints from before a context edit and preserves newly
appended or replaced input that has not reached a provider, including when metadata follows it.

Native plugins return `BoundaryResult` from `Plugin::turn_end` or
`Plugin::agent_before_settle`. `TurnEndEvent::boundary` is populated for sessions. The current
contract is native ABI 48; rebuild native plugins with the current SDK and constructor symbols.
