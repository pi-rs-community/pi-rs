# Pi Coding Agent

This context names the product-level session concepts shared by the Rust runtime, frontends, and Pi-compatible JavaScript extensions.

## Language

**SessionManager**:
The product-level owner of multiple active `Session` handles and their collective lifecycle (distinct from JavaScript extensions' Pi-compatible `ctx.sessionManager` view).
_Avoid_: MultiSessionManager, PiApplication, SessionRegistry

**Session**:
A stable frontend handle whose internal `Generation` may be atomically replaced by new, resume, fork, or reload operations, exposing grouped borrow handles (`config()`, `queue()`, `navigation()`, `compaction()`, `children()`).
_Avoid_: PiSession, AgentSession

**GenerationHandle**:
A strictly read-only, observer-only handle to one concrete `Generation` of an active session, used for pre-activation binding and generation identity checks.
_Avoid_: AgentSession

**SessionStore**:
The cancel-safe, write-ahead async owner of one session's live `SessionState` and optional durable `SessionJournal`, shared by generations that continue that history.
_Avoid_: SessionLog

**SessionHistory**:
A read-only view of a session's recorded history and selected branch.
_Avoid_: SessionStore, SessionDocument

**SessionDocument**:
A complete history snapshot captured from a session at a point in time.
_Avoid_: SessionStore, SessionHistory, SessionSnapshot

**PluginContext**:
The generation-scoped capability source shared by Rust plugins and Pi-compatible extensions.
_Avoid_: ProductContext, AgentPluginContext

**AgentPluginContext**:
The callback context for one agent-plugin hook invocation, including run identity, cancellation, diagnostics, and typed capabilities.
_Avoid_: PluginContext, AgentContext

**PluginContextError**:
A failure to use a plugin capability because its generation retired, its session is unbound, its scope is insufficient, or the requested operation failed.
_Avoid_: ExtensionContextError, ContextError

**PresentationMode**:
The product surface currently presenting a plugin-backed session, such as TUI, print, JSON, or RPC.
_Avoid_: ExtensionMode, UiMode

**SessionSnapshot**:
An immutable plugin-facing view of one session's identity, current branch, entries, labels, and unknown wire data.
_Avoid_: SessionDocument, SessionState

**ctx.sessionManager**:
The Pi-compatible view of one session's entries, tree, branch, labels, and persistence identity, exposed to JavaScript extensions as `ctx.sessionManager`.
_Avoid_: MultiSessionManager, SessionRegistry

**PiNodeHost**:
The Node.js product entry point that owns JavaScript extension execution and launches the native Pi product.
_Avoid_: PiApplication

**NativePiHost**:
The private N-API adapter that sends generation operations to Node and injects a generation-scoped `NativeExtensionContext` into callbacks.
It is not a session manager and owns no product or terminal policy.
_Avoid_: NativePiApplication, JsContextBroker
