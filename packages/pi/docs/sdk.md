# pi

Single-crate, domain-neutral programmable Rust SDK using the shared `SessionManager`,
`Session`, and transactional session generation lifecycle. The Coding product's defaults and
workspace/project plugins live in [`pi-coding`](coding.md).

Use `pi::providers::<vendor>::Client` / `pi::providers::Catalog` with `#[pi::tool]` for fluent
diskless agents, or `AgentHarness` to supply the model, base prompt, and plugin factories explicitly:

```rust,ignore
use pi::{AgentHarness, CreateSessionOptions, ModelSelection};

let harness = AgentHarness::builder(
    ModelSelection::new("my-provider", "my-model"),
    "Answer order questions using the order service.",
)
.provider_factory(|| MyProviderPlugin::new())
.plugin_factory(|| OrdersPlugin::new())
.build();

let session = harness.sessions()
    .create_session(CreateSessionOptions::ephemeral())
    .await?;
session.prompt("Where is order ORD-42?").await?;
session.reload().await?;
harness.sessions().shutdown().await?;
```

`build()` does not access the filesystem or instantiate plugins. Session creation prepares all
registered factories, validates registration, and binds session capabilities before lifecycle
callbacks and tool execution. Preparation failures leave the previous generation intact.
`AgentHarnessBuilder` owns the configuration and implements `SessionGenerationFactory` directly.
`build()` consumes the builder and retains it in the session manager for creation, resume, and reload.
Applications constructing their own manager can pass the builder to `SessionManager::new(builder)`.

The SDK does not discover `.pi`, `AGENTS.md`, settings, skills, native plugins, packages,
or environment credentials. Providers and tools are installed only by caller-supplied factories.
All registered tools are initially active unless `active_tools(...)` specifies a subset.
An empty list disables them. `session_options(...)` supplies shared session policy explicitly.

For resource-backed prompts, `AgentHarnessBuilder::system_prompt(SystemPrompt)` accepts the
runtime's existing dynamic factory. The string passed to `AgentHarness::builder` remains the
compatible exact-prompt API; this optional method replaces it:

```rust,ignore
use pi::{Environment, PreparedSystemPrompt, PromptContext, PromptOutput, SystemPrompt};

let builder = builder.system_prompt(SystemPrompt::dynamic(|env: &Environment| {
    let policy = env.get("ORDER_POLICY").unwrap_or("Follow standard order support rules.").to_owned();
    Ok(PreparedSystemPrompt::new(move |context: PromptContext<'_>| {
        let tools = context.active_tools.iter()
            .map(|tool| tool.name.as_str()).collect::<Vec<_>>().join(", ");
        Ok(PromptOutput::new(format!("{policy}\nAvailable tools: {tools}")))
    }))
}));
```

This domain chooses and reads its own resources. Preparation runs once per candidate generation,
using that generation's `Environment`. The first render receives the selected registered tools:
all tools in name order by default, or the explicit selection in caller order. Tool changes
re-render the prepared inputs, and subsequent turns reuse the assembled prompt. Resources are
read again only when a new generation is prepared, including reload and resume. Prepare or render
errors reject the candidate; a failed tool-selection render also preserves the active selection,
prompt, and journal. No additional prompt lifecycle is introduced.
Reload and resume supply a read-only projection of the recovered configuration before the first
render, including accepted deferred tool changes. Legacy journals without a selection use the harness
defaults together with registered restoration additions. Saved names missing from the new registry
are dropped; explicit harness defaults remain strict. The same recovery plan repairs the journal only
after generation validation succeeds. Fresh isolated sessions render their inherited or requested
selection. Restoring unchanged tool selections reuses the validated prompt and inspection options.

Each new session chooses its persistence target through `CreateSessionOptions`
(`CreateSessionOptions::ephemeral()`, `journal(...)`, or `repository()` backed by
`AgentHarnessBuilder::session_repository(...)` such as `InMemorySessionRepository` or a custom
`SessionRepository`). Its `session_id`, `metadata`, `wire_fields`, and `generation_overlay` fields
can be combined. Use `open_session(locator, OpenSessionOptions::default())` to resume a saved
session, or pass `SessionSource::Opened(opened)` / `SessionSource::Store(store)` when the history
has already been opened. Session capabilities available to plugins and tools refer to that exact
managed session; they support the same history, model, and event operations used by the Coding
product.

The configured model starts fresh sessions. An options-level `initial_model` request (including
domain-supplied settings defaults) is resolved before the first model record and provider request.
Resume restores the saved selection unless
`SessionOptions::initial_model` explicitly overrides it, and reload retains the live model.
Session history, tool selection, lazy first-conversation persistence, queues, and
generation replacement use the shared session implementation and v4 storage schema.

Run the self-contained, deterministic order workflow with:

```sh
cargo run -p pi-order-agent-example
```

The example uses a real `lookup_order` tool and a scripted local provider. It performs no
network requests and requires no credentials. See [`examples/order-agent`](https://github.com/pi-rs-community/pi-rs/tree/HEAD/examples/order-agent).
