# Engine, Contracts & Execution Core

## Crate Responsibilities

| Crate | Purpose |
| --- | --- |
| `crates/pi-core` | Foundational domain values (`Message`, `ContentBlock`, `StreamEvent`, `ToolSpec`, `ModelSpec`, `AbortSignal`, `Environment`, `frontmatter`, `glob_overrides`, `json::RawValue`) |
| `crates/pi-contract` | Executable extension contracts (`Plugin`, `Tool`, `Command`, `ToolPresenter`, `Presentation` IR, `RegistriesBuilder`, `FrozenRegistries`, `PluginDriver`) |
| `crates/pi-provider-core` | Provider trait & catalog SPI (`Provider`, `ProviderPlugin`, `HttpTransport`, `ReqwestTransport`, `ModelCatalogBuilder`, immutable `ModelRuntime`) |
| `crates/pi-agent` | `AgentEngine` (`PiRuntime` alias), `PiRuntimeBuilder`, `StreamAssembler`, `Agent` turn loop, declarative permission policy, single-pass `ShellLexer`, and `InteractivePermissionGate` |
| `crates/pi-shell` | Cross-platform shell process capture, process-tree signal handling, and bounded temp output logs |
| `crates/pi` | Domain-neutral programmable SDK facade (`Client`, `Catalog`, `Agent`, `AgentHarness`) free of Coding workspace policy |

## Generation Lifecycle

1. `PiRuntimeBuilder` collects plugin factories, provider plugin factories, `SystemPrompt`,
   `Environment`, and `SessionGenerationOverlay`.
2. `build_generation` prepares the `SystemPrompt`, runs plugin `prepare` hooks, registers tools,
   commands, presenters, hooks, and providers into `RegistriesBuilder`, and freezes them into
   `Arc<FrozenRegistries>` plus an immutable `Arc<ModelRuntime>`.
3. `ProductSessionFactory` caches immutable `Arc<ModelRuntime>`, `SkillCatalog`, `LoadedResources`,
   `PromptTemplatesPlugin`, and rendered `PromptOutput` in `WorkspaceGenerationCache`, allowing
   subagent generations to install prebuilt model catalogs in O(1) via
   `ProviderRegisterContext::install_prebuilt_model_runtime`.
4. Reloading (`runtime.reload()`) builds a complete candidate `RuntimeGeneration` and atomically
   swaps it into `ArcSwap<RuntimeGeneration>`. Previous `PluginContextEpoch` leases retire on drop.

## Streaming & Tool Execution

- **`StreamAssembler`:** Consumes provider `StreamEvent` deltas into `PartialBlock`s in place and
  emits `StreamUpdate { started, update: Option<Arc<StreamEvent>> }`. Steady-state token deltas stay
  within `<= 2` heap allocations per delta (verified by `crates/pi-bench/tests/alloc_budget.rs`).
- **Parallel vs. Sequential Tools:** Tools declare `ToolExecutionMode::Parallel` or `Sequential` and
  `ToolReplay` (`Safe` / `Never`). Parallel read-only tool batches execute concurrently while
  preserving deterministic result ordering in the transcript and journal.
- **Single-Pass `ShellLexer`:** `pi_agent::permissions::ShellLexer` parses POSIX quoting, ANSI-C
  `$'\x..'` / `$'\u....'` escapes, command substitution (`$(...)` / backticks), pipelines, and
  redirections in one pass to classify read-only shell commands safely and fail closed on malformed
  escapes.

## Single-Pass Prompt Assembly

`domains/coding/src/prompt/render.rs` builds prompt sections and `PromptContribution`s in a single
pass (`build_system_prompt_sections_with_contributions`). `BuildSystemPromptOptions` carries
`skillCatalogRevision` so `SkillsPlugin::before_agent_start` short-circuits in O(1) when the skill
catalog revision is unchanged.
