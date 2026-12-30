# Plugins, JS/TS Host, Memory & Skills

## 1. Stable C-ABI v1 Native Binary Plugins

External compiled plugins (`.dylib` / `.so` / `.dll`) no longer lock onto exact compiler build
fingerprints (`BUILD_FINGERPRINT` / `RATATUI_LAYOUT_HASH` are removed).

- **`crates/pi-plugin-abi`:** Zero-dependency `#[repr(C)]` ABI defining `PI_C_ABI_VERSION_V1 = 1`,
  `CSlice`, allocator-owned `COwnedBuffer` (freed strictly via the allocating side's `free_fn`),
  `CResult`, `FfiFuture` / `FfiWaker` / `FfiContext` / `FfiPoll`, `HostVTableV1`, and
  `PluginVTableV1` (with `struct_size` trailing extension guards).
- **`crates/pi-macros` (`#[pi::native_plugin]`):** Exports `pi_plugin_vtable_v1`, wraps every
  `extern "C"` call and future poll in `std::panic::catch_unwind` (converting guest panics into
  `PluginError::Faulted`), and enters a lazy plugin-local Tokio runtime so guest `tokio::spawn` /
  `reqwest` tasks never depend on host TLS.
- **`crates/pi-plugin-manager` (`CAbiPluginAdapter`):** Loads external `Plugin`, `ProviderPlugin`,
  and `ChannelPlugin` libraries through content-hashed staging
  (`<agent_dir>/cache/plugins/artifacts/<sha256>/<file_name>`) with `ManuallyDrop<Library>`,
  HTTPS-enforced redirect fetching, optional SHA-256 / Ed25519 signature verification, and
  C-ABI v1 `UiContextAccess`-scoped `GuestPluginContext` (`SessionContextAccess` and
  `ModelsContextAccess` remain host-only in C-ABI v1) so `/reload` picks up rebuilt binaries while
  invoking `PluginVTableV1::destroy` on retired instances. See
  [crates/pi-plugin-manager/docs/native.md](../../crates/pi-plugin-manager/docs/native.md).

## 2. Slimmed NAPI JS/TS Extension Host

- **`bindings/pi-napi` + `crates/pi-js-plugin`:** Retains the in-process NAPI bridge for zero-deadlock
  synchronous `ctx.*` queries and atomic `NativeHookBridge` dispatch across CLI, TUI, `pi daemon`,
  and `pi-acp`.
- **Native-First Zero-Node Fast Path:** `apps/pi-cli` checks `javascript_host_required()` before
  booting. Runs with zero JS extensions never spawn Node.js; runs with JS extensions `exec` cleanly
  into `packages/pi` + `pi-napi`.
- **Rust-Authoritative `packages/pi`:** `compat/tools/*` delegate directly to Rust
  `pi_coding::execute_compat_tool`, protocol TS types are generated from Rust `schemars`
  (`packages/pi/src/protocol/generated.ts`) paired with zero-Zod structural guards on
  Rust-originated `presentation.ts` / `ui-frame.ts` payloads (retaining `zod` strictly at untrusted
  JS-extension registration/bridge boundaries), and `crates/pi-js-plugin` (`package-manager`
  feature) runs npm/git resolution asynchronously with bounded timeouts.

## 3. Modular Memory Stack & Orthogonal Session Search

| Crate | Role | Dependencies |
| --- | --- | --- |
| `plugins/features/pi-plugin-memory` | Default `"wiki"` provider (`wiki_note_save`, `/dream` staging) + shared 56-pattern `RegexSet` `MemorySecurityScanner` (NFKC + invisible Unicode + threat/secret blocking + prompt fencing); optional `hermes` feature adds the slimmed `"hermes"` provider (bounded `MEMORY.md` / `USER.md` / `SOUL.md` / `STANDING.md`, atomic batch `memory` tool, approval queue, `ExternalMemoryProvider` over shared `pi_provider_core::ReqwestTransport`, non-blocking cancellable background `review/`) | Zero `rusqlite`, zero `pi-coding-tools`, zero `pi-workspace` |
| `plugins/features/pi-plugin-session-search` | Orthogonal SQLite FTS5 `session_search` tool (Browse / Discovery / Read / Scroll) incrementally indexing ONLY top-level non-isolated sessions (`isolated_parent_key IS NULL`) from `<agent_dir>/sessions.db` into `<agent_dir>/cache/session-search-fts.db`; available under Wiki, Hermes, and memory-disabled modes | `rusqlite` bundled |

## 4. Lazy `SKILL.md` Loading & `WorkspaceGenerationCache`

- **`plugins/features/pi-plugin-skills`:** Reads at most the first `4 KiB` frontmatter slice during
  discovery (no OS thread spawning on Tokio workers), loads Markdown bodies lazily via
  `SkillInfo::load_body` / generation-local `OnceLock<String>`, owns `skills_list`, `skill_view`,
  and `skill_manage` CRUD (guarded by `MemorySecurityScanner`), and short-circuits
  `before_agent_start` in O(1) via `skillCatalogRevision`.
- **`domains/coding/src/cache.rs` (`WorkspaceGenerationCache`):** Shared on `ProductSessionFactory`,
  validating `(dev, ino, mtime_ns, size)` stamps independently per resource category (providers +
  immutable `ModelRuntime`, skills + prompt entries, prompt templates, `AGENTS.md`/`SYSTEM.md`
  resources, native plugin discovery, settings, Wiki store, and rendered `PromptOutput`). Mutating
  one file invalidates only that category while unchanged resources hit cache for `/reload` and
  child subagent spawns.
