# MCP Architecture Upgrade Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Split MCP core protocol/transport/OAuth/config/supervisor/projection into `crates/pi-mcp`, unify product plugin and session orchestration inside `plugins/features/pi-plugin-mcp`, and delete `plugins/features/pi-plugin-mcp-session`.

**Architecture:** `crates/pi-mcp` becomes the domain-neutral, session-agnostic MCP core crate depending only on `pi-core`, `pi-plugin` (contracts), `pi-shell`, and transport/OAuth crates. `plugins/features/pi-plugin-mcp` builds on `pi-mcp` to own `McpLibrary`, `/mcp` commands, `pi-plugin-tool-search` fallback registration, and the session/generation orchestration previously in `pi-plugin-mcp-session`. Core callers (`pi-acp`, `daemon`) depend solely on `pi-mcp`, eliminating inward dependency inversions.

**Tech Stack:** Rust workspace (Cargo), `pi-core`, `pi-plugin`, `pi-session`, `pi-provider`, `pi-js-plugin`, `rmcp` (OAuth only), Node test runner (`packages/pi/test/release.test.ts`).

**Spec:** `docs/superpowers/specs/2026-12-17-mcp-architecture-upgrade-design.md`

## Global Constraints

- `crates/pi-mcp` MUST NOT depend on `plugins/features/*` (including `pi-plugin-tool-search`), `pi-session`, `pi-provider`, `pi-provider-catalog`, `pi-js-plugin`, `pi-coding`, or `pi-acp`.
- No deprecation shims, compatibility aliases, or empty `pi-plugin-mcp-session` re-exports (`AGENTS.md` Breaking changes policy).
- Preserve `#![forbid(unsafe_code)]` on both `crates/pi-mcp` and `plugins/features/pi-plugin-mcp`.
- Preserve all observable Pi behavior, MCP protocol conformance, Pi v4 session compatibility, and `conformance/mcp-conformance/run.mjs` compatibility (`-p pi-plugin-mcp --example mcp_conformance_client`).
- Final verification MUST run full workspace gates: `cargo fmt --all -- --check`, `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`, `git diff --check`, and `packages/pi/test/release.test.ts`.

## Review Focus

- **`crates/pi-mcp` accidentally pulling in `pi-plugin-tool-search` or `pi-session`:** Verify via `cargo tree -p pi-mcp` that zero `plugins/features/*`, `pi-session`, `pi-provider`, or `pi-js-plugin` crates appear in its dependency graph.
- **`McpProductPlugin` missing `tool_search` fallback registration after decoupling `McpToolSet::plugin()`:** Pin with a test in `pi-plugin-mcp` confirming `McpLibrary` registers `tool_search` when deferred/codemode servers exist and `with_tool_search_registration(true)` (default), and omits it when `with_tool_search_registration(false)`.
- **`scripts/sync-prompt-conformance.mjs` and `conformance/mcp-conformance/run.mjs` path breakage:** Pin by updating `output-schemas.json` path in `sync-prompt-conformance.mjs` and verifying `cargo build -p pi-plugin-mcp --example mcp_conformance_client`.
- **`packages/pi/test/release.test.ts` publishable/unpublishable crate inventory mismatch:** Pin by inspecting `publish = false` metadata on `crates/pi-mcp` vs `plugins/features/pi-plugin-mcp` and running `node --test packages/pi/test/release.test.ts`.
- **Dangling `pi-plugin-mcp-session` references in Cargo manifests, tests, or docs:** Pin with `rg "pi-plugin-mcp-session|pi_plugin_mcp_session"` returning zero matches across code and current docs (excluding historical specs/plans).

---

### Task 1: Create `crates/pi-mcp` core crate and decouple `pi-plugin-tool-search`

**Files:**
- Create: `crates/pi-mcp/Cargo.toml`
- Create: `crates/pi-mcp/src/lib.rs`
- Move: `plugins/features/pi-plugin-mcp/src/{runtime,runtime.rs,auth,auth.rs,config,config.rs,supervisor,supervisor.rs,projection,projection.rs}` → `crates/pi-mcp/src/`
- Move: `plugins/features/pi-plugin-mcp/src/product/directory.rs` → `crates/pi-mcp/src/projection/directory.rs`
- Move: `plugins/features/pi-plugin-mcp/tests/fixtures/output-schemas.json` → `crates/pi-mcp/tests/fixtures/output-schemas.json`
- Modify: `Cargo.toml` (add `"crates/pi-mcp"` to `workspace.members` and `pi-mcp = { path = "crates/pi-mcp" }` to `workspace.dependencies`)
- Modify: `scripts/sync-prompt-conformance.mjs:69` (update `output-schemas.json` path to `../crates/pi-mcp/tests/fixtures/output-schemas.json`)

**Interfaces:**
- Consumes: `pi-core`, `pi-plugin` (contracts only), `pi-shell`, transport/OAuth crates.
- Produces: `pi_mcp` crate exporting:
  - `auth`: `FileMcpCredentialRepository`, `InMemoryMcpCredentialRepository`, `McpClientAuth`, `McpCredentialRepository`, `McpCredentialTransaction`, `McpCredentialWatch`, `McpOAuthCredentialStore`, `McpOAuthError`, `McpOAuthHost`, `McpOAuthLoginRequest`, `McpOAuthPrompt`, `McpOAuthRedirect`, `McpOAuthSignIn`, `McpOAuthTokens`, `McpProviderTokenResolver`, `ManualOAuthHost`
  - `config`: `McpExposure`, `McpServerPolicy`, `LocalValues`, `parse_config`, and existing `pub mod config` items
  - `projection`: `McpAuthorizationRequired`, `McpConnectionOptions`, `McpError`, `McpOAuthClientRegistration`, `McpOAuthConfig`, `McpOfferedTool`, `McpProviderAuth`, `McpServerConfig`, `McpToolDescriptor`, `McpToolSet`, `McpTransport`, `validate_configs`, `validate_server_identities`, `naming`, `resources`, `directory` (`render_servers_section`, `prompt_patch`)
  - `supervisor`: `ConnectionInput`, `ConnectionInventory`, `ConnectionReadiness`, `McpGenerationReadiness`, `McpSupervisor`, `WeakMcpGenerationReadiness`, `WeakMcpSupervisor`
  - `McpToolSet::plugin(&self) -> Arc<dyn pi_plugin::Plugin>` (registers MCP tools + resource tools + prompt patch, without `pi-plugin-tool-search`) and `McpToolSet::needs_tool_search(&self) -> bool`

- [ ] **Step 1: Scaffold `crates/pi-mcp/Cargo.toml` and register in workspace `Cargo.toml`**

Create `crates/pi-mcp/Cargo.toml` with the core dependencies from `plugins/features/pi-plugin-mcp/Cargo.toml`, explicitly omitting `pi-plugin-tool-search`. Add `"crates/pi-mcp"` to root `Cargo.toml` `workspace.members` and `pi-mcp = { path = "crates/pi-mcp" }` to `workspace.dependencies`.

- [ ] **Step 2: Move core modules and `directory.rs` into `crates/pi-mcp/src/`**

Move `runtime`, `auth`, `config`, `supervisor`, `projection`, and `product/directory.rs` (as `projection/directory.rs`) from `plugins/features/pi-plugin-mcp/src/` into `crates/pi-mcp/src/`. Move `tests/fixtures/output-schemas.json` to `crates/pi-mcp/tests/fixtures/output-schemas.json` and update `scripts/sync-prompt-conformance.mjs` to reference `../crates/pi-mcp/tests/fixtures/output-schemas.json`.

- [ ] **Step 3: Decouple `pi-plugin-tool-search` in `crates/pi-mcp/src/projection/client/tools.rs` and `client.rs`**

Remove `pi_plugin_tool_search::tool_search_tool()` registration from `McpToolPlugin::register`. Make `McpToolSet::needs_tool_search(&self) -> bool` public, keep `McpToolSet::plugin(&self)` registering only MCP tools and resource tools, and update `client.rs` to call `crate::projection::directory::{render_servers_section, prompt_patch}`.

- [ ] **Step 4: Author `crates/pi-mcp/src/lib.rs` with clean public surface**

Export all core types and the minimal seams required by `pi-plugin-mcp` (`config`, `supervisor`, `projection`, `auth`, `directory`, `naming`, `resources`). Keep `runtime` private.

- [ ] **Step 5: Verify `crates/pi-mcp` compiles, passes tests, and has clean dependency graph**

Run:
```bash
cargo test -p pi-mcp
cargo clippy -p pi-mcp --all-targets -- -D warnings
cargo tree -p pi-mcp -e normal
```
Expected: All `pi-mcp` tests pass, zero clippy warnings, and `cargo tree` shows zero `pi-plugin-tool-search`, `pi-session`, `pi-provider`, or `pi-js-plugin` dependencies.

---

### Task 2: Refactor `plugins/features/pi-plugin-mcp` to use `pi-mcp` and absorb `pi-plugin-mcp-session`

**Files:**
- Modify: `plugins/features/pi-plugin-mcp/Cargo.toml`
- Modify: `plugins/features/pi-plugin-mcp/src/lib.rs`
- Move: `plugins/features/pi-plugin-mcp/src/product/{library,library.rs,plugin,plugin.rs}` → `plugins/features/pi-plugin-mcp/src/{library,library.rs,plugin,plugin.rs}`
- Move: `plugins/features/pi-plugin-mcp-session/src/{auth,cache,dynamic,prepare}.rs` → `plugins/features/pi-plugin-mcp/src/session/{auth,cache,dynamic,prepare}.rs`
- Create: `plugins/features/pi-plugin-mcp/src/session.rs`
- Delete: `plugins/features/pi-plugin-mcp-session/` (entire directory)
- Modify: `Cargo.toml` (remove `"plugins/features/pi-plugin-mcp-session"` from `workspace.members` and `workspace.dependencies`)
- Modify: `plugins/features/pi-plugin-mcp/tests/*.rs` and `plugins/features/pi-plugin-mcp/examples/mcp_conformance_client.rs`

**Interfaces:**
- Consumes: `pi_mcp`, `pi_plugin`, `pi_plugin_tool_search`, `pi_session`, `pi_provider`, `pi_provider_catalog`, `pi_js_plugin`.
- Produces: `pi_plugin_mcp` crate exporting:
  - Product library/plugin types: `McpDocument`, `McpExtensionServerDefinition`, `McpInspection`, `McpLibrary`, `McpScope`, `McpServerDefinition`, `McpServerReadiness`, `McpServerReport`, `McpServerRow`, `McpServerState`, `PreparedMcpGeneration`
  - Session orchestration types: `McpCredentialSnapshot`, `RadiusGatewayLookup`, `build_mcp_client_auth`, `programmatic_mcp_client_auth`, `McpSessionCache`, `McpToolSelectionBinding`, `DynamicMcpCandidate`, `DynamicMcpPreparation`, `DynamicMcpRegistry`, `PreparedMcpSessionGeneration`, `ProgrammaticMcpInput`, `filtered_restored_mcp_selection`, `prepare_programmatic_mcp`, `supervise_mcp_library`

- [ ] **Step 1: Update `plugins/features/pi-plugin-mcp/Cargo.toml` and root `Cargo.toml`**

Replace transport/OAuth dependencies in `plugins/features/pi-plugin-mcp/Cargo.toml` with `pi-mcp.workspace = true`, and add the session orchestration dependencies (`pi-session`, `pi-provider`, `pi-provider-catalog`, `pi-js-plugin`, `sha2`). Remove `pi-plugin-mcp-session` from root `Cargo.toml`.

- [ ] **Step 2: Restructure `plugins/features/pi-plugin-mcp/src/` and move `tool_search` registration to `McpProductPlugin`**

Flatten `product/{library,plugin}` into `src/{library,plugin}`, update all `crate::` references for core types to `pi_mcp::`. In `McpProductPlugin::register()` (`src/plugin.rs`), register `pi_plugin_tool_search::tool_search_tool()` when `self.library.register_tool_search() && self.pool.needs_tool_search()`.

- [ ] **Step 3: Move `pi-plugin-mcp-session` into `plugins/features/pi-plugin-mcp/src/session/` and delete old crate**

Move `auth.rs`, `cache.rs`, `dynamic.rs`, `prepare.rs` into `src/session/`, update their imports (`pi_mcp::*` for core types and `crate::*` for `McpLibrary`/`PreparedMcpGeneration`), export them from `src/lib.rs`, and remove `plugins/features/pi-plugin-mcp-session/`.

- [ ] **Step 4: Update integration tests and `examples/mcp_conformance_client.rs`**

Update imports in `plugins/features/pi-plugin-mcp/tests/*.rs` and `examples/mcp_conformance_client.rs` to import core types from `pi_mcp` and `McpLibrary`/product types from `pi_plugin_mcp`. Add/verify a test confirming `McpLibrary` registers `tool_search` when deferred servers exist and `with_tool_search_registration(true)`, and omits it when `false`.

- [ ] **Step 5: Verify `pi-plugin-mcp` tests, clippy, and conformance client build**

Run:
```bash
cargo test -p pi-plugin-mcp
cargo build -p pi-plugin-mcp --example mcp_conformance_client
cargo clippy -p pi-plugin-mcp --all-targets -- -D warnings
```
Expected: All unit/integration tests pass, conformance client builds cleanly, zero clippy warnings.

---

### Task 3: Migrate workspace callers (`pi-acp`, `daemon`, `pi-cli`, `coding`)

**Files:**
- Modify: `crates/pi-acp/Cargo.toml`, `crates/pi-acp/src/lib.rs`, `crates/pi-acp/src/mcp_auth_tests.rs`
- Modify: `domains/daemon/Cargo.toml`, `domains/daemon/src/host/mod.rs`, `domains/daemon/tests/daemon_sessions.rs`
- Modify: `apps/pi-cli/Cargo.toml`, `apps/pi-cli/src/commands/mcp.rs`, `apps/pi-cli/src/commands/mcp_oauth.rs`, `apps/pi-cli/src/commands/mcp_oauth/tests.rs`, `apps/pi-cli/src/modes/acp.rs`, `apps/pi-cli/tests/mcp_management.rs`
- Modify: `domains/coding/Cargo.toml`, `domains/coding/src/generation/mod.rs`, `domains/coding/src/generation/activation.rs`, `domains/coding/src/host/disk_bridge.rs`, and any other `domains/coding` files importing `pi_plugin_mcp` / `pi_plugin_mcp_session`

**Interfaces:**
- Consumes: `pi_mcp` (core types) and `pi_plugin_mcp` (product + session types).
- Produces: All workspace binaries and domain crates compiling cleanly with strict inward dependency direction.

- [ ] **Step 1: Migrate `crates/pi-acp` and `domains/daemon` to depend only on `pi-mcp`**

Replace `pi-plugin-mcp.workspace = true` with `pi-mcp.workspace = true` in both `Cargo.toml` files and update `pi_plugin_mcp::` imports to `pi_mcp::`.

- [ ] **Step 2: Migrate `apps/pi-cli` to import core types from `pi-mcp` and `McpLibrary` from `pi-plugin-mcp`**

Add `pi-mcp.workspace = true` to `apps/pi-cli/Cargo.toml`, keep `pi-plugin-mcp.workspace = true`, and split imports across `commands/mcp.rs`, `commands/mcp_oauth.rs`, `modes/acp.rs`, and tests.

- [ ] **Step 3: Migrate `domains/coding` to drop `pi-plugin-mcp-session` and split `pi-mcp` / `pi-plugin-mcp` imports**

Remove `pi-plugin-mcp-session.workspace = true` from `domains/coding/Cargo.toml`, add `pi-mcp.workspace = true`, keep `pi-plugin-mcp.workspace = true`, and update all `pi_plugin_mcp_session::` → `pi_plugin_mcp::` and core `pi_plugin_mcp::` → `pi_mcp::` imports.

- [ ] **Step 4: Verify all four crates compile and pass tests**

Run:
```bash
cargo test -p pi-acp -p pi-daemon -p pi-cli -p pi-coding
```
Expected: All tests pass across all four packages.

---

### Task 4: Update release tests, documentation, and run full workspace gates

**Files:**
- Modify: `packages/pi/test/release.test.ts`
- Modify: `docs/architecture.md`
- Modify: `README.md`, `README.zh-CN.md`, `domains/coding/README.md`, `packages/pi/docs/coding.md`

**Interfaces:**
- Consumes: Final workspace crate topology from Tasks 1–3.
- Produces: Synchronized release metadata tests, architecture documentation, and green full-workspace CI gates.

- [ ] **Step 1: Update `packages/pi/test/release.test.ts` and verify Node release tests**

Update the workspace crate inventory in `packages/pi/test/release.test.ts` (remove `"pi-plugin-mcp-session"`, align `publish = false` crates). Run `node --test packages/pi/test/release.test.ts` and confirm PASS.

- [ ] **Step 2: Update `docs/architecture.md` and workspace READMEs**

Update `docs/architecture.md` (workspace crate list, dependency diagram, and `## MCP configuration and generation ownership`) plus `README.md`, `README.zh-CN.md`, `domains/coding/README.md`, and `packages/pi/docs/coding.md` to document the `crates/pi-mcp` + `plugins/features/pi-plugin-mcp` split and removal of `pi-plugin-mcp-session`.

- [ ] **Step 3: Verify zero dangling `pi-plugin-mcp-session` references**

Run:
```bash
rg -n "pi-plugin-mcp-session|pi_plugin_mcp_session" --glob '!target/**' --glob '!Cargo.lock' --glob '!docs/superpowers/**'
```
Expected: No matches.

- [ ] **Step 4: Run full workspace verification gates**

Run:
```bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
git diff --check
```
Expected: All commands exit 0 with zero errors or warnings.
