# CI Optimization Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Cut end-to-end CI runtime from ~18 minutes to ~4–6 minutes, eliminate single-test timing flakes in `rust`, cancel superseded PR runs, and skip heavy CI jobs on docs-only PRs without sacrificing PR verification coverage.

**Architecture:** Fix the shallow-clone `build.rs` dirty-rebuild bug in `pi-plugin-manager`, unify `conformance-harness` `pi-cli` + `pi-napi` compilation onto a single host `--target` directory reused via `PI_CONFORMANCE_RUST_BIN`, split the monolithic `rust` job into parallel `rust-lint` and `rust-test` (`cargo-nextest` with bounded retries), and gate heavy CI jobs behind a fast shell `changes` + `concurrency` layer.

**Tech Stack:** Rust (`Cargo`, `build.rs`, `cargo-nextest`), Node.js ESM (`node:test`), Python (`unittest`), GitHub Actions YAML.

**Spec:** [docs/superpowers/specs/2026-12-17-ci-optimization-design.md](../specs/2026-12-17-ci-optimization-design.md)

## Global Constraints

- `main` branch ruleset enforces only `deletion` and `non_fast_forward`; no required status check names are pinned.
- All Rust CI builds after `release:sync-lock` must keep `--locked`.
- Local ad-hoc conformance runs (`node --test conformance/legacy-pi-core/test/C02-01.test.mjs`) must keep working when `PI_CONFORMANCE_RUST_BIN` is unset.
- Strict verification scope: run affected-crate checks locally (`cargo check` / `cargo test -p <crate>` / targeted Node & Python tests); leave full `--workspace` to CI.
- Run GitNexus `impact` before editing functions and `detect-changes` before committing.

## Review Focus

1. **Non-existent `PI_CONFORMANCE_RUST_BIN` path**: When set to a missing or unreadable path, `resolveRustCliPath` must fail fast with a clear error instead of silently falling back to `cargo build`.
2. **Whitespace-only or empty `PI_CONFORMANCE_RUST_BIN`**: Must be treated as unset so local fallback still triggers cleanly.
3. **Symbolic `.git/HEAD` ref changes**: When `.git/HEAD` contains `ref: refs/heads/<branch>`, `crates/pi-plugin-manager/build.rs` must emit `cargo:rerun-if-changed` for that resolved ref file (when present) in addition to `.git/HEAD` so branch commits still refresh `PI_PLUGIN_SOURCE_REVISION` without emitting non-existent `.git/packed-refs`.
4. **Docs-only PR path filter false negatives**: Mixed PRs (docs + workflow/code/config) and all `push` events on `main` (or PRs where `git diff` base resolution fails) must always output `code=true` so real changes are never silently skipped.
5. **Release Please PRs on `conformance-harness` and `mcp-conformance`**: Both jobs must synchronize `Cargo.lock` (via `build:native` or `release:sync-lock`) before any `--locked` Cargo command runs.

---

### Task 1: Fix shallow-clone rebuild bug in `crates/pi-plugin-manager/build.rs`

**Files:**
- Modify: `crates/pi-plugin-manager/build.rs:10-44`

**Interfaces:**
- Consumes: `CARGO_MANIFEST_DIR`, `CARGO_FEATURE_AUTHORING`, `RUSTC`, `TARGET`
- Produces: Cargo `rerun-if-changed` directives only for existing `.git` files + unchanged `PI_PLUGIN_SOURCE_REVISION`, `PI_PLUGIN_RUST_VERSION`, `PI_PLUGIN_HOST_TARGET` env vars.

- [ ] **Step 1: Run GitNexus impact on `authoring` in `crates/pi-plugin-manager/build.rs`**

Run: `node .gitnexus/run.cjs impact "authoring" --direction upstream --repo .`
Expected: LOW / build-script-local scope confirmed.

- [ ] **Step 2: Update `authoring()` in `crates/pi-plugin-manager/build.rs`**

Add a helper `emit_rerun_if_exists(path: &Path)` that emits `println!("cargo:rerun-if-changed={}", path.display())` only when `path.exists()`. Call it for:
- `root.join(".git/HEAD")`
- the symbolic target resolved from `ref: <rel>` inside `.git/HEAD` (i.e. `root.join(".git").join(rel)`), if present
- `root.join(".git/refs")`
- `root.join(".git/packed-refs")`

Keep `PI_PLUGIN_SOURCE_REVISION` (`git rev-parse HEAD`) and `PI_PLUGIN_RUST_VERSION` unchanged.

- [ ] **Step 3: Verify build script compiles and repeated build is a no-op**

Run:
```bash
cargo check -p pi-plugin-manager --all-features
cargo build --locked -p pi-cli && cargo build --locked -p pi-cli
```
Expected: second `cargo build --locked -p pi-cli` prints zero `Compiling` lines and finishes in < 3s.

- [ ] **Step 4: Verify formatting and clippy on `pi-plugin-manager`**

Run:
```bash
cargo clippy -p pi-plugin-manager --all-targets -- -D warnings
cargo fmt --all -- --check
```
Expected: exit code 0, zero warnings.

---

### Task 2: Reuse prebuilt `pi-cli` across conformance tests via `PI_CONFORMANCE_RUST_BIN`

**Files:**
- Modify: `conformance/legacy-pi-core/drivers/rust-standalone.mjs`
- Create: `conformance/legacy-pi-core/test/rust-standalone-driver.test.mjs`
- Modify (19 files):
  - `conformance/legacy-pi-core/test/C01-launch-trust.test.mjs`
  - `conformance/legacy-pi-core/test/C02-01.test.mjs`
  - `conformance/legacy-pi-core/test/C02-agent-turn.test.mjs`
  - `conformance/legacy-pi-core/test/C03-tools.test.mjs`
  - `conformance/legacy-pi-core/test/C04-navigation-recovery.test.mjs`
  - `conformance/legacy-pi-core/test/C04-persistence.test.mjs`
  - `conformance/legacy-pi-core/test/C05-model-routing.test.mjs`
  - `conformance/legacy-pi-core/test/C05-provider-auth.test.mjs`
  - `conformance/legacy-pi-core/test/C05-provider-families.test.mjs`
  - `conformance/legacy-pi-core/test/C06-prompts.test.mjs`
  - `conformance/legacy-pi-core/test/C06-resources.test.mjs`
  - `conformance/legacy-pi-core/test/C07-load-hooks.test.mjs`
  - `conformance/legacy-pi-core/test/C08-configured.test.mjs`
  - `conformance/legacy-pi-core/test/C08-http-recovery.test.mjs`
  - `conformance/legacy-pi-core/test/C08-oauth.test.mjs`
  - `conformance/legacy-pi-core/test/C09-acp.test.mjs`
  - `conformance/legacy-pi-core/test/C09-print-ndjson.test.mjs`
  - `conformance/legacy-pi-core/test/C09-rpc.test.mjs`
  - `conformance/legacy-pi-core/test/C12-host-selection.test.mjs`
- Modify: `conformance/legacy-pi-core/test/C10_tui_test.py`

**Interfaces:**
- Consumes: `process.env.PI_CONFORMANCE_RUST_BIN` (optional path to prebuilt `pi` binary)
- Produces:
  - `resolveRustCliPath({ repositoryRoot, env = process.env, build = defaultBuildRustCli }): Promise<string>` in `conformance/legacy-pi-core/drivers/rust-standalone.mjs`
  - `resolveRustStandaloneDriver({ repositoryRoot, env = process.env, build }): Promise<ProductDriver>` in `conformance/legacy-pi-core/drivers/rust-standalone.mjs`

- [ ] **Step 1: Write failing unit tests in `conformance/legacy-pi-core/test/rust-standalone-driver.test.mjs`**

Test all three cases from Review Focus:
1. When `env.PI_CONFORMANCE_RUST_BIN` points to an existing file, `resolveRustCliPath` returns its `realpath` without invoking `build`.
2. When `env.PI_CONFORMANCE_RUST_BIN` points to a non-existent path, `resolveRustCliPath` rejects with an error mentioning `PI_CONFORMANCE_RUST_BIN` and does NOT invoke `build`.
3. When `env.PI_CONFORMANCE_RUST_BIN` is unset or whitespace-only (`"   "`), `resolveRustCliPath` invokes `build` and returns `realpath` of `<repositoryRoot>/target/debug/pi` (or `pi.exe` on `win32`).

- [ ] **Step 2: Run the new unit test to verify it fails**

Run: `node --test conformance/legacy-pi-core/test/rust-standalone-driver.test.mjs`
Expected: FAIL (`resolveRustCliPath` not exported).

- [ ] **Step 3: Implement `resolveRustCliPath` and `resolveRustStandaloneDriver` in `conformance/legacy-pi-core/drivers/rust-standalone.mjs`**

- Keep existing `createRustStandaloneDriver` export unchanged.
- `resolveRustCliPath`: trim `env.PI_CONFORMANCE_RUST_BIN`; if non-empty, `await realpath(trimmed)` (rethrow with clear message naming `PI_CONFORMANCE_RUST_BIN` on failure); otherwise call `await build(repositoryRoot)` and return `realpath(join(repositoryRoot, "target", "debug", process.platform === "win32" ? "pi.exe" : "pi"))`.
- `resolveRustStandaloneDriver`: calls `resolveRustCliPath`, computes `sha256File(path)`, and returns `createRustStandaloneDriver({ repositoryRoot, rustCli: { path, sha256 } })`.

- [ ] **Step 4: Run the unit test to verify it passes**

Run: `node --test conformance/legacy-pi-core/test/rust-standalone-driver.test.mjs`
Expected: PASS (3/3).

- [ ] **Step 5: Migrate the 19 `.test.mjs` files and `C10_tui_test.py`**

- In the 18 standard files: replace inline `execFileAsync("cargo", ["build", "--locked", "-p", "pi-cli"], ...)` inside `rustDriver()` with `resolveRustStandaloneDriver({ repositoryRoot })`, removing now-unused imports (`execFile`, `promisify`, `realpath`, `sha256File`, `createRustStandaloneDriver` where unused).
- In `C12-host-selection.test.mjs`: replace the `rustCliPath` check + `cargo build` block inside `resolveLocalPaths()` with `const rustCliPath = await resolveRustCliPath({ repositoryRoot })`.
- In `C10_tui_test.py`: set `RUST_CLI = Path(os.environ["PI_CONFORMANCE_RUST_BIN"]).resolve()` when `PI_CONFORMANCE_RUST_BIN` is non-empty, otherwise `REPO_ROOT / "target" / "debug" / "pi"`, and fail fast in `setUpClass` if `PI_CONFORMANCE_RUST_BIN` was explicitly set to a missing path.

- [ ] **Step 6: Verify conformance tests both with and without `PI_CONFORMANCE_RUST_BIN`**

Run:
```bash
node --test conformance/legacy-pi-core/test/rust-standalone-driver.test.mjs
PI_CONFORMANCE_RUST_BIN="$PWD/target/debug/pi" node --test conformance/legacy-pi-core/test/C02-01.test.mjs
node --test conformance/legacy-pi-core/test/C02-01.test.mjs
PI_CONFORMANCE_RUST_BIN="$PWD/target/debug/pi" python3 -m unittest -v conformance/legacy-pi-core/test/C10_tui_test.py
```
Expected: all PASS; the `PI_CONFORMANCE_RUST_BIN` run of `C02-01.test.mjs` executes without invoking `cargo`.

---

### Task 3: Add `.config/nextest.toml` for bounded CI flake retries

**Files:**
- Create: `.config/nextest.toml`

**Interfaces:**
- Consumes: Cargo nextest runner in `rust-test` CI job (`--profile ci`)
- Produces: `[profile.ci]` with `fail-fast = false`, `retries = { backoff = "fixed", count = 2, delay = "1s" }`, `slow-timeout = { period = "60s", terminate-after = 3 }`, `status-level = "pass"`, `final-status-level = "flaky"`.

- [ ] **Step 1: Create `.config/nextest.toml`**

Write standard `nextest-version` / `[profile.ci]` configuration matching the spec values above.

- [ ] **Step 2: Validate TOML syntax**

Run: `python3 -c 'import tomllib; print(tomllib.load(open(".config/nextest.toml", "rb")))'`
Expected: prints parsed dict with `profile.ci.retries.count == 2`, exit code 0.

---

### Task 4: Optimize `.github/workflows/ci.yml` (`concurrency`, `changes`, `rust-lint` + `rust-test`, unified `conformance-harness`)

**Files:**
- Modify: `.github/workflows/ci.yml`

**Interfaces:**
- Consumes: `.config/nextest.toml`, `PI_CONFORMANCE_RUST_BIN` support from Task 2
- Produces:
  - Top-level `concurrency` (`group: ${{ github.workflow }}-${{ github.ref }}`, `cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}`)
  - `changes` job: runs `git diff --check` + outputs `code` (`true`/`false`)
  - `rust-lint` job (`needs: changes`, `if: needs.changes.outputs.code == 'true'`): `release:sync-lock`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`
  - `rust-test` job (`needs: changes`, `if: needs.changes.outputs.code == 'true'`): installs `cargo-nextest` via `taiki-e/install-action@nextest`, runs `release:sync-lock`, `cargo nextest run --workspace --locked --profile ci`, `cargo test --doc --workspace --locked`
  - `conformance-harness` job (`needs: changes`, `if: needs.changes.outputs.code == 'true'`): runs `npm run build:native`, builds `pi-cli` into the SAME `$HOST_TRIPLE` target dir (`cargo build --locked --target "$HOST_TRIPLE" -p pi-cli`), exports `PI_CONFORMANCE_RUST_BIN="$PWD/target/$HOST_TRIPLE/debug/pi"`, includes `rust-standalone-driver` in the Node test list, and runs Node + PTY conformance suites
  - `tool-platforms`, `node-host`, `native-bridge`, `mcp-conformance`: all declare `needs: changes` and `if: needs.changes.outputs.code == 'true'`

- [ ] **Step 1: Edit `.github/workflows/ci.yml`**

Apply the structure above, keeping `changes` shell logic conservative:
- Always output `code=true` on `push` (non-PR) events or if `git diff --name-only` fails.
- On `pull_request`, inspect `git diff --name-only "$base" HEAD`; set `code=false` only when at least one file changed AND every changed path matches `^(.*/)?[^/]+\.md$|^docs/|^assets/|^LICENSE|^\.gitignore$|^\.editorconfig$`.
- Keep `git diff --check "$base" HEAD --` running unconditionally in `changes` so docs-only PRs still validate patch whitespace.

- [ ] **Step 2: Validate `.github/workflows/ci.yml` YAML and `changes` regex logic**

Run:
```bash
python3 -c 'import yaml; d = yaml.safe_load(open(".github/workflows/ci.yml")); print(sorted(d["jobs"].keys()))'
git diff --check
```
Expected: valid YAML listing `['changes', 'conformance-harness', 'mcp-conformance', 'native-bridge', 'node-host', 'rust-lint', 'rust-test', 'tool-platforms']`, and `git diff --check` exits 0.

- [ ] **Step 3: Run GitNexus `detect-changes`, commit, push, and verify live CI run**

Run:
```bash
node .gitnexus/run.cjs detect-changes --scope all --repo .
```
Commit all tasks cleanly, push to `origin/main`, and verify the live GitHub Actions CI run turns green with the expected ~4–6 minute runtime!
