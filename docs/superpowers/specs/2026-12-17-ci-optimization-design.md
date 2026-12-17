# CI Optimization Design (`pi-rs`)

## Intent & Why

Recent CI runs on `pi-rs` take 17–18 minutes end-to-end, frequently fail from single timing-sensitive test flakes in the monolithic `rust` job, and burn duplicate runner time on rapid follow-up pushes or docs-only edits.

Investigation of live CI logs (`49984479680`, `49987071725`) revealed two unexpected root causes dominating runtime:
1. **`crates/pi-plugin-manager/build.rs` always marks itself dirty on shallow GitHub checkouts**: it unconditionally emits `cargo:rerun-if-changed=.git/packed-refs`, which does not exist in shallow clones (`actions/checkout@v4`). Cargo treats missing `rerun-if-changed` paths as perpetually stale, recompiling `pi-plugin-manager -> pi-coding -> pi-daemon -> pi-cli` on every invocation and busting `Swatinem/rust-cache`.
2. **`conformance-harness` compiles the workspace twice and relinks `pi-cli` 20 times**:
   - `npm run build:native` builds `pi-napi` into `target/<host-triple>/debug/` (passing `--target`).
   - Then 19 `.test.mjs` files + `C10_tui_test.py` each spawn `cargo build --locked -p pi-cli` (no `--target`), rebuilding the entire workspace a second time into `target/debug/` (~146s) and then triggering the missing-`packed-refs` rebuild 17 more times (~34s each ≈ 9.5 min).
   - Actual execution time of all 39 `.test.mjs` files + PTY tests combined is only ~2 minutes.

## Goals, Non-Goals, Anti-Goals

- **Goals**:
  - Reduce end-to-end CI wall-clock time from ~17–18 minutes to ~4–6 minutes without reducing test coverage on PRs or `main`.
  - Eliminate single-test timing-flake red builds in `rust` while keeping flaky tests visible in CI output.
  - Cancel superseded PR runs automatically and skip heavy build/test jobs on docs-only PRs.
- **Non-Goals**:
  - Changing release builds (`release.yml`), `legacy-core-conformance.yml`, or `nightly-stability.yml`.
  - Reducing PR verification scope (e.g., deferring cross-platform tests to post-merge).
  - Introducing self-hosted runners or paid third-party caching services.
- **Anti-Goals**:
  - Silently hiding real test regressions (retries must be small and bounded, and failures after retries still fail CI).
  - Breaking local ad-hoc execution of individual conformance tests (`node --test conformance/legacy-pi-core/test/C04-...` must still build `pi-cli` automatically when `PI_CONFORMANCE_RUST_BIN` is unset).

## Constraints

- `main` ruleset (`29119385`) enforces only `deletion` and `non_fast_forward` (no hardcoded required check names).
- No in-repo test hardcodes job names from `.github/workflows/ci.yml`.
- Workspace builds in CI must continue passing `--locked` after `release:sync-lock` so Release Please PRs stay green.

## Approaches Considered

1. **Approach 1 (Minimal surgical fixes)**: Fix `build.rs` + prebuild `pi-cli` + add `concurrency` and docs path-filter; keep monolithic `rust` job with `cargo test`.
   - *Trade-off*: Cuts `conformance-harness` dramatically, but `rust` stays serial (~7–10 min) and sensitive to single-test timing flakes.
2. **Approach 2 (Selected — Comprehensive speed + `nextest` stability)**: Everything in Approach 1, plus split `rust` into parallel `rust-lint` and `rust-test` (using `cargo-nextest` with bounded CI retries), and align `conformance-harness` `pi-cli` + `pi-napi` builds to the same `--target` directory so 100% of compiled rlibs are shared.
   - *Note on `conformance-harness` sharding*: Because live profiling proved actual test runtime is only ~2 min once duplicate builds are removed, keeping `conformance-harness` as a single job (~4 min total) matches or beats `rust-lint`/`rust-test` without doubling Rust link time across two runners. Sharding remains trivial to add later if test runtime grows past ~4 min.
3. **Approach 3 (PR / `main` tiered gating)**: Drop Windows/macOS and full conformance from PRs.
   - *Trade-off*: Faster PRs (~2–3 min), but allows cross-platform and conformance regressions onto `main`. Rejected to keep PR verification complete.

## Design

### 1. Fix shallow-clone rebuild bug (`crates/pi-plugin-manager/build.rs`)
- Emit `cargo:rerun-if-changed=<path>` for `.git/HEAD`, `.git/refs`, and `.git/packed-refs` only when `path.exists()`.
- When `.git/HEAD` points to a symbolic ref (e.g., `ref: refs/heads/main`), also emit `rerun-if-changed` for that resolved ref file if it exists.
- Keep `PI_PLUGIN_SOURCE_REVISION` and `PI_PLUGIN_RUST_VERSION` behavior unchanged.

### 2. Share one `pi-cli` + `pi-napi` build across conformance tests
- Add `resolveRustStandaloneDriver({ repositoryRoot })` to `conformance/legacy-pi-core/drivers/rust-standalone.mjs`:
  - If `process.env.PI_CONFORMANCE_RUST_BIN` is set and non-empty, resolve and hash it directly without calling `cargo build`.
  - Otherwise, fall back to running `cargo build --locked -p pi-cli` once per process and resolving `target/debug/pi` (`.exe` on Windows).
- Update the 19 `.test.mjs` conformance test files to call `resolveRustStandaloneDriver` instead of duplicating inline `cargo build --locked -p pi-cli` boilerplate.
- Update `conformance/legacy-pi-core/test/C10_tui_test.py` to honor `PI_CONFORMANCE_RUST_BIN` when set (falling back to `target/debug/pi`).
- In `.github/workflows/ci.yml`'s `conformance-harness` job:
  - Run `npm run build:native` (builds `pi-napi` into `target/$HOST_TRIPLE/debug/` and syncs `Cargo.lock`).
  - Run `cargo build --locked --target "$HOST_TRIPLE" -p pi-cli` in the same step so it reuses all compiled rlibs from `pi-napi` and only links `pi`.
  - Export `PI_CONFORMANCE_RUST_BIN="$PWD/target/$HOST_TRIPLE/debug/pi"` for both the Node conformance step and the PTY step.

### 3. Split `rust` into `rust-lint` + `rust-test` with `cargo-nextest`
- Add `.config/nextest.toml`:
  - `[profile.ci]` with `fail-fast = false`, `retries = { backoff = "fixed", count = 2, delay = "1s" }`, `slow-timeout = { period = "60s", terminate-after = 3 }`, and `status-level = "pass"` / `final-status-level = "flaky"` so flaky retries are clearly surfaced in logs.
- In `.github/workflows/ci.yml`:
  - **`rust-lint`**: runs `git diff --check`, `release:sync-lock`, `cargo fmt --all -- --check`, and `cargo clippy --workspace --all-targets --locked -- -D warnings`.
  - **`rust-test`**: installs `cargo-nextest` via `taiki-e/install-action@nextest`, runs `release:sync-lock`, `cargo nextest run --workspace --locked --profile ci`, and `cargo test --doc --workspace --locked`.

### 4. Concurrency and docs-only path filtering (`.github/workflows/ci.yml`)
- Top-level `concurrency`:
  ```yaml
  concurrency:
    group: ${{ github.workflow }}-${{ github.ref }}
    cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}
  ```
- Lightweight `changes` gate job (runs in ~5s on `ubuntu-24.04` with `git diff --name-only`):
  - Always runs patch whitespace check (`git diff --check`).
  - Outputs `code=true|false`:
    - On `push` to `main` (or if base commit cannot be resolved): `code=true` (always run full CI on `main`).
    - On `pull_request`: `code=false` ONLY when every changed file matches pure documentation paths (`**/*.md`, `docs/**`, `assets/**`, `LICENSE*`, `.gitignore`, `.editorconfig`); otherwise `code=true`.
  - Heavy jobs (`rust-lint`, `rust-test`, `conformance-harness`, `tool-platforms`, `node-host`, `native-bridge`, `mcp-conformance`) declare `needs: changes` and `if: needs.changes.outputs.code == 'true'`.

## Verification Plan

- Rust: `cargo check -p pi-plugin-manager`, test that repeated `cargo build --locked -p pi-cli` does not recompile `pi-plugin-manager`, and validate `.config/nextest.toml` syntax if `cargo-nextest` is installed (or verify in CI).
- Conformance: run a targeted conformance test both with and without `PI_CONFORMANCE_RUST_BIN` set (`C02-01.test.mjs`, `C10_tui_test.py`) to prove both fast-path reuse and local fallback work.
- Workflow: YAML syntax check + `git diff --check`, then verify on real GitHub Actions run after push.
