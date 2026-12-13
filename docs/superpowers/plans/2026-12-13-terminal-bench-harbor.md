# Terminal-Bench 2.0 (Harbor) Integration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Enable local Terminal-Bench 2.0 (89 containerized CLI tasks) evaluation for `pi-rs` via the official Harbor `BaseInstalledAgent` framework using static Linux `pi` binaries, automatic loopback gateway relaying for host `ferry`, and full ATIF trajectory/token reporting.

**Architecture:** `scripts/harbor_pi_rs_core.py` holds all Python 3.9+ stdlib pure logic (binary arch resolution, loopback URL & relay port rewriting, isolated `0600` config synthesis with host env expansion, credential validation, POSIX stdin-piped CLI command construction, and Pi v4 session/NDJSON parsing with terminal error detection). `scripts/harbor_pi_rs.py` wraps that core into Harbor 0.28.0's `BaseInstalledAgent` (`PiRsAgent`) for Python 3.12+ execution under `uvx`. `scripts/build-pi-linux.sh` builds portable static `musl` Linux `pi` binaries in cached Docker volumes, and `scripts/tbench-eval.py` provides a 1-command launcher with ephemeral private-network TCP relaying for `127.0.0.1` model gateways.

**Tech Stack:** Shell (`scripts/build-pi-linux.sh`), Python 3.9+ stdlib (`harbor_pi_rs_core.py`, `tbench-eval.py`, `unittest`), Python 3.12+ / Harbor `>=0.28.0` via `uvx` (`harbor_pi_rs.py`), Docker (`colima` + `docker` CLI on macOS Apple Silicon).

**Spec:** `docs/superpowers/specs/2026-12-13-terminal-bench-harbor-design.md`

## Global Constraints

- Zero modifications to Rust crates (`crates/*`, `domains/*`, `apps/pi-cli`, `apps/pi-eval`) unless a verified Linux musl compilation blocker arises (which must be ruled and scoped explicitly).
- `scripts/harbor_pi_rs_core.py`, `scripts/tbench-eval.py`, and `scripts/tests/test_harbor_pi_rs.py` MUST run on macOS system Python 3.9+ stdlib only (`from __future__ import annotations`, zero third-party imports, zero `harbor` import required for unit tests).
- Never write API keys into Harbor `logs_dir`, `trajectory.json`, process `env` passed to `pi` (which child `bash` tools inherit), or git-tracked files.
- Never pass task instructions on command-line `argv` (always pipe via `stdin` after `unset`ting the temporary env var).
- Never pass `--tools` on `pi` CLI; write `tools` exclusively to isolated `settings.json` `defaultTools` so `--feature hashline` preserves automatic feature tools.
- Pinned Rust version in `rust-toolchain.toml` is `1.98.0`.
- Run GitNexus `detect-changes` before committing (`node .gitnexus/run.cjs detect-changes --scope all --repo .`).

## Review Focus

1. **Loopback URL rewriting with IPv6, custom ports, and port relay map:** `rewrite_models_json_for_container` must rewrite `http://127.0.0.1:8790/v1`, `http://localhost:8790/v1`, and `http://[::1]:8790/v1` (with and without `port_map`), preserve path/query strings, leave non-loopback `https://api.openai.com/v1` unchanged, and never mutate the caller's input dictionary (pinned in Task 1).
2. **Host env-var credential materialization without env leakage:** `$ENV_VAR` and `${ENV_VAR}` placeholders in `models.json` (`apiKey` and `headers`) and standard env-var-authenticated providers (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`) must be materialized into `0600` `models.json`/`auth.json` files while keeping provider keys out of `build_pi_run_command`'s environment dictionary (pinned in Task 1).
3. **Silent `stopReason: "error"` and empty-session detection in `pi --mode json`:** When `pi --print --mode json` exits `0` after a gateway/auth/rate-limit failure (`stopReason: "error"` on the final assistant message, or zero assistant messages), `extract_usage_and_steps` must report `terminal_error`, whereas an earlier error followed by a recovered `stopReason: "stop"` turn must NOT set `terminal_error` (pinned in Task 1).
4. **Harbor 0.28.0 `BaseInstalledAgent` runtime compatibility & concurrent lazy arch build lock:** `PiRsAgent` must cleanly import under real `uvx --python 3.12 --from harbor`, satisfy `BaseInstalledAgent` / `PiRsOptions` / `AgentCapabilities`, pass `check_model_credentials` for `ferry-openai/ferry-gpt-6-2-sol`, raise Harbor's `NonZeroAgentExitCodeError` / classified `ApiError` on `terminal_error`, and guard lazy arch builds with `fcntl.flock` (pinned in Task 2 & Task 4).
5. **Ephemeral TCP relay private-peer enforcement & Harbor CLI flag accuracy:** `tbench-eval.py`'s loopback TCP relay must forward bytes end-to-end from loopback/private peers, reject non-private source IPs, cleanly shut down on exit/exception, and translate `--limit`/`--task`/`--n-concurrent`/`--jobs-dir` to verified `harbor 0.28.0` CLI flags (pinned in Task 3 & Task 4).

---

### Task 1: Pure Core Module `scripts/harbor_pi_rs_core.py` and Offline Unit Tests

**Files:**
- Create: `scripts/harbor_pi_rs_core.py`
- Create: `scripts/tests/test_harbor_pi_rs.py`

**Interfaces:**
- Consumes: Host `~/.pi/agent/{models.json, auth.json, settings.json}` schema; Pi v4 session `.jsonl` (`type == "message"`, `message.role`, `usage.{input,output,cacheRead,cacheWrite,cost.total}`, `stopReason`, `errorMessage`, `content` blocks) and `pi --mode json` NDJSON (`type == "message_end"`).
- Produces (imported by Tasks 2 and 3):
  - `REMOTE_AGENT_DIR = "/tmp/harbor-pi-rs-agent"`
  - `REMOTE_PI_BIN = "/usr/local/bin/pi"`
  - `normalize_arch(uname_machine: str) -> str` (`"aarch64"` or `"x86_64"`, raises `ValueError` otherwise)
  - `binary_name_for_arch(arch: str) -> str` (`"pi-linux-aarch64"` or `"pi-linux-x86_64"`)
  - `resolve_binary_for_uname(uname_machine: str, bin_dir: Path) -> Path`
  - `parse_provider_and_model(model_name: str | None) -> tuple[str | None, str]`
  - `parse_port_map(raw: str | None) -> dict[int, int]`
  - `extract_loopback_ports(models_data: dict[str, Any], provider: str | None = None) -> list[int]`
  - `rewrite_models_json_for_container(models_data: dict[str, Any], host_gateway: str, port_map: dict[int, int] | None = None) -> dict[str, Any]`
  - `expand_env_templates(value: str, env: Mapping[str, str]) -> str`
  - `parse_feature_overrides(raw: str | None) -> dict[str, bool]` (maps kebab/snake/camel to exact `pi-settings` JSON keys)
  - `build_container_agent_files(source_agent_dir: Path, *, provider: str | None, host_gateway: str, port_map: dict[int, int] | None, tools: str | None, features: str | None, env: Mapping[str, str]) -> dict[str, str]`
  - `validate_local_credentials(provider: str | None, model_id: str, source_agent_dir: Path, env: Mapping[str, str]) -> str | None` (`None` when valid, descriptive error string when missing)
  - `build_pi_run_command(*, instruction: str, provider: str | None, model_id: str, session_dir: str, log_path: str, thinking: str | None = None) -> tuple[str, dict[str, str]]`
  - `ParsedPiRun` dataclass (`n_input_tokens: int`, `n_cache_tokens: int`, `n_output_tokens: int`, `cost_usd: float | None`, `assistant_count: int`, `terminal_error: str | None`, `steps: list[dict[str, Any]]`)
  - `extract_usage_and_steps(logs_dir: Path) -> ParsedPiRun`

- [ ] **Step 1: Write failing unit tests in `scripts/tests/test_harbor_pi_rs.py`**

Add tests covering all core functions and Review Focus items 1–3:
1. `test_arch_normalization_and_binary_resolution`: tests `aarch64`, `arm64`, `x86_64`, `amd64`, invalid arch `riscv64`, and actionable `FileNotFoundError` mentioning `./scripts/build-pi-linux.sh --arch amd64`.
2. `test_rewrite_models_json_loopback_ipv4_localhost_ipv6_and_port_map`: verifies `127.0.0.1:8790`, `localhost:8790`, `[::1]:8790` with `port_map={8790: 54321}` rewrite to `host.lima.internal:54321` preserving `/v1?x=1`, external `https://api.openai.com/v1` stays untouched, and input dict is not mutated.
3. `test_build_container_agent_files_materializes_env_credentials_and_settings`: verifies `$MY_KEY` / `${MY_HEADER}` expansion in `models.json`, `OPENAI_API_KEY` materialization into `auth.json` when provider is `openai`, `defaultTools` in `settings.json`, camelCase `features` (`hashline`, `promptTemplates`, `sessionTransfer`), and `memory.json` defaulting to `enabled: false` (and `true` when `memory=true`).
4. `test_validate_local_credentials_accepts_models_auth_env_and_rejects_missing`: verifies `ferry-openai` via `models.json` `apiKey`, provider via `auth.json`, provider via `ANTHROPIC_API_KEY`, and error message when unknown provider has no credentials.
5. `test_build_pi_run_command_hides_instruction_from_argv_and_omits_cli_tools`: verifies `instruction` only appears in the returned `env` map (under a random `PI_TBENCH_INSTRUCTION_*` key), the shell command immediately `unset`s that env var, pipes via `printf '%s'`, includes `--print --mode json --agent-dir /tmp/harbor-pi-rs-agent --no-approve --no-extensions`, does NOT contain `--tools`, and uses POSIX fd-3 exit-code capture.
6. `test_extract_usage_and_steps_parses_session_jsonl_ndjson_fallback_and_terminal_errors`:
   - Realistic Pi v4 session `.jsonl` with user prompt -> assistant (thinking + text + toolCall) -> toolResult -> assistant final stop: asserts exact `n_input_tokens = input + cacheRead + cacheWrite`, `n_cache_tokens = cacheRead`, `n_output_tokens`, `cost_usd`, `assistant_count == 2`, `terminal_error is None`, and ATIF step count/roles.
   - Recovery case: turn 1 assistant has `stopReason: "error"` followed by turn 2 `stopReason: "stop"`: asserts `terminal_error is None`.
   - Terminal error case: final assistant message has `stopReason: "error"` and `errorMessage: "API Error: 500 Internal server error"`: asserts `terminal_error` contains `"500 Internal server error"`.
   - Empty / zero-assistant fallback via `pi.jsonl` NDJSON: asserts `assistant_count == 0` sets `terminal_error`, and valid `message_end` NDJSON events parse when no session file exists.

- [ ] **Step 2: Run Python tests to verify RED**

Run: `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s scripts/tests -v`
Expected: `test_harbor_pi_rs` FAILS with `ModuleNotFoundError: No module named 'harbor_pi_rs_core'` (while existing `test_swebench_eval` stays green).

- [ ] **Step 3: Implement `scripts/harbor_pi_rs_core.py`**

Implement all functions in the Interfaces block using Python 3.9+ stdlib only (`from __future__ import annotations`, `copy`, `dataclasses`, `json`, `os`, `pathlib`, `re`, `shlex`, `typing`, `urllib.parse`, `uuid`).

- [ ] **Step 4: Run Python unit tests to verify GREEN**

Run: `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s scripts/tests -v`
Expected: All existing `test_swebench_eval` tests (8/8) + all new `test_harbor_pi_rs` tests PASS.

- [ ] **Step 5: Run GitNexus check and commit Task 1**

Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Commit:
```bash
git add scripts/harbor_pi_rs_core.py scripts/tests/test_harbor_pi_rs.py
git commit -m "feat(eval): add pure core helpers and tests for Harbor pi-rs adapter"
```

---

### Task 2: Harbor `BaseInstalledAgent` Adapter `scripts/harbor_pi_rs.py` and Linux Builder `scripts/build-pi-linux.sh`

**Files:**
- Create: `scripts/harbor_pi_rs.py`
- Create: `scripts/build-pi-linux.sh` (chmod `+x`)
- Modify: `scripts/tests/test_harbor_pi_rs.py` (add builder script argument/syntax checks and `PiRsAgent` error-classification helper tests)

**Interfaces:**
- Consumes: All helpers from `scripts/harbor_pi_rs_core.py` (Task 1); Harbor `>=0.28.0` (`BaseInstalledAgent`, `InstalledAgentOptions`, `AgentCapabilities`, `BaseEnvironment`, `AgentContext`, `NonZeroAgentExitCodeError`, `Trajectory`, `Step`, `ToolCall`, `Observation`, `ObservationResult`, `Metrics`, `FinalMetrics`, `format_trajectory_json`).
- Produces:
  - `scripts/build-pi-linux.sh`: `--arch <arm64|amd64|all>`, `--profile <release|debug>`, `--output-dir <DIR>` (default `.eval/bin`), `--rust-image <IMAGE>` (default `rust:1.98-alpine`); writes `<output-dir>/pi-linux-aarch64` / `<output-dir>/pi-linux-x86_64`.
  - `scripts/harbor_pi_rs.py`: `PiRsOptions(InstalledAgentOptions)` and `PiRsAgent(BaseInstalledAgent)` loadable via `PYTHONPATH=scripts harbor run --agent harbor_pi_rs:PiRsAgent`.

- [ ] **Step 1: Add failing tests in `scripts/tests/test_harbor_pi_rs.py`**

Add tests checking:
1. `scripts/build-pi-linux.sh --help` exits 0 and documents `--arch`, `--profile`, `--output-dir`.
2. `scripts/harbor_pi_rs.py` passes `py_compile` syntax check under Python 3.9 (using `from __future__ import annotations`) and exposes `PiRsAgent` / `PiRsOptions` definitions.

- [ ] **Step 2: Run tests to verify RED**

Run: `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest scripts/tests/test_harbor_pi_rs.py -v`
Expected: FAIL (missing `scripts/build-pi-linux.sh` and `scripts/harbor_pi_rs.py`).

- [ ] **Step 3: Implement `scripts/build-pi-linux.sh` and `scripts/harbor_pi_rs.py`**

- `scripts/build-pi-linux.sh`:
  - POSIX bash (`#!/usr/bin/env bash`, `set -euo pipefail`).
  - Parses `--arch <arm64|amd64|all>` (default: host `uname -m` normalized to `arm64`/`amd64`), `--profile <release|debug>` (default `release`), `--output-dir` (default `.eval/bin`), `--rust-image` (default `rust:1.98-alpine`), `--help`.
  - Builds a tiny cached builder Docker image `pi-rs-linux-builder:1.98-<arch>` once (`FROM rust:1.98-alpine`, `RUN apk add --no-cache musl-dev gcc`) so repeated runs skip `apk add`.
  - Runs `docker run --rm --platform linux/<arch>` mounting repo root at `/src` and persistent named Docker volumes `pi-rs-cargo-registry`, `pi-rs-cargo-git`, `pi-rs-target-linux-<arch>` (`CARGO_TARGET_DIR=/target`), building `cargo build --locked --bin pi [--release] --target <musl_target>` with `RUSTFLAGS="-C target-feature=+crt-static"`, and atomically installing `<output-dir>/pi-linux-<uname_arch>`.
- `scripts/harbor_pi_rs.py`:
  - Implements `PiRsOptions(InstalledAgentOptions)` (`bin_dir`, `agent_dir`, `host_gateway`, `loopback_port_map`, `auto_build`, `tools`, `features`, `thinking`).
  - Implements `PiRsAgent(BaseInstalledAgent)`:
    - `name() -> "pi-rs"`, `capabilities = AgentCapabilities(reasoning_effort=True, atif=True)`, `options_model = PiRsOptions`.
    - `check_model_credentials(...)`: delegates to `validate_local_credentials(...)` and raises `MissingModelCredentialError` when invalid.
    - `get_version_command() -> "/usr/local/bin/pi --version"`.
    - `install(environment)`: probes `uname -m`, resolves binary via `resolve_binary_for_uname`; if missing and `options.auto_build` is `True`, acquires `fcntl.flock` on `<bin_dir>/.build-<arch>.lock`, runs `scripts/build-pi-linux.sh --arch <arch> --output-dir <bin_dir>`, and re-resolves; uploads binary to `/usr/local/bin/pi` and sets `chmod 755`.
    - `configure(environment)`: probes `host.lima.internal` vs `host.docker.internal` in-container when loopback URLs exist and no explicit `host_gateway` was given; calls `build_container_agent_files(...)` with `parse_port_map(options.loopback_port_map)` and host `os.environ`; uploads each config file via `self._upload_config_text(...)` into `/tmp/harbor-pi-rs-agent/<name>`.
    - `run(instruction, environment, context)`: `@with_prompt_template`, executes `build_pi_run_command(...)` via `exec_as_agent`, then checks `extract_usage_and_steps(self.logs_dir)` and raises `NonZeroAgentExitCodeError` (or matched `ERROR_PATTERNS` subclass!) if `terminal_error` is set.
    - `populate_context_post_run(context)`: populates `context.n_input_tokens`, `context.n_cache_tokens`, `context.n_output_tokens`, `context.cost_usd`, and writes ATIF `<logs_dir>/trajectory.json` using `harbor.models.trajectories` + `format_trajectory_json`.

- [ ] **Step 4: Run tests to verify GREEN**

Run:
```bash
chmod +x scripts/build-pi-linux.sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s scripts/tests -v
```
Expected: All tests PASS.

- [ ] **Step 5: Run GitNexus check and commit Task 2**

Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Commit:
```bash
git add scripts/build-pi-linux.sh scripts/harbor_pi_rs.py scripts/tests/test_harbor_pi_rs.py
git commit -m "feat(eval): add Harbor BaseInstalledAgent adapter and static Linux pi builder"
```

---

### Task 3: Ergonomic Runner Wrapper `scripts/tbench-eval.py`, Ephemeral Loopback Relay, Tests, and Docs

**Files:**
- Create: `scripts/tbench-eval.py` (chmod `+x`)
- Modify: `scripts/tests/test_harbor_pi_rs.py`
- Modify: `apps/pi-eval/README.md`

**Interfaces:**
- Consumes: `scripts/harbor_pi_rs_core.py` (Task 1), `scripts/build-pi-linux.sh` and `scripts/harbor_pi_rs.py` (Task 2), Harbor CLI (`harbor run --dataset ... --agent harbor_pi_rs:PiRsAgent ...`).
- Produces: Executable `scripts/tbench-eval.py` with `LoopbackTcpRelay` (private-peer-filtered TCP relay to `127.0.0.1:<port>`), default `provider`/`model` resolution from `~/.pi/agent/settings.json`, auto-build + `--dry-run`, and `apps/pi-eval/README.md` Terminal-Bench 2.0 documentation.

- [ ] **Step 1: Write failing tests for `scripts/tbench-eval.py` in `scripts/tests/test_harbor_pi_rs.py`**

Add tests covering:
1. `test_loopback_tcp_relay_forwards_bytes_and_blocks_public_peer_ips`:
   - Starts a local echo TCP server on `127.0.0.1:0`; starts `LoopbackTcpRelay(target_port=echo_port)` (binding on `127.0.0.1:0` in test or `0.0.0.0:0`); sends `"ping"` through the relay and asserts `"ping"` echoed back; verifies `_is_allowed_peer_ip` accepts `127.0.0.1`, `10.0.2.2`, `172.17.0.2`, `192.168.5.2`, `fe80::1`, `::1` and rejects public IP `8.8.8.8`.
2. `test_tbench_eval_dry_run_resolves_defaults_and_harbor_flags`:
   - Creates temp `agent_dir` with `settings.json` (`defaultProvider: "ferry-openai"`, `defaultModel: "ferry-gpt-6-2-sol"`) and `models.json` (`http://127.0.0.1:8790/v1`); invokes `scripts/tbench-eval.py --agent-dir <dir> --limit 2 --task hello-world --feature hashline --tools read,write,edit,bash --dry-run`; asserts exit `0`, output contains `--dataset terminal-bench@2.0`, `--agent harbor_pi_rs:PiRsAgent`, `--model ferry-openai/ferry-gpt-6-2-sol`, `--ak features=hashline`, `--ak tools=read,write,edit,bash`, and `PYTHONPATH`.

- [ ] **Step 2: Run tests to verify RED**

Run: `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest scripts/tests/test_harbor_pi_rs.py -v`
Expected: FAIL (`scripts/tbench-eval.py` missing).

- [ ] **Step 3: Implement `scripts/tbench-eval.py` and update `apps/pi-eval/README.md`**

- Implement `scripts/tbench-eval.py` (`#!/usr/bin/env python3`, `from __future__ import annotations`, stdlib only):
  - `LoopbackTcpRelay` context manager using `socketserver.ThreadingTCPServer` (`allow_reuse_address = True`, `daemon_threads = True`) enforcing `_is_allowed_peer_ip(ip)` (loopback / private / link-local only) and forwarding bi-directionally to `127.0.0.1:<target_port>` with clean shutdown in `__exit__`.
  - Resolves `provider`/`model` from CLI -> `PI_PROVIDER`/`PI_MODEL` -> `<agent_dir>/settings.json`.
  - Runs `scripts/build-pi-linux.sh` if the host-arch binary is missing (unless `--skip-build` or `--dry-run`) or when `--rebuild` is passed.
  - Starts ephemeral relay(s) for any loopback ports returned by `extract_loopback_ports(models_data, provider)` (skipped in `--dry-run`, using placeholder display).
  - Launches Harbor (`--harbor-bin` or `uvx --python 3.12 --from harbor harbor`) with `PYTHONPATH=<repo_root>/scripts:...`, `--dataset`, `--agent harbor_pi_rs:PiRsAgent`, `--model <provider>/<model>`, `--jobs-dir`, `-n <n_concurrent>`, optional `-l <limit>` / `-t <task>` / `--job-name`, and `--ak` options (`bin_dir`, `agent_dir`, `auto_build`, `host_gateway`, `loopback_port_map`, `tools`, `features`, `thinking`).
- Update `apps/pi-eval/README.md` with a concise **Terminal-Bench 2.0 via Harbor** section covering Colima setup, `./scripts/tbench-eval.py --limit 1`, and comparing variants (e.g. `--feature hashline`).

- [ ] **Step 4: Run all tests and diff checks to verify GREEN**

Run:
```bash
chmod +x scripts/tbench-eval.py
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s scripts/tests -v
git diff --check
```
Expected: All Python unit tests PASS and `git diff --check` is clean.

- [ ] **Step 5: Run GitNexus check and commit Task 3**

Run: `node .gitnexus/run.cjs detect-changes --scope all --repo .`
Commit:
```bash
git add scripts/tbench-eval.py scripts/tests/test_harbor_pi_rs.py apps/pi-eval/README.md
git commit -m "feat(eval): add tbench-eval wrapper with loopback relay and docs"
```

---

### Task 4: Local Colima + Docker + `uv` Bootstrap, Real Harbor Flag Audit, and Live 1-Task Terminal-Bench 2.0 Verification

**Files:**
- May refine `scripts/build-pi-linux.sh`, `scripts/harbor_pi_rs.py`, or `scripts/tbench-eval.py` (with regression tests!) if live Harbor `0.28.0` / Alpine musl build / Colima container networking reveals any real-world edge case.

**Interfaces:**
- Consumes: Tasks 1–3 (`scripts/build-pi-linux.sh`, `scripts/harbor_pi_rs_core.py`, `scripts/harbor_pi_rs.py`, `scripts/tbench-eval.py`), Homebrew (`colima`, `docker`, `uv`), local `ferry-openai` gateway (`127.0.0.1:8790`).
- Produces: Verified static Linux `pi` binary (`.eval/bin/pi-linux-aarch64`), verified Harbor `0.28.0` `PiRsAgent` import/registration, and 1 completed live Terminal-Bench 2.0 trial with real verifier score + `trajectory.json`.

- [ ] **Step 1: Install `colima`, `docker`, `uv` via Homebrew and start Colima**

Run:
```bash
brew install colima docker uv
colima start --vm-type=vz --vz-rosetta --cpu 4 --memory 6 --disk 40
docker info --format '{{.Architecture}} {{.OperatingSystem}}'
```
Expected: Docker daemon responds cleanly on `aarch64` with Rosetta enabled.

- [ ] **Step 2: Verify `harbor 0.28.0` CLI flags and `PiRsAgent` Python 3.12 import/credentials check**

Run:
```bash
uvx --python 3.12 --from harbor harbor run --help
PYTHONPATH=scripts uvx --python 3.12 --from harbor python -c "
from harbor_pi_rs import PiRsAgent
print('name:', PiRsAgent.name())
print('capabilities:', PiRsAgent.capabilities)
"
```
Expected: Verify exact `-l`/`-n`/`-t`/`--ak` flags against `scripts/tbench-eval.py` (fix + test any discrepancy immediately!), and confirm `PiRsAgent` imports cleanly under Harbor `0.28.0`.

- [ ] **Step 3: Build static Linux `pi` binary and verify execution inside Alpine & Debian containers**

Run:
```bash
./scripts/build-pi-linux.sh --arch arm64
docker run --rm -v "$(pwd)/.eval/bin/pi-linux-aarch64:/usr/local/bin/pi:ro" alpine:3.20 /usr/local/bin/pi --version
```
Expected: Prints `pi <version>` cleanly inside Alpine (proving true static musl portability!).

- [ ] **Step 4: Run 1 real Terminal-Bench 2.0 task end-to-end with `ferry-openai/ferry-gpt-6-2-sol`**

Run:
```bash
./scripts/tbench-eval.py --limit 1 --jobs-dir .eval/tbench-smoke
```
Expected:
- Container reaches host `ferry` via ephemeral loopback relay (zero connection-refused errors).
- `pi` executes inside the task container and writes `pi.jsonl` + Pi v4 session `.jsonl`.
- Harbor populates `trajectory.json` and token metrics, and runs the official task verifier to produce a real `reward` (`0.0` or `1.0`).
- Record any live-bringup fixes with TDD regression tests and commit cleanly.
