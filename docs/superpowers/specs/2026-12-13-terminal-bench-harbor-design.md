# Design: Terminal-Bench 2.0 Evaluation for `pi-rs` via Harbor

- **Date:** 2026-12-13
- **Status:** Approved
- **Scope:** `scripts/build-pi-linux.sh`, `scripts/harbor_pi_rs_core.py`, `scripts/harbor_pi_rs.py`, `scripts/tbench-eval.py`, `scripts/tests/test_harbor_pi_rs.py`, `apps/pi-eval/README.md`, and optional local Colima/Docker/uv bootstrap

---

## 1. Intent and Why

`pi-rs` needs an authoritative, locally scored benchmark for **real-world CLI & terminal agent work** (shell debugging, git workflows, build systems, data processing, environment troubleshooting) so its Agent Loop and tools can be compared directly against frontier CLI agents (**Codex CLI**, **Claude Code**, **Terminus**) on the public **Terminal-Bench 2.0** leaderboard (`https://www.tbench.ai`).

Unlike SWE-bench (which focuses on single-repo Python issue diffs and requires large per-instance historical Conda images), Terminal-Bench 2.0 has **89 tasks** with lightweight containers and **built-in deterministic local verification scripts** orchestrated by the official **Harbor** framework (`harbor >= 0.28.0`).

Because `apps/pi-cli` already provides full headless execution (`pi --print --mode json --agent-dir ... --session-dir ... --no-approve --no-extensions` with `stdin` prompt input and Pi v4 `.jsonl` session persistence), we can run the **real compiled Linux `pi` binary directly inside each Terminal-Bench container** via Harbor's `BaseInstalledAgent` interface—achieving 100% apples-to-apples parity with Codex CLI / Claude Code with **zero changes to `pi-rs` Rust runtime crates**.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- Build portable, static `musl` Linux `pi` binaries (`aarch64-unknown-linux-musl` and/or `x86_64-unknown-linux-musl`) via a Docker Rust `1.98.0` builder script (`scripts/build-pi-linux.sh`) with persistent Cargo cache volumes so binaries run on any Terminal-Bench base OS (Ubuntu 20.04/22.04/24.04, Debian, Alpine) without glibc version mismatches.
- Provide a Harbor `BaseInstalledAgent` adapter (`scripts/harbor_pi_rs.py`, backed by pure Python 3.9+ stdlib logic in `scripts/harbor_pi_rs_core.py`) that:
  - Detects container CPU architecture (`uname -m`) and uploads the matching static Linux `pi` binary to `/usr/local/bin/pi`.
  - Uploads isolated agent config (`/tmp/harbor-pi-rs-agent/{models.json, auth.json, settings.json, memory.json}`, chmod `600`) from host `PI_AGENT_DIR` / `~/.pi/agent`, rewriting host loopback endpoints (`127.0.0.1` / `localhost`) to the container-reachable host gateway (`host.lima.internal` / `host.docker.internal`, auto-probed in-container or explicitly overridden) so local gateways such as `ferry-openai` (`http://127.0.0.1:8790/v1`) work out of the box.
  - Overrides `check_model_credentials` so custom providers defined in local `models.json` / `auth.json` pass Harbor preflight checks without requiring LiteLLM provider env vars.
  - Pipes the task instruction via `stdin` (keeping it out of process `argv` so task `pkill -f` commands cannot terminate `pi`) and invokes `pi --print --mode json --agent-dir /tmp/harbor-pi-rs-agent --session-dir <logs_dir>/pi/sessions --no-approve --no-extensions ...`.
  - Parses Pi v4 session `.jsonl` (falling back to raw NDJSON `pi.jsonl`) in `populate_context_post_run` to populate Harbor's `AgentContext` (`n_input_tokens`, `n_output_tokens`, `n_cache_tokens`, `cost_usd`) and emit standard ATIF `trajectory.json`.
- Provide an ergonomic top-level wrapper CLI (`scripts/tbench-eval.py`, Python 3.9+ stdlib) that checks prerequisites (`docker`, `uv`), invokes `scripts/build-pi-linux.sh` when the binary is absent or `--rebuild` is passed, and drives `uvx --python 3.12 --from harbor harbor run --dataset terminal-bench@2.0 --agent harbor_pi_rs:PiRsAgent ...` with clean slicing and variant flags (`--limit`, `--task`, `--n-concurrent`, `--provider`, `--model`, `--thinking`, `--tools`, `--feature`, `--jobs-dir`, `--dry-run`).
- Provide offline deterministic unit tests (`scripts/tests/test_harbor_pi_rs.py`) runnable under macOS system Python 3.9+ without Docker, Harbor, or network access, plus a Harbor-runtime import/instantiation smoke check when `uv` is available.
- Support local host bootstrap (`brew install colima docker uv`, `colima start --vm-type=vz --vz-rosetta --cpu 4 --memory 6 --disk 40`) and verify end-to-end on 1 real Terminal-Bench 2.0 task with local `ferry-openai` / `ferry-gpt-6-2-sol`.

### Non-Goals
- No changes to Rust crates (`crates/*`, `domains/*`, `apps/pi-cli`, `apps/pi-eval`) unless a genuine Linux musl compilation blocker is encountered (any such fix would be scoped separately).
- No cloud sandbox backends (Modal, Daytona, E2B) in v1—local Docker only.
- No automated submission or publishing to `tbench.ai` leaderboards.
- No Node/JS extension execution inside Terminal-Bench containers (runs with `--no-extensions`).

### Anti-Goals
- **Credential leakage:** Never write API keys from `models.json` / `auth.json` into Harbor `logs_dir`, trajectory files, stdout/stderr, or git-tracked files.
- **glibc breakage:** Never ship a dynamically linked Ubuntu 24.04 binary that fails with `GLIBC_2.39 not found` on Debian Bullseye / Ubuntu 20.04 / Alpine task images.
- **`pkill -f` self-termination:** Never pass the task prompt text as a CLI argument on the shell command line.
- **Python 3.9 test breakage:** Never make `python3 -m unittest discover -s scripts/tests` depend on Python 3.12 or installed `harbor` packages.

---

## 3. Approaches Considered

1. **Harbor `BaseInstalledAgent` running native static Linux `pi` binary inside task containers (Selected):**
   - *How:* Compile static `musl` Linux `pi` binary once via Docker builder (cached volume), upload into each task container during `install()`, upload isolated `models.json`/`settings.json` during `configure()`, run `pi --print --mode json` inside the container, and parse Pi v4 session logs into Harbor `AgentContext` + ATIF `trajectory.json`.
   - *Why selected:* Zero changes to `pi-rs` core runtime; exercises the exact production `pi` tool implementations (`read`, `write`, `edit`, `hashline_edit`, `bash`, `grep`, `find`, `ls`) inside the task container for true apples-to-apples comparison against Codex CLI and Claude Code; cleanly handles local `ferry` gateways and custom `models.json`.
2. **Harbor `BaseAgent` running macOS host `pi` over `environment.exec(...)`:**
   - *Trade-off:* Avoids compiling a Linux `pi` binary, but requires building and maintaining remote container-bridged replacements for all 7+ coding tools (`read`, `write`, `edit`, `hashline_edit`, `bash`, `grep`, `find`, `ls`) in Rust/Python, diverging from real `pi` behavior and adding significant maintenance burden.
3. **Reuse Harbor's built-in `--agent pi` directly:**
   - *Trade-off:* Harbor's built-in `Pi` agent installs the legacy Node.js npm package `@earendil-works/pi-coding-agent` via `nvm`, uses `PI_CODING_AGENT_DIR` (whereas `pi-rs` uses `PI_AGENT_DIR` / `--agent-dir`), and runs `node -e` for log filtering—so it cannot test `pi-rs` without our dedicated `PiRsAgent` subclass.

---

## 4. Constraints

- **Host environment:** macOS Apple Silicon (`arm64`), 12 cores, 36 GiB RAM, ~71 GiB free disk space, system `python3` 3.9.6, Homebrew installed. Harbor `0.28.0` requires Python `>= 3.12`, so Harbor is invoked via `uvx --python 3.12 --from harbor harbor ...` while repo test suites remain runnable on system Python 3.9+.
- **Pinned Rust toolchain:** `rust-toolchain.toml` pins Rust `1.98.0`. Linux builds must use Rust `1.98.0` (matching workspace `rust-version = "1.98"`).
- **Local model gateway:** User's `~/.pi/agent/models.json` defines `ferry-openai` and `ferry-anthropic` targeting `http://127.0.0.1:8790/v1` with embedded `apiKey`s (no `auth.json`). Container networking must reach this host loopback service cleanly.
- **Container runtime licensing:** Recommend open-source MIT **Colima + `docker` CLI** (`brew install colima docker uv`, `colima start --vm-type=vz --vz-rosetta --cpu 4 --memory 6 --disk 40`), while keeping all scripts compatible with standard Docker sockets (Colima, OrbStack, or Docker Desktop).

---

## 5. Detailed Design

### 5.1 `scripts/build-pi-linux.sh` (Static Linux `pi` Builder)

Builds portable static `musl` binaries for `pi-cli` using Docker so no macOS cross-toolchain is needed:

```text
scripts/build-pi-linux.sh
  --arch <arm64|amd64|all>   # default: host arch (arm64 on Apple Silicon; builds linux/arm64 natively)
  --profile <release|debug>  # default: release
  --output-dir <DIR>         # default: .eval/bin
  --rust-image <IMAGE>       # default: rust:1.98-alpine
```

- Maps arch to Docker platform & Rust target:
  - `arm64` -> `--platform linux/arm64`, target `aarch64-unknown-linux-musl`, output `<output-dir>/pi-linux-aarch64`
  - `amd64` -> `--platform linux/amd64`, target `x86_64-unknown-linux-musl`, output `<output-dir>/pi-linux-x86_64`
- Mounts repo root read-only/read-write into `/src` and uses persistent Docker named volumes (`pi-rs-cargo-registry`, `pi-rs-cargo-git`, `pi-rs-target-linux-<arch>`) so subsequent rebuilds are incremental.
- Installs `musl-dev` (Alpine `apk add --no-cache musl-dev gcc` if needed for `ring` / bundled `rusqlite` C compilation) inside the builder invocation or caches a small local builder image `pi-rs-linux-builder:1.98-<arch>` once so repeated builds skip `apk add` completely.
- Runs `cargo build --locked --bin pi [--release] --target <target>` with `RUSTFLAGS="-C target-feature=+crt-static"` and copies the resulting binary atomically (`cp` + `mv`) to `<output-dir>/pi-linux-<arch>` with `chmod +x`.
- Verifies the artifact is a Linux ELF binary (`file` check when available) before reporting success.

*(Note: If `musl` linking encounters an upstream incompatibility with any transitive crate during bring-up, we fall back to `rust:1.98-bookworm` / Debian 11 `glibc 2.31` builder and record that ruling explicitly; static `musl` is the primary target.)*

---

### 5.2 `scripts/harbor_pi_rs_core.py` (Python 3.9+ Pure Logic Module)

Contains all Harbor-independent, offline-testable logic so `python3 -m unittest discover -s scripts/tests -v` works on macOS Python 3.9 without requiring `harbor` or Python 3.12:

1. **Architecture & binary resolution (`resolve_binary_for_uname`):**
   - Maps `uname -m` (`aarch64` / `arm64` -> `pi-linux-aarch64`; `x86_64` / `amd64` -> `pi-linux-x86_64`).
   - Searches `bin_dir` (kwarg -> `PI_RS_BIN_DIR` env -> `<repo_root>/.eval/bin`). Raises a clear `FileNotFoundError` pointing to `./scripts/build-pi-linux.sh --arch <arch>` if missing (which `PiRsAgent.install()` catches when `auto_build` is enabled to lazily trigger `./scripts/build-pi-linux.sh --arch <arch>` under an `fcntl.flock` lock file `<bin_dir>/.build-<arch>.lock`, avoiding upfront double-builds on Apple Silicon while seamlessly supporting `linux/amd64`-only task containers!). *(Designer call: lazy lock-guarded arch build when `auto_build=true`, default on in `tbench-eval.py`, disabled under `--skip-build`.)*
2. **Model/provider parsing (`parse_provider_and_model`):**
   - Splits `model_name` on the first `/` into `(provider, model_id)` (e.g., `ferry-openai/ferry-gpt-6-2-sol` -> `("ferry-openai", "ferry-gpt-6-2-sol")`). If no `/` is present, returns `(None, model_id)`.
3. **Host loopback URL rewriting & port relay mapping (`rewrite_models_json_for_container`):**
   - Deep-copies host `models.json` dict and walks `providers.<name>.baseUrl` (and model-level `baseUrl` if present).
   - For any URL whose hostname is `127.0.0.1`, `localhost`, or `::1`:
     - Replaces hostname with `host_gateway`.
     - If `port_map` contains the original port (e.g. `{8790: 51234}` from `tbench-eval.py`'s ephemeral loopback TCP relay), replaces the port with the mapped relay port as well (e.g. `http://127.0.0.1:8790/v1` -> `http://host.lima.internal:51234/v1`).
     - Leaves external URLs untouched.
   - *(Designer call: Because host `ferry` listens strictly on `127.0.0.1:8790` where Colima `--vm-type=vz` containers reaching `host.lima.internal` would get `Connection refused`, `tbench-eval.py` automatically starts an ephemeral Python stdlib TCP relay bound to `0.0.0.0:0` — accepting connections ONLY from loopback / RFC1918 / link-local peers — forwarding to `127.0.0.1:<port>`, and tears it down in `finally:`. Zero reconfiguration of `ferry` required!)*
4. **Isolated container config synthesis (`build_container_agent_files`):**
   - Reads optional `models.json` and `auth.json` from `source_agent_dir` (`agent_dir` kwarg -> `PI_AGENT_DIR` -> `~/.pi/agent`).
   - Applies `rewrite_models_json_for_container` to `models.json` AND expands any `$ENV_VAR` / `${ENV_VAR}` references in `apiKey` or provider headers from host `env` directly into the `0600` uploaded `models.json`.
   - For standard env-var-authenticated providers (e.g., `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `OPENROUTER_API_KEY`) when the selected provider is NOT already present in `auth.json` or `models.json` with a literal `apiKey`, materializes `{"type": "api_key", "key": "<resolved_host_env_value>"}` into the `0600` uploaded `auth.json`.
   - *(Designer call: Materializing resolved credentials into `0600` config files instead of passing API keys through `exec_as_agent(..., env=...)` prevents `pi`'s child `bash` tool subprocesses from inheriting provider API keys via process environment.)*
   - Builds `settings.json`:
     - Optional `defaultTools` when `tools` kwarg is supplied (comma-separated string or list). *(Designer call: `tools` is written ONLY to `settings.json`'s `defaultTools` and is NOT passed via CLI `--tools`, matching `domains/coding/eval/src/sandbox.rs` so `--tools read,write,edit,bash,grep,find,ls --feature hashline` preserves automatic feature tools like `hashline_edit` instead of CLI `--tools` overriding them.)*
     - Optional `features` dict when `features` kwarg is supplied (supports `hashline`, `memory`, `subagents`, `schedule`, `skills`, `prompt-templates`->`promptTemplates`, `session-transfer`->`sessionTransfer`, with bare `name` meaning `true` and `name=false` meaning `false`).
   - Builds `memory.json`: `{"version": 1, "enabled": true/false}` (`false` by default unless `memory=true` feature is enabled).
   - Returns `{filename: json_text}` for upload via `BaseInstalledAgent._upload_config_text` (private `0600` permissions in `/tmp/harbor-pi-rs-agent`, never placed in `logs_dir`).
5. **Credential preflight (`validate_local_credentials`):**
   - Given `(provider, model_id, source_agent_dir, env)`: returns `True` if:
     - `models.json` defines `provider` with a non-empty `apiKey` (resolving `$ENV_VAR` against `env`) or a `baseUrl` for keyless local servers, OR
     - `auth.json` defines `provider`, OR
     - standard provider env var (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `OPENROUTER_API_KEY`, etc.) is set in `env`.
   - Otherwise returns a descriptive error message explaining where to configure credentials.
6. **Command construction (`build_pi_run_command`):**
   - Builds a POSIX `sh`-compatible command (no `bash`-only `pipefail`, no `node`, no `nvm`) that:
     - Moves `instruction` from a randomly named env var (`PI_TBENCH_INSTRUCTION_<hex>`) into a shell variable, `unset`s the env var immediately, and pipes it to `pi` via `printf '%s' "$var" | pi ...` (so `instruction` never appears in process `argv` or child tool `env`).
     - Passes:
       - `--print --mode json`
       - `--agent-dir /tmp/harbor-pi-rs-agent`
       - `--session-dir <quoted_session_dir>`
       - `--no-approve --no-extensions`
       - `--provider <provider>` (when present) and `--model <model_id>`
       - `--thinking <level>` (when specified)
     - Note: Does NOT pass `--tools` on CLI (handled cleanly via `settings.json` `defaultTools`).
     - Redirects stdout+stderr cleanly to `<environment_logs_dir>/pi.jsonl` while preserving `pi`'s exact exit code via fd 3 (same POSIX fd-3 pattern used in Harbor's `pi.py`), printing the last 8 KiB to stderr on non-zero exit.
7. **Session & NDJSON parsing + terminal error detection (`extract_usage_and_steps`):**
   - Primary source: Pi v4 session `.jsonl` file(s) under `<logs_dir>/pi/sessions/*.jsonl` (matching `type == "message"` entries with `message.role` in `user`/`assistant`/`toolResult`, extracting `usage` fields `input`, `output`, `cacheRead`, `cacheWrite`, `cost.total`, `stopReason`, `errorMessage`, assistant text/thinking/toolCall blocks, and toolResult blocks).
   - Fallback source: raw `<logs_dir>/pi.jsonl` NDJSON stream (`type == "message_end"` events with `message.role == "assistant"` / `"toolResult"`).
   - Computes Harbor `AgentContext` totals matching Harbor's semantics (`n_input_tokens = input + cacheRead + cacheWrite`, `n_cache_tokens = cacheRead`, `n_output_tokens = output`, `cost_usd = sum(cost.total)` when > 0), returns normalized ATIF step dictionaries ready for Harbor `Trajectory` serialization (`trajectory.json`), AND reports `assistant_count` plus `terminal_error: str | None` (populated when the final assistant message has `stopReason == "error"` or when `assistant_count == 0`). *(Designer call: Because `pi --print --mode json` exits `0` even on provider/gateway/auth failures, `PiRsAgent.run()` inspects `terminal_error` immediately after `exec_as_agent` and raises Harbor's matching `ApiError` / `NonZeroAgentExitCodeError` so gateway/rate-limit outages surface as retriable Harbor errors rather than silently scoring `reward = 0.0`.)*

---

### 5.3 `scripts/harbor_pi_rs.py` (Harbor `BaseInstalledAgent` Adapter)

Requires Python 3.12+ and `harbor >= 0.28.0` (loaded by Harbor via `PYTHONPATH=scripts harbor run --agent harbor_pi_rs:PiRsAgent ...`):

- `class PiRsOptions(InstalledAgentOptions)`:
  - `bin_dir: str | None = None`
  - `agent_dir: str | None = None`
  - `host_gateway: str | None = None`
  - `loopback_port_map: str | None = None` (comma-separated `src:dst` port pairs from `tbench-eval.py`'s ephemeral TCP relay, e.g. `"8790:54321"`)
  - `auto_build: bool = False` (when `True`, lazily runs `scripts/build-pi-linux.sh --arch <detected>` under an `fcntl.flock` lock if a container's arch binary is missing)
  - `tools: str | None = None`
  - `features: str | None = None` (comma-separated, e.g. `"hashline"` or `"hashline=true,memory=false"`)
  - `thinking: Literal["off", "minimal", "low", "medium", "high", "xhigh"] | None = None`
- `class PiRsAgent(BaseInstalledAgent)`:
  - `name() -> "pi-rs"`
  - `capabilities = AgentCapabilities(reasoning_effort=True, atif=True)`
  - `options_model = PiRsOptions`
  - `check_model_credentials(...)`: calls `validate_local_credentials(...)` (accepting local `models.json` / `auth.json` providers such as `ferry-openai` cleanly without rejecting them).
  - `get_version_command() -> "/usr/local/bin/pi --version"`
  - `install(environment)`:
    1. Detects container arch via `await self.exec_as_root(environment, "uname -m")`.
    2. Resolves local static binary via `resolve_binary_for_uname(...)`; if missing and `options.auto_build` is `True`, acquires `<bin_dir>/.build-<arch>.lock` via `fcntl.flock` and invokes `scripts/build-pi-linux.sh --arch <arch> --output-dir <bin_dir>` once before re-resolving.
    3. Uploads to `/usr/local/bin/pi` via `await environment.upload_file(binary_path, "/usr/local/bin/pi")` and runs `chmod 755 /usr/local/bin/pi`.
    4. Ensures `ca-certificates` is installed if missing (only when TLS/HTTPS endpoints are needed; skip failure gracefully on offline images).
  - `configure(environment)`:
    1. Determines `host_gateway`: if explicitly configured via `options.host_gateway` / `PI_CONTAINER_HOST_GATEWAY`, use it; otherwise if local `models.json` contains a loopback URL, probe inside container which of `host.lima.internal` or `host.docker.internal` resolves (`getent hosts host.lima.internal` / `getent hosts host.docker.internal`), defaulting to `host.docker.internal`.
    2. Calls `build_container_agent_files(...)` (passing `loopback_port_map` and host `os.environ` so `$VAR` templates and env-var API keys are materialized into `0600` config files) and uploads each file into `/tmp/harbor-pi-rs-agent/<name>` via `self._upload_config_text(...)`.
  - `run(instruction, environment, context)`:
    1. Uses `@with_prompt_template`.
    2. Builds the safe stdin-piped command via `build_pi_run_command(...)` and executes via `await self.exec_as_agent(environment, command=cmd, env=env)`.
    3. Immediately inspects the resulting session/`.jsonl` log via `extract_usage_and_steps(self.logs_dir)`: if `terminal_error` is present (e.g., final assistant message has `stopReason == "error"` or zero assistant messages were emitted), raises Harbor's matching `ApiError` / `NonZeroAgentExitCodeError` so gateway/auth/rate-limit failures never silently score `reward = 0.0`.
  - `populate_context_post_run(context)`:
    1. Calls `extract_usage_and_steps(self.logs_dir)` to fill `context.n_input_tokens`, `context.n_output_tokens`, `context.n_cache_tokens`, `context.cost_usd`.
    2. Writes Harbor ATIF `<logs_dir>/trajectory.json` using `harbor.models.trajectories.Trajectory` + `format_trajectory_json`.

---

### 5.4 `scripts/tbench-eval.py` (Ergonomic Runner Wrapper)

Pure Python 3.9+ stdlib script so developers can run Terminal-Bench 2.0 slices with one command:

```text
scripts/tbench-eval.py
  --dataset <NAME>             # default: terminal-bench@2.0
  --provider <PROVIDER>        # optional if PI_PROVIDER is set (or defaults from ~/.pi/agent/settings.json)
  --model <MODEL>              # optional if PI_MODEL is set (or defaults from ~/.pi/agent/settings.json)
  --limit <N>                  # maps to Harbor -l / --n-tasks <N>
  --task <NAME>                # repeatable; maps to Harbor -t / --task-name <NAME>
  --n-concurrent <N>           # default: 1 (maps to Harbor -n / --n-concurrent)
  --thinking <LEVEL>           # forwarded via --ak thinking=<LEVEL>
  --tools <CSV>                # forwarded via --ak tools=<CSV>
  --feature <SPEC>             # repeatable; combined into --ak features=<CSV>
  --agent-dir <DIR>            # forwarded via --ak agent_dir=<DIR>
  --bin-dir <DIR>              # default: .eval/bin
  --arch <arm64|amd64|all>     # default: host arch (arm64 on Apple Silicon)
  --host-gateway <HOST>        # optional; forwarded via --ak host_gateway=<HOST>
  --jobs-dir <DIR>             # default: .eval/tbench
  --job-name <NAME>            # optional; maps to Harbor --job-name
  --rebuild                    # force running scripts/build-pi-linux.sh
  --skip-build                 # never auto-build; fail if binary missing
  --harbor-bin <PATH>          # optional explicit harbor binary; default uses `uvx --python 3.12 --from harbor harbor`
  --dry-run                    # print resolved harbor command and exit 0 without executing
```

- Resolves default `provider` / `model` from CLI flags -> `PI_PROVIDER` / `PI_MODEL` -> `~/.pi/agent/settings.json` (`defaultProvider` / `defaultModel`) so on this Mac `./scripts/tbench-eval.py --limit 1` works with zero extra flags!
- Automatically starts ephemeral private-network-only TCP relay(s) for any loopback ports referenced by the selected provider in `models.json` (e.g., `127.0.0.1:8790` -> ephemeral `0.0.0.0:<relay_port>`), passes `--ak loopback_port_map=8790:<relay_port>` (and `--ak auto_build=true` unless `--skip-build`), and cleanly closes relays in `finally:`.
- Checks `docker info` (prints exact `colima start --vm-type=vz --vz-rosetta --cpu 4 --memory 6 --disk 40` hint if Docker daemon is not running) and checks `uvx` (unless `--harbor-bin` is passed) when not `--dry-run`.
- Sets `PYTHONPATH=<repo_root>/scripts` (prepending cleanly to any existing `PYTHONPATH`) when launching Harbor so `harbor_pi_rs:PiRsAgent` resolves regardless of current working directory.

---

## 6. Testing and Verification Strategy

1. **Offline Python 3.9+ unit tests (`scripts/tests/test_harbor_pi_rs.py`):**
   - `resolve_binary_for_uname`: maps `aarch64`/`arm64`/`x86_64`/`amd64`, rejects unknown arch, surfaces actionable build command when binary missing.
   - `rewrite_models_json_for_container`: rewrites `127.0.0.1`, `localhost`, and `[::1]` (including optional `port_map` remapping for the ephemeral loopback relay) while preserving path and leaving `https://api.openai.com/v1` untouched; does not mutate input dict.
   - `build_container_agent_files`: emits isolated `models.json` (expanding `$ENV_VAR` templates), `auth.json` (synthesizing resolved env-var API keys so child `bash` tools never inherit keys in env), `settings.json` (with `defaultTools` and camelCase `features` keys), and `memory.json` (`enabled: false` by default, `true` when `memory=true`).
   - `validate_local_credentials`: accepts `models.json` provider with `apiKey` (e.g. `ferry-openai`), accepts `auth.json` provider, accepts env var fallback, rejects unknown provider with missing credentials.
   - `build_pi_run_command`: places instruction in env var (NOT argv), `unset`s env var, passes `--print --mode json --agent-dir /tmp/harbor-pi-rs-agent --session-dir ... --no-approve --no-extensions` (and omits `--tools` so `settings.json` `defaultTools` + `features` compose cleanly), and preserves exit code via fd 3.
   - `extract_usage_and_steps`: parses realistic Pi v4 session `.jsonl` fixtures (assistant text, thinking, tool calls, tool results, usage/cost) AND NDJSON `pi.jsonl` fallback into exact `AgentContext` token/cost sums, ATIF step lists, AND detects terminal `stopReason == "error"` / zero-assistant failures.
   - `scripts/tbench-eval.py`: verifies `--dry-run` CLI translation, default provider/model resolution from `settings.json`, and ephemeral loopback TCP relay forwarding + private-peer IP filtering.
2. **Harbor Python 3.12 import & registration test (when `uv` is installed):**
   - Runs `uvx --python 3.12 --from harbor python -c "import sys; sys.path.insert(0, 'scripts'); from harbor_pi_rs import PiRsAgent; ..."` confirming `PiRsAgent` subclasses `BaseInstalledAgent`, validates `PiRsOptions`, and passes `check_model_credentials` for `ferry-openai/ferry-gpt-6-2-sol`.
3. **Live local end-to-end verification (post-approval):**
   - Install `colima`, `docker`, `uv` via Homebrew, start Colima (`--vm-type=vz --vz-rosetta --cpu 4 --memory 6 --disk 40`).
   - Run `./scripts/build-pi-linux.sh` and verify the static Linux `pi` binary executes inside an Alpine/Ubuntu container (`--version`).
   - Verify container -> host `ferry` gateway connectivity (`host.lima.internal:8790` / `host.docker.internal:8790`).
   - Run 1 real Terminal-Bench 2.0 task via `./scripts/tbench-eval.py --limit 1` and verify Harbor completes agent execution, populates `trajectory.json` + token metrics, and runs the official task verifier to produce a reward score (`0.0` or `1.0`).

---

## 7. What Is Left to the Builder

- Exact Dockerfile/inline `docker run` invocation details inside `scripts/build-pi-linux.sh` (including caching the builder image and handling `rust:1.98-alpine` vs `rust:1.98-bookworm` musl targets).
- Exact ATIF step field mapping details against the installed `harbor 0.28.0` `harbor.models.trajectories` Pydantic models.
- Exact Harbor CLI flag spelling verification (`harbor run --help` for `-l`/`--n-tasks` vs `-n`/`--n-concurrent` vs `-t`/`--task-name` under `harbor 0.28.0`) during implementation.
