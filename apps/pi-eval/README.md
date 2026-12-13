# pi-eval

`pi-eval` runs model-backed checks through the same headless `Pi` product
composition used by the CLI and desktop application. Each run gets isolated
workspace, agent, and session directories. Only `auth.json` and `models.json`
are copied into the temporary agent directory for provider bootstrap; they are
never attached to eval artifacts.

This app owns argument parsing, the first-party case catalog, and result
presentation. [`pi-coding-eval`](../../domains/coding/eval/README.md) owns the
Coding-specific configuration and environment preparation.
[`pi-eval`](../../crates/pi-eval/README.md) owns the reusable session runner,
observations, graders, artifacts, and comparisons. Other domains can use that
runner by preparing their own session manager through `pi::AgentHarness`.

The native-only smoke case can run through Cargo:

```bash
cargo run --bin pi-eval -- run smoke \
  --provider openai \
  --model gpt-5.6-sol
```

JavaScript/TypeScript extension cases use the Node/NAPI launcher so Jiti and
the callback host participate in every runtime generation:

```bash
./scripts/pi-eval-dev run coding/js-extension \
  --provider openai \
  --model gpt-5.6-sol
```

The first-party catalog also contains:

- `docs`: audits the explicit product-documentation manifest against source.
- `docs/<path>`: runs one manifest entry, such as `docs/README.md`.
- `coding/js-extension`: creates, reloads, and invokes a TypeScript tool using
  baseline and candidate system prompts.
- `coding/model`: adds a model to the existing `openai` catalog, reloads the
  generation, and validates the resulting model metadata without calling it.
- `coding/provider`: adds an OpenAI Chat Completions provider, reloads the
  generation, and verifies catalog metadata, authentication, wire format,
  streaming response, and usage against an invocation-local fixture server.
- `provider/native-plugin`: builds and loads a test-only native custom-provider
  fixture through the product plugin loader, reloads it, and verifies
  multi-delta streaming, usage accounting, and stream-error propagation.
- `coding/native-plugin`: creates and compiles a version-locked Rust `cdylib`,
  discovers its project `pi-plugin.toml` on reload, and invokes its tool.

`--extension` adds an explicit JS/TS source and requires the Node launcher.
`--native-plugin` accepts a native library, `pi-plugin.toml`, or package
directory and may be repeated. Project plugins created under `.pi/plugins`
are discovered by the normal trusted-project product loader after reload.

`PI_PROVIDER` and `PI_MODEL` can supply the defaults. `--repetitions` repeats
the case and `.eval/<invocation>/runs.jsonl` records every observation. Native
Pi session JSONL, the effective system prompt, normalized transcript data,
grades, and workspace changes are stored under the corresponding
`runs/<run-id>/` directory.

Comparative cases run their declared baseline and candidates for the same case
and repetition. They write `report.json` and `report.txt` with paired pass-rate
lift and candidate-minus-baseline token, latency, and estimated-cost deltas.
Harness errors and missing scores remain diagnostics; they are never coerced
to correctness failures or zero telemetry. Use `--variant` to run one treatment
while developing without producing an incomplete comparison report.

The smoke case disables tools and requires the final response to be exactly
`Paris` after trimming. Model-backed evals are intentionally separate from
deterministic crate tests and are not part of the default workspace test gate.

The temporary workspace is isolation from user configuration, not an operating
system sandbox. Documentation cases intentionally read the source checkout,
and coding cases enable filesystem or shell tools. Run them in a container or
VM when model access to the host would be unsafe.

## External Benchmarks (`exec`, `compare`, and SWE-bench)

`pi-eval` provides two generic subcommands for driving external benchmarks while
retaining isolated `HOME`/`agent_dir` setup, Pi v4 `session.jsonl` transcripts,
token/cost accounting, and paired comparison reports:

- `pi-eval exec`: runs one prompt (inline `--prompt` or `--prompt-file`) in place
  inside a caller-owned `--workspace` directory (preserving `.git` and never
  deleting the directory), with optional `--tools`, `--feature <name>[=true|false]`,
  `--step-timeout`, `--max-turns`, `--no-workspace-snapshot`, and `--result-out`
  machine-readable JSON summary. External workspaces default to untrusted
  (`--trust-project` is off) so target `.pi/settings.json` or `.pi/plugins/`
  cannot override eval isolation while `AGENTS.md`/`CLAUDE.md` discovery remains
  active.
- `pi-eval compare`: reads an existing `<artifact_dir>/runs.jsonl`, optionally
  overlays external grades from `--grades-file <path.jsonl>`, and writes paired
  `report.json` and `report.txt`. Pass `--dedupe-latest` after resumed runs that
  retried errored tasks.

### Lightweight Docker-Free SWE-bench (`scripts/swebench-eval.py`)

`scripts/swebench-eval.py` uses Python 3.9+ standard library only (no `pip`,
`uv`, `datasets`, or local Docker required) to run `SWE-bench Lite` (`dev` 23
tasks / `test` 300 tasks) or `SWE-bench Verified` (`test` 500 tasks) slices via
`pi-eval exec`:

```bash
# Run a 5-task smoke slice of SWE-bench Lite dev
./scripts/swebench-eval.py \
  --dataset lite \
  --split dev \
  --limit 5 \
  --provider openai \
  --model gpt-5.4 \
  --max-turns 40

# Resume an interrupted or partially errored batch
./scripts/swebench-eval.py \
  --dataset lite \
  --split dev \
  --limit 5 \
  --provider openai \
  --model gpt-5.4 \
  --artifact-dir .eval/swebench-lite-dev-<timestamp> \
  --resume

# Compare two variants (e.g. default vs --feature hashline) using patch-grades.jsonl
# or an external grades JSONL derived from official sb-cli verdicts:
cargo run --bin pi-eval -- compare \
  --artifact-dir .eval/swebench-compare \
  --eval-set "SWE-bench Lite dev" \
  --baseline default \
  --candidate hashline \
  --grades-file .eval/swebench-compare/patch-grades.jsonl \
  --dedupe-latest
```

Local runs check patch sanity (non-empty unified diff applying cleanly to
`base_commit`) and emit official `predictions.jsonl` ready for cloud grading
with `sb-cli submit` (or local Docker `swebench.harness.run_evaluation`).

### Terminal-Bench 2.0 via Harbor (`scripts/tbench-eval.py`)

Terminal-Bench 2.0 (`terminal-bench@2.0`, 89 containerized CLI tasks with
built-in deterministic official verifiers) runs the compiled static Linux `pi`
binary directly inside each task container through Harbor's
`BaseInstalledAgent` adapter (`scripts/harbor_pi_rs.py`).

#### Prerequisites (macOS Apple Silicon)

```bash
brew install colima docker docker-compose uv
mkdir -p ~/.docker/cli-plugins
ln -sfn "$(brew --prefix)/opt/docker-compose/bin/docker-compose" ~/.docker/cli-plugins/docker-compose
colima start --vm-type=vz --vz-rosetta --cpu 4 --memory 6 --disk 40
docker info && docker compose version
```

#### Running tasks

```bash
# Dry-run: inspect resolved provider/model (from ~/.pi/agent/settings.json) and Harbor flags
./scripts/tbench-eval.py --limit 1 --dry-run

# Build static Linux `pi` (cached in Docker volumes) and run 1 live Terminal-Bench 2.0 task
./scripts/tbench-eval.py --limit 1 --jobs-dir .eval/tbench-smoke

# Compare variants (e.g. default vs --feature hashline) on specific tasks
./scripts/tbench-eval.py --task <task-name> --job-name baseline
./scripts/tbench-eval.py --task <task-name> --feature hashline --job-name hashline
```

Notes:

- `scripts/build-pi-linux.sh` compiles static Linux `pi` binaries into
  `.eval/bin/pi-linux-{aarch64,x86_64}` using persistent Cargo Docker volumes.
  By default (`--arch auto`), `scripts/tbench-eval.py` pre-builds both `arm64`
  and `amd64` on Apple Silicon for `terminal-bench*` datasets (most task images
  are `linux/amd64`), and `PiRsAgent` also supports cancel-safe lazy auto-build
  under a file lock (disable with `--no-auto-build`).
- When `~/.pi/agent/models.json` points to a host loopback gateway (such as
  `http://127.0.0.1:8790/v1`), `scripts/tbench-eval.py` opens an ephemeral
  private-peer-only TCP relay for the run, rewrites container URLs to the VM
  gateway (`host.lima.internal` / `host.docker.internal`), and rewrites HTTP
  `Host:` headers back to `127.0.0.1:<port>` for local gateways with Host
  checks. Minimal containers lacking `/etc/ssl/certs` automatically receive a
  `certifi` CA bundle via `SSL_CERT_FILE` on the `pi` invocation.
- Each trial writes Harbor's official `reward.txt` / `result.json` plus Pi v4
  session logs and ATIF-v1.7 `trajectory.json` under `<jobs-dir>/<job-name>/`.
