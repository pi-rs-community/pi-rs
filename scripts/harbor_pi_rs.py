"""Harbor BaseInstalledAgent adapter for running the native Linux `pi-rs` binary.

Loaded by Harbor under Python 3.12+ via:
    PYTHONPATH=scripts uvx --python 3.12 --from harbor harbor run \
        --dataset terminal-bench@2.0 \
        --agent harbor_pi_rs:PiRsAgent \
        --model ferry-openai/ferry-gpt-6-2-sol
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import os
import re
import shlex
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from typing import Any, Literal, override

from pydantic import Field

from harbor.agents.agent_auth_resolution import MissingModelCredentialError
from harbor.agents.capabilities import AgentCapabilities
from harbor.agents.installed.base import (
    AgentAuthenticationError,
    ApiInternalServerError,
    ApiOverloadedError,
    ApiRateLimitError,
    ApiResponseStalledError,
    BaseInstalledAgent,
    ErrorPattern,
    NonZeroAgentExitCodeError,
    UnknownApiError,
    with_prompt_template,
)
from harbor.agents.options import InstalledAgentOptions
from harbor.environments.base import BaseEnvironment
from harbor.models.agent.context import AgentContext
from harbor.models.trajectories import (
    Agent,
    FinalMetrics,
    Metrics,
    Observation,
    ObservationResult,
    Step,
    ToolCall,
    Trajectory,
)
from harbor.utils.trajectory_utils import format_trajectory_json

from harbor_pi_rs_core import (
    REMOTE_AGENT_DIR,
    REMOTE_PI_BIN,
    build_arch_flag,
    build_container_agent_files,
    build_pi_run_command,
    extract_loopback_ports,
    extract_usage_and_steps,
    normalize_arch,
    parse_port_map,
    parse_provider_and_model,
    resolve_binary_for_uname,
    validate_local_credentials,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BIN_DIR = REPO_ROOT / ".eval" / "bin"


def _default_source_agent_dir(explicit: str | None = None) -> Path:
    if explicit and explicit.strip():
        return Path(explicit).expanduser()
    env_dir = os.environ.get("PI_AGENT_DIR", "").strip()
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".pi" / "agent"


def _default_bin_dir(explicit: str | None = None) -> Path:
    if explicit and explicit.strip():
        return Path(explicit).expanduser()
    env_dir = os.environ.get("PI_RS_BIN_DIR", "").strip()
    if env_dir:
        return Path(env_dir).expanduser()
    return DEFAULT_BIN_DIR


class PiRsOptions(InstalledAgentOptions):
    bin_dir: str | None = Field(
        default=None,
        description="Directory holding compiled pi-linux-<arch> binaries.",
    )
    agent_dir: str | None = Field(
        default=None,
        description="Host Pi agent directory containing models.json / auth.json.",
    )
    host_gateway: str | None = Field(
        default=None,
        description="Container-reachable host gateway hostname for loopback models.json URLs.",
    )
    loopback_port_map: str | None = Field(
        default=None,
        description="Comma-separated SRC:DST port remappings for local loopback TCP relay.",
    )
    auto_build: bool = Field(
        default=False,
        description="Lazily build missing container-arch Linux binary under a file lock.",
    )
    tools: str | None = Field(
        default=None,
        description="Comma-separated base tools written to isolated settings.json defaultTools.",
    )
    features: str | None = Field(
        default=None,
        description="Comma-separated Coding feature toggles (e.g. hashline,memory=false).",
    )
    thinking: Literal["off", "minimal", "low", "medium", "high", "xhigh", "max"] | None = Field(
        default=None,
        description="Thinking level passed to pi --thinking (overrides reasoning_effort).",
    )


class PiRsAgent(BaseInstalledAgent):
    capabilities = AgentCapabilities(
        reasoning_effort=True,
        atif=True,
    )

    ERROR_PATTERNS = [
        *BaseInstalledAgent.ERROR_PATTERNS,
        ErrorPattern(pattern=r"\bHTTP 500\b", exception=ApiInternalServerError),
        ErrorPattern(pattern=r"\bHTTP 50[234]\b", exception=ApiOverloadedError),
        ErrorPattern(pattern=r"\bHTTP 429\b", exception=ApiRateLimitError),
        ErrorPattern(pattern=r"\bHTTP 40[13]\b", exception=AgentAuthenticationError),
        ErrorPattern(
            pattern=r"stream read timed out after \d+s",
            exception=ApiResponseStalledError,
        ),
        ErrorPattern(pattern=r"\bHTTP request failed:", exception=UnknownApiError),
    ]

    _OUTPUT_FILENAME = "pi.jsonl"
    _TRAJECTORY_FILENAME = "trajectory.json"
    _SESSIONS_DIRECTORY = Path("pi/sessions")

    options_model = PiRsOptions
    options: PiRsOptions

    @staticmethod
    @override
    def name() -> str:
        return "pi-rs"

    @classmethod
    @override
    def check_model_credentials(
        cls,
        connection: Any,
        *,
        kwargs: dict[str, Any] | None = None,
        env: Mapping[str, str] | None = None,
        explicit_env: Mapping[str, str] | None = None,
    ) -> None:
        if getattr(connection, "api_key", None):
            return
        provider = getattr(connection, "provider", None)
        model_id = getattr(connection, "model_id", None)
        if not provider and isinstance(model_id, str) and "/" in model_id:
            provider, model_id = parse_provider_and_model(model_id)
        if not provider or not model_id:
            raw_model = getattr(connection, "model_name", None) or (kwargs or {}).get("model_name")
            if isinstance(raw_model, str) and raw_model.strip():
                try:
                    parsed_prov, parsed_model = parse_provider_and_model(raw_model)
                except ValueError as exc:
                    raise MissingModelCredentialError(str(exc)) from exc
                provider = provider or parsed_prov
                model_id = model_id or parsed_model
        if not model_id:
            raise MissingModelCredentialError(
                "missing model_name for pi-rs agent; pass --model <provider>/<model>"
            )
        agent_dir_opt = (kwargs or {}).get("agent_dir")
        source_agent_dir = _default_source_agent_dir(
            str(agent_dir_opt) if agent_dir_opt is not None else None
        )
        merged_env = dict(os.environ)
        conn_env = getattr(connection, "env", None)
        if isinstance(conn_env, Mapping):
            merged_env.update(conn_env)
        if env:
            merged_env.update(env)
        if explicit_env:
            merged_env.update(explicit_env)
        error = validate_local_credentials(provider, model_id, source_agent_dir, merged_env)
        if error is not None:
            raise MissingModelCredentialError(error)

    @override
    def get_version_command(self) -> str | None:
        return f"{REMOTE_PI_BIN} --version"

    @override
    def parse_version(self, stdout: str) -> str:
        lines = [line.strip() for line in stdout.splitlines() if line.strip()]
        return lines[-1] if lines else "unknown"

    def _source_agent_dir(self) -> Path:
        return _default_source_agent_dir(self.options.agent_dir if self.options else None)

    def _bin_dir(self) -> Path:
        return _default_bin_dir(self.options.bin_dir if self.options else None)

    async def _lazy_build_binary(self, normalized_arch: str, bin_dir: Path) -> Path:
        bin_dir.mkdir(parents=True, exist_ok=True)
        arch_flag = build_arch_flag(normalized_arch)
        lock_path = bin_dir / f".build-{arch_flag}.lock"
        with lock_path.open("w", encoding="utf-8") as lock_file:
            while True:
                try:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    await asyncio.sleep(0.25)
            try:
                return resolve_binary_for_uname(normalized_arch, bin_dir)
            except FileNotFoundError:
                builder = REPO_ROOT / "scripts" / "build-pi-linux.sh"
                self.logger.info(
                    "Building missing Linux pi binary (%s) via %s", arch_flag, builder
                )
                proc = await asyncio.create_subprocess_exec(
                    str(builder),
                    "--arch",
                    arch_flag,
                    "--output-dir",
                    str(bin_dir),
                    cwd=str(REPO_ROOT),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                try:
                    _stdout, stderr_bytes = await proc.communicate()
                except BaseException:
                    with contextlib.suppress(ProcessLookupError):
                        proc.terminate()
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=5.0)
                    except asyncio.TimeoutError:
                        with contextlib.suppress(ProcessLookupError):
                            proc.kill()
                        with contextlib.suppress(Exception):
                            await proc.wait()
                    raise
                if proc.returncode != 0:
                    stderr_text = stderr_bytes.decode("utf-8", errors="replace")[-2000:]
                    raise RuntimeError(
                        f"failed to auto-build Linux pi binary for {arch_flag} "
                        f"(exit {proc.returncode}): {stderr_text}"
                    )
                return resolve_binary_for_uname(normalized_arch, bin_dir)

    @override
    async def install(self, environment: BaseEnvironment) -> None:
        uname_result = await self.exec_as_root(environment, command="uname -m")
        uname_raw = (getattr(uname_result, "stdout", "") or "").strip()
        if not uname_raw:
            raise RuntimeError("failed to detect container architecture via `uname -m`")
        normalized_arch = normalize_arch(uname_raw)
        bin_dir = self._bin_dir()

        try:
            binary_path = resolve_binary_for_uname(normalized_arch, bin_dir)
        except FileNotFoundError:
            if not (self.options and self.options.auto_build):
                raise
            binary_path = await self._lazy_build_binary(normalized_arch, bin_dir)

        await environment.upload_file(binary_path, REMOTE_PI_BIN)
        await self.exec_as_root(
            environment,
            command=f"chmod 755 {shlex.quote(REMOTE_PI_BIN)}",
        )

    async def _detect_host_gateway(self, environment: BaseEnvironment) -> str:
        explicit = (
            (self.options.host_gateway if self.options else None)
            or os.environ.get("PI_CONTAINER_HOST_GATEWAY")
            or ""
        ).strip()
        if explicit:
            return explicit
        for candidate in ("host.lima.internal", "host.docker.internal"):
            probe = await environment.exec(
                command=f"getent hosts {shlex.quote(candidate)} >/dev/null 2>&1"
            )
            if getattr(probe, "return_code", 1) == 0:
                return candidate
        return "host.docker.internal"

    @override
    async def configure(self, environment: BaseEnvironment) -> None:
        source_agent_dir = self._source_agent_dir()
        provider, _model_id = parse_provider_and_model(self.model_name)

        models_path = source_agent_dir / "models.json"
        needs_gateway = False
        if models_path.is_file():
            try:
                models_data = json.loads(models_path.read_text(encoding="utf-8"))
                needs_gateway = bool(extract_loopback_ports(models_data, provider))
            except Exception:
                needs_gateway = False

        host_gateway = (
            await self._detect_host_gateway(environment)
            if needs_gateway
            else "host.docker.internal"
        )
        port_map = parse_port_map(
            self.options.loopback_port_map if self.options else None
        )
        effective_env = dict(os.environ)
        extra_env = getattr(self, "_extra_env", None)
        if isinstance(extra_env, Mapping):
            effective_env.update(extra_env)
        config_files = build_container_agent_files(
            source_agent_dir,
            provider=provider,
            host_gateway=host_gateway,
            port_map=port_map,
            tools=self.options.tools if self.options else None,
            features=self.options.features if self.options else None,
            env=effective_env,
        )

        quoted_dir = shlex.quote(REMOTE_AGENT_DIR)
        await self.exec_as_root(
            environment,
            command=f"mkdir -p {quoted_dir} && chmod 700 {quoted_dir}",
        )
        if environment.default_user is not None:
            owner = shlex.quote(str(environment.default_user))
            await self.exec_as_root(
                environment,
                command=f"chown {owner} {quoted_dir}",
            )

        for filename, content in config_files.items():
            remote_path = str(PurePosixPath(REMOTE_AGENT_DIR) / filename)
            await self._upload_config_text(
                environment,
                content=content,
                remote_path=remote_path,
                filename=filename,
            )
            if environment.default_user is None:
                await self.exec_as_root(
                    environment,
                    command=f"chmod 600 {shlex.quote(remote_path)}",
                )

        # Minimal containers (e.g. stripped Ubuntu images without `ca-certificates`)
        # lack `/etc/ssl/certs`, which causes rustls-native-certs inside static `pi`
        # to fail `reqwest::Client::builder().build()` with a builder error. Upload
        # certifi's Mozilla CA bundle into the isolated agent dir when system CAs
        # are absent and pass it via `SSL_CERT_FILE` on the `pi` invocation only.
        self._ssl_cert_file: str | None = None
        ca_probe = await environment.exec(
            command=(
                "test -s /etc/ssl/certs/ca-certificates.crt "
                "-o -s /etc/pki/tls/certs/ca-bundle.crt "
                "-o -s /etc/ssl/cert.pem"
            )
        )
        if getattr(ca_probe, "return_code", 1) != 0:
            ca_bundle = self._host_ca_bundle()
            if ca_bundle is not None:
                remote_ca = str(PurePosixPath(REMOTE_AGENT_DIR) / "cacert.pem")
                await environment.upload_file(ca_bundle, remote_ca)
                chmod_cmd = f"chmod 644 {shlex.quote(remote_ca)}"
                if environment.default_user is not None:
                    owner = shlex.quote(str(environment.default_user))
                    chmod_cmd = (
                        f"chown {owner} {shlex.quote(remote_ca)} && "
                        f"chmod 600 {shlex.quote(remote_ca)}"
                    )
                await self.exec_as_root(environment, command=chmod_cmd)
                self._ssl_cert_file = remote_ca

    @staticmethod
    def _host_ca_bundle() -> Path | None:
        try:
            import certifi

            candidate = Path(certifi.where())
            if candidate.is_file():
                return candidate
        except Exception:
            pass
        for fallback in (
            Path("/etc/ssl/certs/ca-certificates.crt"),
            Path("/etc/pki/tls/certs/ca-bundle.crt"),
        ):
            if fallback.is_file():
                return fallback
        return None

    def _classify_terminal_error(self, message: str) -> NonZeroAgentExitCodeError:
        last_match: tuple[int, type[NonZeroAgentExitCodeError]] | None = None
        for entry in self.ERROR_PATTERNS:
            for match in re.finditer(entry.pattern, message, re.IGNORECASE):
                if last_match is None or match.end() > last_match[0]:
                    last_match = (match.end(), entry.exception)
        if last_match is not None:
            return last_match[1](message)
        return NonZeroAgentExitCodeError(message)

    @override
    @with_prompt_template
    async def run(
        self,
        instruction: str,
        environment: BaseEnvironment,
        context: AgentContext,
    ) -> None:
        provider, model_id = parse_provider_and_model(self.model_name)
        output_path = self.environment_logs_dir / self._OUTPUT_FILENAME
        session_dir = self.environment_logs_dir / self._SESSIONS_DIRECTORY
        thinking = (
            (self.options.thinking or self.options.reasoning_effort)
            if self.options
            else None
        )

        command, env = build_pi_run_command(
            instruction=instruction,
            provider=provider,
            model_id=model_id,
            session_dir=str(session_dir),
            log_path=str(output_path),
            thinking=thinking,
            ssl_cert_file=getattr(self, "_ssl_cert_file", None),
        )
        await self.exec_as_agent(environment, command=command, env=env)

        # `pi --print --mode json` exits 0 even on terminal provider/gateway errors.
        # Harbor downloads `/logs/agent` in `_sync_agent_output()` *after* `run()`
        # returns, so pull `pi.jsonl` now if not already synced to host `logs_dir`.
        local_output = self.logs_dir / self._OUTPUT_FILENAME
        if not local_output.is_file():
            self.logs_dir.mkdir(parents=True, exist_ok=True)
            with contextlib.suppress(Exception):
                await environment.download_file(str(output_path), local_output)

        parsed = extract_usage_and_steps(self.logs_dir)
        if parsed.terminal_error is not None:
            raise self._classify_terminal_error(parsed.terminal_error)

    @override
    def populate_context_post_run(self, context: AgentContext) -> None:
        parsed = extract_usage_and_steps(self.logs_dir)
        context.n_input_tokens = parsed.n_input_tokens
        context.n_cache_tokens = parsed.n_cache_tokens
        context.n_output_tokens = parsed.n_output_tokens
        context.cost_usd = parsed.cost_usd

        trajectory_path = self.logs_dir / self._TRAJECTORY_FILENAME
        try:
            trajectory_path.unlink(missing_ok=True)
        except OSError:
            pass

        if not parsed.steps:
            return

        atif_steps: list[Step] = []
        for raw in parsed.steps:
            tool_calls = None
            if raw.get("tool_calls"):
                tool_calls = [
                    ToolCall(
                        tool_call_id=tc["tool_call_id"],
                        function_name=tc["function_name"],
                        arguments=tc["arguments"],
                    )
                    for tc in raw["tool_calls"]
                ]
            observation = None
            if raw.get("observation"):
                observation = Observation(
                    results=[
                        ObservationResult(
                            source_call_id=res.get("source_call_id"),
                            content=res.get("content", ""),
                        )
                        for res in raw["observation"].get("results", [])
                    ]
                )
            metrics = None
            if raw.get("metrics"):
                m = raw["metrics"]
                metrics = Metrics(
                    prompt_tokens=m.get("prompt_tokens"),
                    completion_tokens=m.get("completion_tokens"),
                    cached_tokens=m.get("cached_tokens"),
                    cost_usd=m.get("cost_usd"),
                )
            atif_steps.append(
                Step(
                    step_id=raw["step_id"],
                    timestamp=raw.get("timestamp"),
                    source=raw["source"],
                    model_name=raw.get("model_name"),
                    message=raw.get("message", ""),
                    reasoning_content=raw.get("reasoning_content"),
                    tool_calls=tool_calls,
                    observation=observation,
                    metrics=metrics,
                )
            )

        trajectory = Trajectory(
            schema_version="ATIF-v1.7",
            session_id=parsed.session_id or self.session_id or "pi-rs-session",
            agent=Agent(
                name=self.name(),
                version=self.version() or "unknown",
                model_name=self.model_name,
            ),
            steps=atif_steps,
            final_metrics=FinalMetrics(
                total_prompt_tokens=parsed.n_input_tokens,
                total_completion_tokens=parsed.n_output_tokens,
                total_cached_tokens=parsed.n_cache_tokens,
                total_cost_usd=parsed.cost_usd,
                total_steps=len(atif_steps),
            ),
        )
        try:
            trajectory_path.write_text(
                format_trajectory_json(trajectory.to_json_dict()),
                encoding="utf-8",
            )
        except OSError as exc:
            self.logger.debug("Failed to write pi-rs trajectory %s: %s", trajectory_path, exc)
