"""Pure Python 3.9+ stdlib helpers for running pi-rs inside Harbor / Terminal-Bench.

Kept free of third-party and Harbor imports so unit tests run offline under
macOS system Python 3.9 while Harbor loads `harbor_pi_rs.py` under Python 3.12+.
"""

from __future__ import annotations

import copy
import dataclasses
import json
import os
import re
import shlex
import urllib.parse
import uuid
from pathlib import Path
from typing import Any, Mapping, Optional

REMOTE_AGENT_DIR = "/tmp/harbor-pi-rs-agent"
REMOTE_PI_BIN = "/usr/local/bin/pi"

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

FEATURE_KEY_MAP: dict[str, str] = {
    "hashline": "hashline",
    "memory": "memory",
    "subagents": "subagents",
    "schedule": "schedule",
    "skills": "skills",
    "prompttemplates": "promptTemplates",
    "sessiontransfer": "sessionTransfer",
}

PROVIDER_ENV_KEYS: dict[str, tuple[str, ...]] = {
    "openai": ("OPENAI_API_KEY",),
    "openai-compatible": ("OPENAI_API_KEY",),
    "anthropic": ("ANTHROPIC_API_KEY",),
    "google": ("GEMINI_API_KEY", "GOOGLE_API_KEY"),
    "gemini": ("GEMINI_API_KEY", "GOOGLE_API_KEY"),
    "openrouter": ("OPENROUTER_API_KEY",),
    "xai": ("XAI_API_KEY",),
    "mistral": ("MISTRAL_API_KEY",),
    "azure-openai": ("AZURE_OPENAI_API_KEY",),
    "bedrock": ("AWS_ACCESS_KEY_ID", "AWS_BEARER_TOKEN_BEDROCK"),
    "amazon-bedrock": ("AWS_ACCESS_KEY_ID", "AWS_BEARER_TOKEN_BEDROCK"),
}

_ENV_TEMPLATE_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)")


@dataclasses.dataclass
class ParsedPiRun:
    n_input_tokens: int
    n_cache_tokens: int
    n_output_tokens: int
    cost_usd: Optional[float]
    assistant_count: int
    terminal_error: Optional[str]
    steps: list[dict[str, Any]]
    session_id: Optional[str] = None


def normalize_arch(uname_machine: str) -> str:
    value = uname_machine.strip().lower()
    if value in ("aarch64", "arm64"):
        return "aarch64"
    if value in ("x86_64", "amd64"):
        return "x86_64"
    raise ValueError(
        f"unsupported Linux container architecture `{uname_machine.strip()}`; expected aarch64/arm64 or x86_64/amd64"
    )


def build_arch_flag(normalized_arch: str) -> str:
    return "arm64" if normalized_arch == "aarch64" else "amd64"


def binary_name_for_arch(arch: str) -> str:
    normalized = normalize_arch(arch)
    return f"pi-linux-{normalized}"


def resolve_binary_for_uname(uname_machine: str, bin_dir: Path) -> Path:
    normalized = normalize_arch(uname_machine)
    candidate = bin_dir / binary_name_for_arch(normalized)
    if not candidate.is_file():
        flag = build_arch_flag(normalized)
        raise FileNotFoundError(
            f"Linux pi binary not found at {candidate} for container arch `{normalized}`. "
            f"Build it with: ./scripts/build-pi-linux.sh --arch {flag}"
        )
    return candidate


def parse_provider_and_model(model_name: Optional[str]) -> tuple[Optional[str], str]:
    if not model_name or not model_name.strip():
        raise ValueError("model_name must not be empty")
    trimmed = model_name.strip()
    if "/" in trimmed:
        provider, model_id = trimmed.split("/", 1)
        provider = provider.strip()
        model_id = model_id.strip()
        if not model_id:
            raise ValueError(f"invalid model_name `{model_name}`: missing model id")
        return (provider or None), model_id
    return None, trimmed


def parse_port_map(raw: Optional[str]) -> dict[int, int]:
    mapping: dict[int, int] = {}
    if not raw:
        return mapping
    for item in raw.split(","):
        part = item.strip()
        if not part:
            continue
        if ":" not in part:
            raise ValueError(f"invalid loopback_port_map entry `{part}`; expected SRC:DST")
        src_s, dst_s = part.split(":", 1)
        src = int(src_s.strip())
        dst = int(dst_s.strip())
        if not (1 <= src <= 65535 and 1 <= dst <= 65535):
            raise ValueError(f"port out of range in loopback_port_map `{part}`")
        mapping[src] = dst
    return mapping


def _url_effective_port(parsed: urllib.parse.SplitResult) -> Optional[int]:
    if parsed.port is not None:
        return parsed.port
    scheme = (parsed.scheme or "").lower()
    if scheme == "http":
        return 80
    if scheme == "https":
        return 443
    return None


def _rewrite_url(url: str, host_gateway: str, port_map: dict[int, int]) -> str:
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").lower()
    if host not in LOOPBACK_HOSTS:
        return url
    effective_port = _url_effective_port(parsed)
    if effective_port is not None and effective_port in port_map:
        mapped_port: Optional[int] = port_map[effective_port]
    else:
        mapped_port = parsed.port
    userinfo = ""
    if parsed.username is not None:
        userinfo = parsed.username
        if parsed.password is not None:
            userinfo += f":{parsed.password}"
        userinfo += "@"
    formatted_host = f"[{host_gateway}]" if ":" in host_gateway else host_gateway
    netloc = f"{userinfo}{formatted_host}"
    if mapped_port is not None:
        netloc = f"{netloc}:{mapped_port}"
    return urllib.parse.urlunsplit(
        (parsed.scheme, netloc, parsed.path, parsed.query, parsed.fragment)
    )


def extract_loopback_ports(
    models_data: dict[str, Any], provider: Optional[str] = None
) -> list[int]:
    ports: set[int] = set()
    providers = models_data.get("providers")
    if not isinstance(providers, dict):
        return []

    def inspect_url(candidate: Any) -> None:
        if not isinstance(candidate, str) or not candidate.strip():
            return
        parsed = urllib.parse.urlsplit(candidate.strip())
        if (parsed.hostname or "").lower() in LOOPBACK_HOSTS:
            port = _url_effective_port(parsed)
            if port is not None:
                ports.add(port)

    for prov_name, prov_cfg in providers.items():
        if provider is not None and prov_name != provider:
            continue
        if not isinstance(prov_cfg, dict):
            continue
        inspect_url(prov_cfg.get("baseUrl"))
        models = prov_cfg.get("models")
        if isinstance(models, list):
            for entry in models:
                if isinstance(entry, dict):
                    inspect_url(entry.get("baseUrl"))
    return sorted(ports)


def rewrite_models_json_for_container(
    models_data: dict[str, Any],
    host_gateway: str,
    port_map: Optional[dict[int, int]] = None,
) -> dict[str, Any]:
    rewritten = copy.deepcopy(models_data)
    effective_map = port_map or {}
    providers = rewritten.get("providers")
    if not isinstance(providers, dict):
        return rewritten
    for prov_cfg in providers.values():
        if not isinstance(prov_cfg, dict):
            continue
        if isinstance(prov_cfg.get("baseUrl"), str):
            prov_cfg["baseUrl"] = _rewrite_url(
                prov_cfg["baseUrl"], host_gateway, effective_map
            )
        models = prov_cfg.get("models")
        if isinstance(models, list):
            for entry in models:
                if isinstance(entry, dict) and isinstance(entry.get("baseUrl"), str):
                    entry["baseUrl"] = _rewrite_url(
                        entry["baseUrl"], host_gateway, effective_map
                    )
    return rewritten


def expand_env_templates(value: str, env: Mapping[str, str]) -> str:
    def _replace(match: re.Match) -> str:
        name = match.group(1) or match.group(2)
        resolved = env.get(name, "")
        if resolved:
            return resolved
        return match.group(0)

    return _ENV_TEMPLATE_RE.sub(_replace, value)


def _expand_models_env(models_data: dict[str, Any], env: Mapping[str, str]) -> dict[str, Any]:
    providers = models_data.get("providers")
    if not isinstance(providers, dict):
        return models_data
    for prov_cfg in providers.values():
        if not isinstance(prov_cfg, dict):
            continue
        if isinstance(prov_cfg.get("apiKey"), str):
            prov_cfg["apiKey"] = expand_env_templates(prov_cfg["apiKey"], env)
        headers = prov_cfg.get("headers")
        if isinstance(headers, dict):
            for hk, hv in list(headers.items()):
                if isinstance(hv, str):
                    headers[hk] = expand_env_templates(hv, env)
        models = prov_cfg.get("models")
        if isinstance(models, list):
            for entry in models:
                if isinstance(entry, dict) and isinstance(entry.get("headers"), dict):
                    for hk, hv in list(entry["headers"].items()):
                        if isinstance(hv, str):
                            entry["headers"][hk] = expand_env_templates(hv, env)
    return models_data


def parse_feature_overrides(raw: Optional[str]) -> dict[str, bool]:
    overrides: dict[str, bool] = {}
    if not raw:
        return overrides
    for item in raw.split(","):
        part = item.strip()
        if not part:
            continue
        if "=" in part:
            name, raw_val = part.split("=", 1)
            val_low = raw_val.strip().lower()
            if val_low in ("true", "1", "yes", "on"):
                enabled = True
            elif val_low in ("false", "0", "no", "off"):
                enabled = False
            else:
                raise ValueError(
                    f"invalid boolean value in feature `{part}`; expected true or false"
                )
        else:
            name = part
            enabled = True
        norm = re.sub(r"[-_]", "", name.strip().lower())
        if norm not in FEATURE_KEY_MAP:
            raise ValueError(
                f"unknown coding feature flag `{name.strip()}`; expected one of: "
                "hashline, memory, subagents, schedule, skills, prompt-templates, session-transfer"
            )
        overrides[FEATURE_KEY_MAP[norm]] = enabled
    return overrides


def _read_optional_json(path: Path) -> Optional[dict[str, Any]]:
    if not path.is_file():
        return None
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError(f"expected JSON object in {path}")
    return loaded


def _resolve_provider_env_api_key(
    provider: Optional[str], env: Mapping[str, str]
) -> Optional[str]:
    if not provider:
        return None
    for env_name in PROVIDER_ENV_KEYS.get(provider.lower(), ()):
        value = env.get(env_name, "").strip()
        if value:
            return value
    return None


def _has_valid_auth_entry(entry: Any) -> bool:
    if isinstance(entry, str):
        return bool(entry.strip())
    if not isinstance(entry, dict) or not entry:
        return False
    if entry.get("type") == "api_key":
        key = entry.get("key")
        return isinstance(key, str) and bool(key.strip())
    return any(
        bool(v.strip()) if isinstance(v, str) else bool(v)
        for v in entry.values()
    )


def _find_unresolved_template(value: str, env: Mapping[str, str]) -> Optional[str]:
    expanded = expand_env_templates(value, env)
    match = _ENV_TEMPLATE_RE.search(expanded)
    if match is not None:
        return match.group(1) or match.group(2)
    return None


def build_container_agent_files(
    source_agent_dir: Path,
    *,
    provider: Optional[str],
    host_gateway: str,
    port_map: Optional[dict[int, int]],
    tools: Optional[str],
    features: Optional[str],
    env: Mapping[str, str],
) -> dict[str, str]:
    files: dict[str, str] = {}

    models_data = _read_optional_json(source_agent_dir / "models.json")
    if models_data is not None:
        scoped_models = copy.deepcopy(models_data)
        if provider and isinstance(scoped_models.get("providers"), dict):
            providers_map = scoped_models["providers"]
            if provider in providers_map:
                scoped_models["providers"] = {provider: providers_map[provider]}
            else:
                scoped_models["providers"] = {}
        rewritten = rewrite_models_json_for_container(
            scoped_models, host_gateway=host_gateway, port_map=port_map
        )
        rewritten = _expand_models_env(rewritten, env)
        if not provider or rewritten.get("providers"):
            files["models.json"] = json.dumps(rewritten, indent=2) + "\n"

    auth_data = _read_optional_json(source_agent_dir / "auth.json")
    auth_out: dict[str, Any] = {}
    if auth_data is not None:
        if provider:
            if provider in auth_data and _has_valid_auth_entry(auth_data[provider]):
                auth_out[provider] = copy.deepcopy(auth_data[provider])
        else:
            auth_out = copy.deepcopy(auth_data)

    # Materialize host env-var API key into 0600 auth.json so child `bash` tools
    # inside the container never inherit provider keys via process env.
    if provider and provider not in auth_out:
        has_models_key = False
        if models_data is not None:
            providers_map = models_data.get("providers")
            if isinstance(providers_map, dict) and isinstance(
                providers_map.get(provider), dict
            ):
                raw_key = providers_map[provider].get("apiKey")
                if isinstance(raw_key, str):
                    expanded = expand_env_templates(raw_key, env).strip()
                    if expanded and not _ENV_TEMPLATE_RE.search(expanded):
                        has_models_key = True
        if not has_models_key:
            env_key = _resolve_provider_env_api_key(provider, env)
            if env_key:
                auth_out[provider] = {"type": "api_key", "key": env_key}
    if auth_out:
        files["auth.json"] = json.dumps(auth_out, indent=2) + "\n"

    feature_overrides = parse_feature_overrides(features)
    settings: dict[str, Any] = {}
    if tools is not None:
        tool_list = [t.strip() for t in tools.split(",") if t.strip()]
        settings["defaultTools"] = tool_list
    if feature_overrides:
        settings["features"] = feature_overrides
    files["settings.json"] = json.dumps(settings, indent=2) + "\n"

    memory_enabled = bool(feature_overrides.get("memory", False))
    files["memory.json"] = json.dumps({"version": 1, "enabled": memory_enabled}) + "\n"
    return files


def validate_local_credentials(
    provider: Optional[str],
    model_id: str,
    source_agent_dir: Path,
    env: Mapping[str, str],
) -> Optional[str]:
    if not model_id.strip():
        return "missing model id"
    models_data = _read_optional_json(source_agent_dir / "models.json")
    auth_data = _read_optional_json(source_agent_dir / "auth.json")

    if provider:
        if models_data is not None:
            providers = models_data.get("providers")
            if isinstance(providers, dict) and isinstance(providers.get(provider), dict):
                pcfg = providers[provider]
                headers = pcfg.get("headers")
                if isinstance(headers, dict):
                    for hk, hv in headers.items():
                        if isinstance(hv, str):
                            missing = _find_unresolved_template(hv, env)
                            if missing is not None:
                                return (
                                    f"unresolved env variable `{missing}` in models.json "
                                    f"provider `{provider}` header `{hk}`"
                                )
                models_list = pcfg.get("models")
                if isinstance(models_list, list):
                    for entry in models_list:
                        if (
                            isinstance(entry, dict)
                            and entry.get("id") == model_id
                            and isinstance(entry.get("headers"), dict)
                        ):
                            for hk, hv in entry["headers"].items():
                                if isinstance(hv, str):
                                    missing = _find_unresolved_template(hv, env)
                                    if missing is not None:
                                        return (
                                            f"unresolved env variable `{missing}` in models.json "
                                            f"model `{provider}/{model_id}` header `{hk}`"
                                        )
                if "apiKey" in pcfg and pcfg["apiKey"] is not None:
                    raw_key = pcfg["apiKey"]
                    if not isinstance(raw_key, str):
                        return f"invalid non-string apiKey for provider `{provider}` in models.json"
                    missing = _find_unresolved_template(raw_key, env)
                    if missing is not None:
                        return (
                            f"unresolved env variable `{missing}` in models.json "
                            f"provider `{provider}` apiKey"
                        )
                    expanded = expand_env_templates(raw_key, env).strip()
                    if expanded:
                        return None
                    return f"empty apiKey for provider `{provider}` in models.json"
                if isinstance(pcfg.get("baseUrl"), str) and pcfg["baseUrl"].strip():
                    return None
        if auth_data is not None and _has_valid_auth_entry(auth_data.get(provider)):
            return None
        if _resolve_provider_env_api_key(provider, env) is not None:
            return None
        return (
            f"no credentials found for provider `{provider}` in "
            f"{source_agent_dir / 'models.json'}, {source_agent_dir / 'auth.json'}, or host environment"
        )

    # No explicit provider: accept if any models.json / auth.json / known env var exists.
    if models_data is not None and isinstance(models_data.get("providers"), dict) and models_data["providers"]:
        return None
    if auth_data is not None and any(_has_valid_auth_entry(v) for v in auth_data.values()):
        return None
    for env_names in PROVIDER_ENV_KEYS.values():
        for name in env_names:
            if env.get(name, "").strip():
                return None
    return (
        f"no provider specified and no credentials found in {source_agent_dir} or host environment"
    )


def build_pi_run_command(
    *,
    instruction: str,
    provider: Optional[str],
    model_id: str,
    session_dir: str,
    log_path: str,
    thinking: Optional[str] = None,
    ssl_cert_file: Optional[str] = None,
) -> tuple[str, dict[str, str]]:
    token = uuid.uuid4().hex
    shell_var = f"pi_instruction_{token}"
    env_var = f"PI_TBENCH_INSTRUCTION_{token.upper()}"

    pi_args = [
        REMOTE_PI_BIN,
        "--print",
        "--mode",
        "json",
        "--agent-dir",
        REMOTE_AGENT_DIR,
        "--session-dir",
        session_dir,
        "--no-approve",
        "--no-extensions",
    ]
    if provider:
        pi_args.extend(["--provider", provider])
    pi_args.extend(["--model", model_id])
    if thinking:
        pi_args.extend(["--thinking", thinking])

    quoted_cmd = " ".join(shlex.quote(arg) for arg in pi_args)
    if ssl_cert_file:
        quoted_cmd = f"SSL_CERT_FILE={shlex.quote(ssl_cert_file)} {quoted_cmd}"
    quoted_session_dir = shlex.quote(session_dir)
    quoted_log_path = shlex.quote(log_path)

    command = (
        f'{shell_var}="${env_var}"; '
        f"unset {env_var}; "
        f"mkdir -p {quoted_session_dir} && "
        "{ status=$(exec 3>&1; { "
        f"printf '%s' \"${shell_var}\" | {quoted_cmd} 3>&- >{quoted_log_path} 2>&1; "
        'echo "$?" >&3; }) || status=$?; '
        'if [ "$status" != 0 ]; then '
        f"tail -c 8192 {quoted_log_path} >&2; "
        'exit "${status:-1}"; fi; }'
    )
    return command, {env_var: instruction}


def _extract_text_blocks(content: Any) -> str:
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "text":
            text = block.get("text")
            if isinstance(text, str):
                parts.append(text)
    return "".join(parts)


def _extract_thinking_blocks(content: Any) -> Optional[str]:
    if not isinstance(content, list):
        return None
    parts: list[str] = []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "thinking":
            thought = block.get("thinking") or block.get("text")
            if isinstance(thought, str) and thought:
                parts.append(thought)
    return "\n".join(parts) if parts else None


def _extract_tool_calls(content: Any) -> list[dict[str, Any]]:
    if not isinstance(content, list):
        return []
    calls: list[dict[str, Any]] = []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "toolCall":
            args = block.get("arguments")
            if not isinstance(args, dict):
                args = {"raw": args}
            calls.append(
                {
                    "tool_call_id": str(block.get("id") or ""),
                    "function_name": str(block.get("name") or ""),
                    "arguments": args,
                }
            )
    return calls


def _iter_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    if not path.is_file():
        return records
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        stripped = line.strip()
        if not stripped or not stripped.startswith("{"):
            continue
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            records.append(parsed)
    return records


def _parse_messages(
    entries: list[tuple[Optional[str], dict[str, Any]]],
    session_id: Optional[str],
) -> ParsedPiRun:
    n_input = 0
    n_cache = 0
    n_output = 0
    cost_total = 0.0
    has_cost = False
    assistant_count = 0
    last_stop_reason: Optional[str] = None
    last_error_message: Optional[str] = None

    steps: list[dict[str, Any]] = []
    tool_call_step_index: dict[str, int] = {}

    for timestamp, message in entries:
        role = message.get("role")
        if role == "user":
            text = _extract_text_blocks(message.get("content"))
            steps.append(
                {
                    "step_id": len(steps) + 1,
                    "timestamp": timestamp,
                    "source": "user",
                    "message": text,
                }
            )
        elif role == "assistant":
            assistant_count += 1
            stop_reason = message.get("stopReason")
            if isinstance(stop_reason, str):
                last_stop_reason = stop_reason
            err_msg = message.get("errorMessage")
            last_error_message = str(err_msg) if err_msg else None

            usage = message.get("usage")
            step_metrics: Optional[dict[str, Any]] = None
            if isinstance(usage, dict):
                inp = int(usage.get("input") or 0)
                out = int(usage.get("output") or 0)
                cache_read = int(usage.get("cacheRead") or 0)
                cache_write = int(usage.get("cacheWrite") or 0)
                prompt_tokens = inp + cache_read + cache_write
                n_input += prompt_tokens
                n_cache += cache_read
                n_output += out
                cost_val: Optional[float] = None
                cost_obj = usage.get("cost")
                if isinstance(cost_obj, dict) and cost_obj.get("total") is not None:
                    cost_val = float(cost_obj["total"])
                    if cost_val > 0.0:
                        has_cost = True
                        cost_total += cost_val
                step_metrics = {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": out,
                    "cached_tokens": cache_read,
                    "cost_usd": cost_val if (cost_val is not None and cost_val > 0.0) else None,
                }

            content = message.get("content")
            tool_calls = _extract_tool_calls(content)
            step: dict[str, Any] = {
                "step_id": len(steps) + 1,
                "timestamp": timestamp,
                "source": "agent",
                "model_name": message.get("model"),
                "message": _extract_text_blocks(content),
            }
            reasoning = _extract_thinking_blocks(content)
            if reasoning:
                step["reasoning_content"] = reasoning
            if tool_calls:
                step["tool_calls"] = tool_calls
            if step_metrics is not None:
                step["metrics"] = step_metrics
            idx = len(steps)
            steps.append(step)
            for tc in tool_calls:
                tc_id = tc.get("tool_call_id")
                if tc_id:
                    tool_call_step_index[tc_id] = idx
        elif role == "toolResult":
            tc_id = str(message.get("toolCallId") or "")
            obs_result = {
                "source_call_id": tc_id or None,
                "content": _extract_text_blocks(message.get("content")),
            }
            if tc_id and tc_id in tool_call_step_index:
                owner = steps[tool_call_step_index[tc_id]]
                obs = owner.setdefault("observation", {"results": []})
                obs["results"].append(obs_result)
            else:
                steps.append(
                    {
                        "step_id": len(steps) + 1,
                        "timestamp": timestamp,
                        "source": "system",
                        "message": "",
                        "observation": {"results": [obs_result]},
                    }
                )

    terminal_error: Optional[str] = None
    if assistant_count == 0:
        terminal_error = "pi produced zero assistant messages"
    elif last_stop_reason == "error":
        detail = last_error_message or "unknown provider/runtime error"
        terminal_error = f"pi ended with stopReason=error: {detail}"

    return ParsedPiRun(
        n_input_tokens=n_input,
        n_cache_tokens=n_cache,
        n_output_tokens=n_output,
        cost_usd=cost_total if has_cost else None,
        assistant_count=assistant_count,
        terminal_error=terminal_error,
        steps=steps,
        session_id=session_id,
    )


def extract_usage_and_steps(logs_dir: Path) -> ParsedPiRun:
    sessions_dir = logs_dir / "pi" / "sessions"
    session_files = sorted(sessions_dir.glob("*.jsonl")) if sessions_dir.is_dir() else []

    session_entries: list[tuple[Optional[str], dict[str, Any]]] = []
    session_id: Optional[str] = None

    if session_files:
        for path in session_files:
            for rec in _iter_jsonl(path):
                rec_type = rec.get("type")
                rec_kind = rec.get("kind")
                if (rec_kind == "header" or rec_type == "session") and session_id is None:
                    raw_id = rec.get("id")
                    if isinstance(raw_id, str) and raw_id:
                        session_id = raw_id
                elif rec_type == "message" and isinstance(rec.get("message"), dict):
                    ts = rec.get("timestamp")
                    session_entries.append((ts if isinstance(ts, str) else None, rec["message"]))
        if session_entries:
            parsed_session = _parse_messages(session_entries, session_id)
            if parsed_session.assistant_count > 0:
                return parsed_session

    # Fallback: parse raw NDJSON stream emitted by `pi --print --mode json`.
    ndjson_entries: list[tuple[Optional[str], dict[str, Any]]] = []
    ndjson_path = logs_dir / "pi.jsonl"
    for rec in _iter_jsonl(ndjson_path):
        rec_type = rec.get("type")
        if rec_type == "session" and session_id is None:
            raw_id = rec.get("id")
            if isinstance(raw_id, str) and raw_id:
                session_id = raw_id
        elif rec_type == "message_end" and isinstance(rec.get("message"), dict):
            ts = rec.get("timestamp")
            ndjson_entries.append((ts if isinstance(ts, str) else None, rec["message"]))
    if ndjson_entries:
        return _parse_messages(ndjson_entries, session_id)
    return _parse_messages(session_entries, session_id)
