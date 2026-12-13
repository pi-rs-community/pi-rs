#!/usr/bin/env python3
"""Ergonomic runner for Terminal-Bench 2.0 via Harbor using native Linux `pi-rs`.

Uses Python 3.9+ stdlib only. Builds the static Linux `pi` binary on demand,
starts an ephemeral private-peer-only TCP relay for loopback `models.json`
providers (such as local `ferry` on `127.0.0.1:8790`), and launches Harbor with
`harbor_pi_rs:PiRsAgent`.
"""

from __future__ import annotations

import argparse
import contextlib
import ipaddress
import json
import os
import platform
import shlex
import shutil
import socket
import socketserver
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any, Optional, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from harbor_pi_rs_core import (  # noqa: E402
    binary_name_for_arch,
    build_arch_flag,
    extract_loopback_ports,
    normalize_arch,
    parse_feature_overrides,
    parse_provider_and_model,
)


def is_allowed_peer_ip(ip_str: str) -> bool:
    """Allow only loopback, RFC1918/private, or link-local container/VM peers."""
    cleaned = ip_str.strip()
    if "%" in cleaned:
        cleaned = cleaned.split("%", 1)[0]
    try:
        addr = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    if addr.is_unspecified or addr.is_multicast:
        return False
    return bool(addr.is_loopback or addr.is_private or addr.is_link_local)


_HTTP_METHODS = (
    b"GET ",
    b"POST ",
    b"PUT ",
    b"PATCH ",
    b"DELETE ",
    b"HEAD ",
    b"OPTIONS ",
)
_MAX_HTTP_HEADER_BYTES = 65536
_HEADER_READ_TIMEOUT_SEC = 15.0


def _could_be_http_method(prefix: bytes) -> bool:
    for method in _HTTP_METHODS:
        if method.startswith(prefix) or prefix.startswith(method):
            return True
    return False


def _format_host_port(host: str, port: int) -> str:
    formatted = f"[{host}]" if ":" in host and not host.startswith("[") else host
    return f"{formatted}:{port}"


def _rewrite_http_head(header_bytes: bytes, target_host: str, target_port: int) -> bytes:
    lines = header_bytes.split(b"\r\n")
    if not lines:
        return header_bytes
    req_line = lines[0]
    parts = req_line.split(b" ")
    if len(parts) != 3 or not parts[2].startswith(b"HTTP/1."):
        return header_bytes
    host_val = _format_host_port(target_host, target_port).encode("ascii")
    out_lines = [req_line]
    saw_host = False
    saw_connection = False
    for line in lines[1:]:
        low = line.lower()
        if low.startswith(b"host:"):
            out_lines.append(b"Host: " + host_val)
            saw_host = True
        elif low.startswith(b"connection:"):
            out_lines.append(b"Connection: close")
            saw_connection = True
        else:
            out_lines.append(line)
    if not saw_host:
        out_lines.append(b"Host: " + host_val)
    if not saw_connection:
        out_lines.append(b"Connection: close")
    return b"\r\n".join(out_lines)


def _could_be_http_response(prefix: bytes) -> bool:
    return b"HTTP/1.".startswith(prefix) or prefix.startswith(b"HTTP/1.")


def _is_interim_http_response(header_bytes: bytes) -> bool:
    first_line = header_bytes.split(b"\r\n", 1)[0]
    parts = first_line.split(b" ")
    return len(parts) >= 2 and parts[0].startswith(b"HTTP/1.") and parts[1].startswith(b"1")


def _rewrite_http_response_head(header_bytes: bytes) -> bytes:
    lines = header_bytes.split(b"\r\n")
    if not lines or not lines[0].startswith(b"HTTP/1."):
        return header_bytes
    out_lines = [lines[0]]
    saw_connection = False
    for line in lines[1:]:
        if line.lower().startswith(b"connection:"):
            out_lines.append(b"Connection: close")
            saw_connection = True
        else:
            out_lines.append(line)
    if not saw_connection:
        out_lines.append(b"Connection: close")
    return b"\r\n".join(out_lines)


def _pump_upstream_to_client(upstream: socket.socket, client: socket.socket) -> None:
    try:
        buf = b""
        while True:
            while b"\r\n\r\n" not in buf and len(buf) < _MAX_HTTP_HEADER_BYTES:
                chunk = upstream.recv(65536)
                if not chunk:
                    break
                buf += chunk
                if not _could_be_http_response(buf):
                    break
            if not buf:
                break
            if b"\r\n\r\n" in buf and buf.startswith(b"HTTP/1."):
                head, rest = buf.split(b"\r\n\r\n", 1)
                if _is_interim_http_response(head):
                    client.sendall(head + b"\r\n\r\n")
                    buf = rest
                    continue
                rewritten = _rewrite_http_response_head(head) + b"\r\n\r\n" + rest
                client.sendall(rewritten)
                break
            client.sendall(buf)
            break
        while True:
            chunk = upstream.recv(65536)
            if not chunk:
                break
            client.sendall(chunk)
    except OSError:
        pass
    finally:
        try:
            client.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def _pump_client_to_upstream(
    client: socket.socket,
    upstream: socket.socket,
    target_host: str,
    target_port: int,
) -> None:
    try:
        client.settimeout(_HEADER_READ_TIMEOUT_SEC)
        buf = b""
        while b"\r\n\r\n" not in buf and len(buf) < _MAX_HTTP_HEADER_BYTES:
            chunk = client.recv(65536)
            if not chunk:
                break
            buf += chunk
            if not _could_be_http_method(buf):
                break
        client.settimeout(None)
        if buf:
            looks_http = any(buf.startswith(m) for m in _HTTP_METHODS)
            if looks_http and b"\r\n\r\n" not in buf:
                # Reject oversized/incomplete HTTP headers instead of forwarding
                # an unrewritten Host header to the loopback gateway.
                try:
                    client.sendall(
                        b"HTTP/1.1 431 Request Header Fields Too Large\r\n"
                        b"Content-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                except OSError:
                    pass
                try:
                    client.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
                return
            if looks_http:
                head, rest = buf.split(b"\r\n\r\n", 1)
                rewritten = (
                    _rewrite_http_head(head, target_host, target_port)
                    + b"\r\n\r\n"
                    + rest
                )
                upstream.sendall(rewritten)
            else:
                upstream.sendall(buf)
        while True:
            chunk = client.recv(65536)
            if not chunk:
                break
            upstream.sendall(chunk)
    except OSError:
        pass
    finally:
        try:
            upstream.shutdown(socket.SHUT_WR)
        except OSError:
            pass


class _LoopbackRelayServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        *,
        target_host: str,
        target_port: int,
    ) -> None:
        self.target_host = target_host
        self.target_port = target_port
        self._active_lock = threading.Lock()
        self._active_sockets: set[socket.socket] = set()
        super().__init__(server_address, _LoopbackRelayHandler)

    def track_socket(self, sock: socket.socket) -> None:
        with self._active_lock:
            self._active_sockets.add(sock)

    def untrack_socket(self, sock: socket.socket) -> None:
        with self._active_lock:
            self._active_sockets.discard(sock)

    def close_active_sockets(self) -> None:
        with self._active_lock:
            sockets = list(self._active_sockets)
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass


class _LoopbackRelayHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        peer_ip = str(self.client_address[0])
        if not is_allowed_peer_ip(peer_ip):
            return
        server = self.server
        assert isinstance(server, _LoopbackRelayServer)
        try:
            upstream = socket.create_connection(
                (server.target_host, server.target_port), timeout=10.0
            )
        except OSError:
            return
        server.track_socket(self.request)
        server.track_socket(upstream)
        try:
            upstream.settimeout(None)
            self.request.settimeout(None)
            t = threading.Thread(
                target=_pump_upstream_to_client,
                args=(upstream, self.request),
                daemon=True,
            )
            t.start()
            _pump_client_to_upstream(
                self.request,
                upstream,
                server.target_host,
                server.target_port,
            )
            t.join()
        finally:
            server.untrack_socket(self.request)
            server.untrack_socket(upstream)
            try:
                upstream.close()
            except OSError:
                pass


class LoopbackTcpRelay:
    """Ephemeral TCP relay forwarding private/VM container peers to host loopback."""

    def __init__(
        self,
        target_port: int,
        *,
        bind_host: str = "0.0.0.0",
        target_host: str = "127.0.0.1",
    ) -> None:
        self.target_port = int(target_port)
        self.bind_host = bind_host
        self.target_host = target_host
        self._server: Optional[_LoopbackRelayServer] = None
        self._thread: Optional[threading.Thread] = None
        self.listen_port: int = 0

    def __enter__(self) -> "LoopbackTcpRelay":
        self._server = _LoopbackRelayServer(
            (self.bind_host, 0),
            target_host=self.target_host,
            target_port=self.target_port,
        )
        self.listen_port = int(self._server.server_address[1])
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.1},
            daemon=True,
        )
        self._thread.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._server is not None:
            self._server.close_active_sockets()
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None


def _resolve_agent_dir(explicit: Optional[str]) -> Path:
    if explicit and explicit.strip():
        return Path(explicit).expanduser().resolve()
    env_dir = os.environ.get("PI_AGENT_DIR", "").strip()
    if env_dir:
        return Path(env_dir).expanduser().resolve()
    return (Path.home() / ".pi" / "agent").resolve()


def _read_optional_json(path: Path) -> Optional[dict[str, Any]]:
    if not path.is_file():
        return None
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError(f"expected JSON object in {path}")
    return loaded


def _resolve_provider_and_model(
    cli_provider: Optional[str],
    cli_model: Optional[str],
    agent_dir: Path,
) -> tuple[Optional[str], str]:
    provider = (cli_provider or "").strip() or None
    model = (cli_model or "").strip() or None

    if model and "/" in model and provider is None:
        parsed_prov, parsed_model = parse_provider_and_model(model)
        provider = parsed_prov
        model = parsed_model

    if provider is None:
        env_prov = os.environ.get("PI_PROVIDER", "").strip()
        if env_prov:
            provider = env_prov
    if model is None:
        env_model = os.environ.get("PI_MODEL", "").strip()
        if env_model:
            if "/" in env_model and provider is None:
                parsed_prov, parsed_model = parse_provider_and_model(env_model)
                provider = parsed_prov
                model = parsed_model
            else:
                model = env_model

    settings = _read_optional_json(agent_dir / "settings.json")
    if settings is not None:
        if provider is None:
            raw_prov = settings.get("defaultProvider")
            if isinstance(raw_prov, str) and raw_prov.strip():
                provider = raw_prov.strip()
        if model is None:
            raw_model = settings.get("defaultModel")
            if isinstance(raw_model, str) and raw_model.strip():
                model = raw_model.strip()

    if not model:
        raise ValueError(
            "could not resolve model; pass --provider/--model, set PI_PROVIDER/PI_MODEL, "
            f"or configure defaultProvider/defaultModel in {agent_dir / 'settings.json'}"
        )
    if provider and model.startswith(f"{provider}/"):
        stripped = model[len(provider) + 1 :].strip()
        if stripped:
            model = stripped
    return provider, model


def _host_arch_flag() -> str:
    return build_arch_flag(normalize_arch(platform.machine()))


def _ensure_linux_binaries(
    *,
    arch_choice: str,
    dataset: str,
    bin_dir: Path,
    rebuild: bool,
) -> None:
    if arch_choice == "auto":
        host = _host_arch_flag()
        if dataset.startswith("terminal-bench") and host == "arm64":
            targets = ["arm64", "amd64"]
        else:
            targets = [host]
    elif arch_choice == "host":
        targets = [_host_arch_flag()]
    elif arch_choice == "all":
        targets = ["arm64", "amd64"]
    else:
        targets = [arch_choice]

    missing = [a for a in targets if not (bin_dir / binary_name_for_arch(a)).is_file()]
    to_build = targets if rebuild else missing
    if not to_build:
        return

    builder = SCRIPTS_DIR / "build-pi-linux.sh"
    build_flag = "all" if set(to_build) == {"arm64", "amd64"} else to_build[0]
    cmd = [str(builder), "--arch", build_flag, "--output-dir", str(bin_dir)]
    print(f"[tbench-eval] building Linux pi binary: {' '.join(shlex.quote(c) for c in cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=str(REPO_ROOT), check=False)
    if proc.returncode != 0:
        raise SystemExit(proc.returncode)


def _harbor_base_command(harbor_bin: Optional[str], *, dry_run: bool) -> list[str]:
    if harbor_bin:
        return [harbor_bin, "run"]
    if not dry_run and shutil.which("uvx") is None:
        found_harbor = shutil.which("harbor")
        if found_harbor:
            return [found_harbor, "run"]
        raise SystemExit(
            "neither `uvx` nor `harbor` was found on PATH. "
            "Install uv (`brew install uv`) or pass --harbor-bin <path>."
        )
    return ["uvx", "--python", "3.12", "--from", "harbor", "harbor", "run"]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run Terminal-Bench 2.0 via Harbor using the compiled Linux pi-rs binary."
    )
    parser.add_argument(
        "--dataset",
        default="terminal-bench@2.0",
        help="Harbor dataset specifier (default: terminal-bench@2.0).",
    )
    parser.add_argument("--provider", default=None, help="Pi provider name.")
    parser.add_argument("--model", default=None, help="Pi model id (or provider/model).")
    parser.add_argument(
        "--thinking",
        choices=("off", "minimal", "low", "medium", "high", "xhigh", "max"),
        default=None,
        help="Optional pi --thinking level.",
    )
    parser.add_argument(
        "--tools",
        default=None,
        help="Comma-separated defaultTools written to isolated container settings.json.",
    )
    parser.add_argument(
        "--feature",
        action="append",
        default=[],
        help="Coding feature toggle (repeatable, e.g. --feature hashline --feature memory=false).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of dataset tasks to run (Harbor -l).",
    )
    parser.add_argument(
        "--task",
        action="append",
        default=[],
        help="Dataset task name/glob filter (repeatable, Harbor -i / --include-task-name).",
    )
    parser.add_argument(
        "--n-concurrent",
        type=int,
        default=1,
        help="Number of concurrent Harbor trials (default: 1).",
    )
    parser.add_argument(
        "--jobs-dir",
        default=str(REPO_ROOT / ".eval" / "tbench"),
        help="Directory for Harbor job outputs (default: .eval/tbench).",
    )
    parser.add_argument("--job-name", default=None, help="Optional Harbor job name.")
    parser.add_argument(
        "--arch",
        choices=("auto", "host", "arm64", "amd64", "all"),
        default="auto",
        help="Linux binary architecture to pre-build (default: auto; builds arm64+amd64 for terminal-bench on Apple Silicon).",
    )
    parser.add_argument(
        "--bin-dir",
        default=str(REPO_ROOT / ".eval" / "bin"),
        help="Directory holding pi-linux-<arch> binaries (default: .eval/bin).",
    )
    parser.add_argument(
        "--agent-dir",
        default=None,
        help="Host Pi agent directory (default: $PI_AGENT_DIR or ~/.pi/agent).",
    )
    parser.add_argument(
        "--host-gateway",
        default=None,
        help="Override container-reachable host gateway hostname.",
    )
    parser.add_argument(
        "--harbor-bin",
        default=None,
        help="Explicit harbor executable (default: uvx --python 3.12 --from harbor harbor).",
    )
    parser.add_argument(
        "--skip-build",
        action="store_true",
        help="Skip pre-building Linux binaries before launching Harbor.",
    )
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="Force rebuilding the target Linux binary before launching Harbor.",
    )
    parser.add_argument(
        "--no-auto-build",
        action="store_true",
        help="Disable lazy auto-building if a task container uses an unbuilt arch.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the resolved Harbor command and environment without executing.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    agent_dir = _resolve_agent_dir(args.agent_dir)
    bin_dir = Path(args.bin_dir).expanduser().resolve()
    jobs_dir = Path(args.jobs_dir).expanduser().resolve()

    features_csv = ",".join(part.strip() for part in args.feature if part.strip()) or None
    try:
        if features_csv:
            parse_feature_overrides(features_csv)
        provider, model_id = _resolve_provider_and_model(
            args.provider, args.model, agent_dir
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    full_model = f"{provider}/{model_id}" if provider else model_id

    models_data = _read_optional_json(agent_dir / "models.json")
    loopback_ports = (
        extract_loopback_ports(models_data, provider) if models_data is not None else []
    )

    if not args.dry_run and not args.skip_build:
        _ensure_linux_binaries(
            arch_choice=args.arch,
            dataset=args.dataset,
            bin_dir=bin_dir,
            rebuild=args.rebuild,
        )

    existing_pythonpath = os.environ.get("PYTHONPATH", "").strip()
    pythonpath = (
        f"{SCRIPTS_DIR}{os.pathsep}{existing_pythonpath}"
        if existing_pythonpath
        else str(SCRIPTS_DIR)
    )

    with contextlib.ExitStack() as stack:
        port_map_entries: list[str] = []
        for port in loopback_ports:
            if args.dry_run:
                port_map_entries.append(f"{port}:<ephemeral>")
            else:
                relay = stack.enter_context(
                    LoopbackTcpRelay(target_port=port, bind_host="0.0.0.0")
                )
                port_map_entries.append(f"{port}:{relay.listen_port}")
                print(
                    f"[tbench-eval] relaying private peers :{relay.listen_port} -> 127.0.0.1:{port}",
                    flush=True,
                )

        cmd = _harbor_base_command(args.harbor_bin, dry_run=args.dry_run)
        cmd.extend(
            [
                "--dataset",
                args.dataset,
                "--agent",
                "harbor_pi_rs:PiRsAgent",
                "--model",
                full_model,
                "--jobs-dir",
                str(jobs_dir),
                "-n",
                str(args.n_concurrent),
            ]
        )
        if args.limit is not None:
            cmd.extend(["-l", str(args.limit)])
        for task_name in args.task:
            if task_name.strip():
                cmd.extend(["-i", task_name.strip()])
        if args.job_name:
            cmd.extend(["--job-name", args.job_name])

        agent_kwargs: list[str] = [
            f"bin_dir={bin_dir}",
            f"agent_dir={agent_dir}",
            f"auto_build={'false' if args.no_auto_build else 'true'}",
        ]
        if args.host_gateway:
            agent_kwargs.append(f"host_gateway={args.host_gateway}")
        if port_map_entries:
            agent_kwargs.append(f"loopback_port_map={','.join(port_map_entries)}")
        if args.tools is not None:
            agent_kwargs.append(f"tools={args.tools}")
        if features_csv:
            agent_kwargs.append(f"features={features_csv}")
        if args.thinking:
            agent_kwargs.append(f"thinking={args.thinking}")

        for kv in agent_kwargs:
            cmd.extend(["--ak", kv])

        if args.dry_run:
            quoted_cmd = " ".join(shlex.quote(part) for part in cmd)
            print(f"PYTHONPATH={shlex.quote(pythonpath)} {quoted_cmd}")
            return 0

        env = dict(os.environ)
        env["PYTHONPATH"] = pythonpath
        proc = subprocess.run(cmd, env=env, cwd=str(REPO_ROOT), check=False)
        return int(proc.returncode)


if __name__ == "__main__":
    raise SystemExit(main())
