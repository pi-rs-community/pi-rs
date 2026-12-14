from __future__ import annotations

import ast
import copy
import importlib.util
import json
import py_compile
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))


class HarborPiRsCoreTests(unittest.TestCase):
    def test_arch_normalization_and_binary_resolution(self) -> None:
        import harbor_pi_rs_core as core

        self.assertEqual(core.normalize_arch("aarch64"), "aarch64")
        self.assertEqual(core.normalize_arch("arm64\n"), "aarch64")
        self.assertEqual(core.normalize_arch("x86_64"), "x86_64")
        self.assertEqual(core.normalize_arch("amd64"), "x86_64")
        with self.assertRaises(ValueError):
            core.normalize_arch("riscv64")

        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = Path(tmp)
            arm_bin = bin_dir / "pi-linux-aarch64"
            arm_bin.write_bytes(b"\x7fELF")
            self.assertEqual(core.resolve_binary_for_uname("aarch64", bin_dir), arm_bin)
            with self.assertRaises(FileNotFoundError) as ctx:
                core.resolve_binary_for_uname("x86_64", bin_dir)
            self.assertIn("./scripts/build-pi-linux.sh --arch amd64", str(ctx.exception))

    def test_rewrite_models_json_loopback_ipv4_localhost_ipv6_and_port_map(self) -> None:
        import harbor_pi_rs_core as core

        original = {
            "providers": {
                "p1": {
                    "baseUrl": "http://127.0.0.1:8790/v1?x=1",
                    "apiKey": "k1",
                    "models": [{"id": "m1"}],
                },
                "p2": {
                    "baseUrl": "http://localhost:8790/v1",
                    "apiKey": "k2",
                    "models": [{"id": "m2", "baseUrl": "http://[::1]:8790/custom"}],
                },
                "ext": {
                    "baseUrl": "https://api.openai.com/v1",
                    "apiKey": "k3",
                    "models": [{"id": "gpt-5"}],
                },
            }
        }
        snapshot = copy.deepcopy(original)

        self.assertEqual(core.extract_loopback_ports(original), [8790])
        self.assertEqual(core.extract_loopback_ports(original, provider="ext"), [])

        rewritten = core.rewrite_models_json_for_container(
            original,
            host_gateway="host.lima.internal",
            port_map={8790: 54321},
        )
        self.assertEqual(original, snapshot, "must not mutate input dict")
        self.assertEqual(
            rewritten["providers"]["p1"]["baseUrl"],
            "http://host.lima.internal:54321/v1?x=1",
        )
        self.assertEqual(
            rewritten["providers"]["p2"]["baseUrl"],
            "http://host.lima.internal:54321/v1",
        )
        self.assertEqual(
            rewritten["providers"]["p2"]["models"][0]["baseUrl"],
            "http://host.lima.internal:54321/custom",
        )
        self.assertEqual(
            rewritten["providers"]["ext"]["baseUrl"],
            "https://api.openai.com/v1",
        )

        # Default-port loopback URLs (no explicit :port) default to 80/443
        default_port_models = {
            "providers": {
                "p80": {"baseUrl": "http://127.0.0.1/v1", "models": [{"id": "m"}]},
            }
        }
        self.assertEqual(core.extract_loopback_ports(default_port_models, "p80"), [80])
        rewritten_80 = core.rewrite_models_json_for_container(
            default_port_models,
            host_gateway="host.lima.internal",
            port_map={80: 55080},
        )
        self.assertEqual(
            rewritten_80["providers"]["p80"]["baseUrl"],
            "http://host.lima.internal:55080/v1",
        )

    def test_build_container_agent_files_materializes_env_credentials_and_settings(self) -> None:
        import harbor_pi_rs_core as core

        with tempfile.TemporaryDirectory() as tmp:
            agent_dir = Path(tmp)
            (agent_dir / "models.json").write_text(
                json.dumps(
                    {
                        "providers": {
                            "ferry-openai": {
                                "baseUrl": "http://127.0.0.1:8790/v1",
                                "apiKey": "$FERRY_TOKEN",
                                "headers": {"X-Custom": "Bearer ${CUSTOM_HDR}"},
                                "models": [{"id": "ferry-gpt-6-2-sol"}],
                            },
                            "other-provider": {
                                "baseUrl": "https://other.example/v1",
                                "apiKey": "other-secret-do-not-leak",
                                "models": [{"id": "other-m"}],
                            },
                        }
                    }
                ),
                encoding="utf-8",
            )
            (agent_dir / "auth.json").write_text(
                json.dumps(
                    {
                        "unrelated": {"type": "api_key", "key": "personal-token"},
                    }
                ),
                encoding="utf-8",
            )
            env = {
                "FERRY_TOKEN": "secret-ferry",
                "CUSTOM_HDR": "hdr-val",
                "OPENAI_API_KEY": "sk-env-openai",
            }

            files = core.build_container_agent_files(
                agent_dir,
                provider="ferry-openai",
                host_gateway="host.lima.internal",
                port_map={8790: 51234},
                tools="read,write,edit,bash,grep,find,ls",
                features="hashline,prompt-templates=false,session_transfer=true",
                env=env,
            )

            models = json.loads(files["models.json"])
            self.assertEqual(list(models["providers"].keys()), ["ferry-openai"])
            self.assertEqual(
                models["providers"]["ferry-openai"]["baseUrl"],
                "http://host.lima.internal:51234/v1",
            )
            self.assertEqual(models["providers"]["ferry-openai"]["apiKey"], "secret-ferry")
            self.assertEqual(
                models["providers"]["ferry-openai"]["headers"]["X-Custom"],
                "Bearer hdr-val",
            )
            # Unrelated auth.json entries must NOT be copied into the container
            self.assertNotIn("auth.json", files)

            # Env-var provider materializes into auth.json without copying unrelated auth entries
            files_openai = core.build_container_agent_files(
                agent_dir,
                provider="openai",
                host_gateway="host.lima.internal",
                port_map=None,
                tools=None,
                features=None,
                env=env,
            )
            auth = json.loads(files_openai["auth.json"])
            self.assertEqual(auth, {"openai": {"type": "api_key", "key": "sk-env-openai"}})

            # Empty env value must be treated as unset (matching pi-plugin-models resolver)
            self.assertEqual(core.expand_env_templates("$EMPTY_VAR", {"EMPTY_VAR": ""}), "$EMPTY_VAR")

            settings = json.loads(files["settings.json"])
            self.assertEqual(
                settings["defaultTools"],
                ["read", "write", "edit", "bash", "grep", "find", "ls"],
            )
            self.assertEqual(
                settings["features"],
                {
                    "hashline": True,
                    "promptTemplates": False,
                    "sessionTransfer": True,
                },
            )
            memory = json.loads(files["memory.json"])
            self.assertEqual(memory, {"version": 1, "enabled": False})

            files_mem = core.build_container_agent_files(
                agent_dir,
                provider="ferry-openai",
                host_gateway="host.lima.internal",
                port_map=None,
                tools=None,
                features="memory=true",
                env=env,
            )
            self.assertEqual(json.loads(files_mem["memory.json"])["enabled"], True)

    def test_validate_local_credentials_accepts_models_auth_env_and_rejects_missing(self) -> None:
        import harbor_pi_rs_core as core

        with tempfile.TemporaryDirectory() as tmp:
            agent_dir = Path(tmp)
            (agent_dir / "models.json").write_text(
                json.dumps(
                    {
                        "providers": {
                            "ferry-openai": {
                                "baseUrl": "http://127.0.0.1:8790/v1",
                                "apiKey": "literal-key",
                                "models": [{"id": "ferry-gpt-6-2-sol"}],
                            },
                            "env-broken": {
                                "baseUrl": "http://127.0.0.1:8790/v1",
                                "apiKey": "$MISSING_API_KEY",
                                "models": [{"id": "m1"}],
                            },
                            "hdr-broken": {
                                "baseUrl": "http://127.0.0.1:8790/v1",
                                "apiKey": "literal-key",
                                "headers": {"X-Auth": "Bearer ${MISSING_HDR}"},
                                "models": [{"id": "m1"}],
                            },
                            "keyless-local": {
                                "baseUrl": "http://127.0.0.1:11434/v1",
                                "models": [{"id": "llama3"}],
                            },
                        }
                    }
                ),
                encoding="utf-8",
            )
            (agent_dir / "auth.json").write_text(
                json.dumps(
                    {
                        "custom-auth": {"type": "api_key", "key": "k"},
                        "empty-auth": {},
                    }
                ),
                encoding="utf-8",
            )
            self.assertIsNone(
                core.validate_local_credentials("ferry-openai", "ferry-gpt-6-2-sol", agent_dir, {})
            )
            self.assertIsNone(
                core.validate_local_credentials("keyless-local", "llama3", agent_dir, {})
            )
            self.assertIsNone(
                core.validate_local_credentials("custom-auth", "m1", agent_dir, {})
            )
            self.assertIsNone(
                core.validate_local_credentials(
                    "anthropic", "claude-sonnet-4", agent_dir, {"ANTHROPIC_API_KEY": "sk-ant"}
                )
            )
            # Unresolved $ENV_VAR in apiKey/headers must fail even when baseUrl is present
            err_env = core.validate_local_credentials("env-broken", "m1", agent_dir, {})
            self.assertIsNotNone(err_env)
            self.assertIn("MISSING_API_KEY", err_env or "")
            err_hdr = core.validate_local_credentials("hdr-broken", "m1", agent_dir, {})
            self.assertIsNotNone(err_hdr)
            self.assertIn("MISSING_HDR", err_hdr or "")
            err_empty = core.validate_local_credentials("empty-auth", "m1", agent_dir, {})
            self.assertIsNotNone(err_empty)
            err = core.validate_local_credentials("unknown-provider", "m1", agent_dir, {})
            self.assertIsNotNone(err)
            self.assertIn("unknown-provider", err or "")

    def test_build_pi_run_command_hides_instruction_from_argv_and_omits_cli_tools(self) -> None:
        import harbor_pi_rs_core as core

        secret_instruction = "Fix the secret-task-marker bug in /app"
        cmd, env = core.build_pi_run_command(
            instruction=secret_instruction,
            provider="ferry-openai",
            model_id="ferry-gpt-6-2-sol",
            session_dir="/logs/agent/pi/sessions",
            log_path="/logs/agent/pi.jsonl",
            thinking="high",
        )
        self.assertNotIn(secret_instruction, cmd)
        self.assertNotIn("--tools", cmd)
        self.assertIn("--print", cmd)
        self.assertIn("--mode json", cmd)
        self.assertIn(f"--agent-dir {core.REMOTE_AGENT_DIR}", cmd)
        self.assertIn("--no-approve", cmd)
        self.assertIn("--no-extensions", cmd)
        self.assertIn("--thinking high", cmd)
        self.assertIn("exec 3>&1", cmd)
        self.assertEqual(len(env), 1)
        env_key, env_val = next(iter(env.items()))
        self.assertTrue(env_key.startswith("PI_TBENCH_INSTRUCTION_"))
        self.assertEqual(env_val, secret_instruction)
        self.assertIn(f"unset {env_key}", cmd)
        self.assertIn("printf '%s'", cmd)

        cmd_with_ca, env_with_ca = core.build_pi_run_command(
            instruction="hi",
            provider="ferry-openai",
            model_id="ferry-gpt-6-2-sol",
            session_dir="/logs/agent/pi/sessions",
            log_path="/logs/agent/pi.jsonl",
            ssl_cert_file="/tmp/harbor-pi-rs-agent/cacert.pem",
        )
        self.assertIn("SSL_CERT_FILE=/tmp/harbor-pi-rs-agent/cacert.pem", cmd_with_ca)
        self.assertEqual(len(env_with_ca), 1)

    def test_extract_usage_and_steps_parses_session_jsonl_ndjson_fallback_and_terminal_errors(
        self,
    ) -> None:
        import harbor_pi_rs_core as core

        # 1. Realistic Pi v4 session jsonl
        with tempfile.TemporaryDirectory() as tmp:
            logs_dir = Path(tmp)
            sessions_dir = logs_dir / "pi" / "sessions"
            sessions_dir.mkdir(parents=True)
            entries = [
                {"type": "session", "version": 4, "id": "sess-1", "timestamp": "2026-12-13T00:00:00Z"},
                {
                    "type": "message",
                    "id": "m1",
                    "timestamp": "2026-12-13T00:00:01Z",
                    "message": {
                        "role": "user",
                        "content": [{"type": "text", "text": "Solve task"}],
                    },
                },
                {
                    "type": "message",
                    "id": "m2",
                    "timestamp": "2026-12-13T00:00:02Z",
                    "message": {
                        "role": "assistant",
                        "model": "ferry-gpt-6-2-sol",
                        "stopReason": "toolUse",
                        "content": [
                            {"type": "thinking", "thinking": "Let me inspect."},
                            {"type": "text", "text": "Running ls."},
                            {
                                "type": "toolCall",
                                "id": "tc-1",
                                "name": "bash",
                                "arguments": {"command": "ls"},
                            },
                        ],
                        "usage": {
                            "input": 100,
                            "output": 25,
                            "cacheRead": 40,
                            "cacheWrite": 10,
                            "cost": {"total": 0.012},
                        },
                    },
                },
                {
                    "type": "message",
                    "id": "m3",
                    "timestamp": "2026-12-13T00:00:03Z",
                    "message": {
                        "role": "toolResult",
                        "toolCallId": "tc-1",
                        "toolName": "bash",
                        "content": [{"type": "text", "text": "app.py\n"}],
                        "isError": False,
                    },
                },
                {
                    "type": "message",
                    "id": "m4",
                    "timestamp": "2026-12-13T00:00:04Z",
                    "message": {
                        "role": "assistant",
                        "model": "ferry-gpt-6-2-sol",
                        "stopReason": "stop",
                        "content": [{"type": "text", "text": "Done!"}],
                        "usage": {
                            "input": 200,
                            "output": 15,
                            "cacheRead": 50,
                            "cacheWrite": 0,
                            "cost": {"total": 0.008},
                        },
                    },
                },
            ]
            (sessions_dir / "sess-1.jsonl").write_text(
                "\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8"
            )
            parsed = core.extract_usage_and_steps(logs_dir)
            self.assertEqual(parsed.assistant_count, 2)
            self.assertIsNone(parsed.terminal_error)
            self.assertEqual(parsed.n_input_tokens, 100 + 40 + 10 + 200 + 50)
            self.assertEqual(parsed.n_cache_tokens, 90)
            self.assertEqual(parsed.n_output_tokens, 40)
            self.assertAlmostEqual(parsed.cost_usd or 0.0, 0.020, places=6)
            self.assertEqual([s["source"] for s in parsed.steps], ["user", "agent", "agent"])
            self.assertEqual(parsed.steps[1]["tool_calls"][0]["function_name"], "bash")
            self.assertEqual(
                parsed.steps[1]["observation"]["results"][0]["content"], "app.py\n"
            )

        # 2. Recovery after earlier transient error -> terminal_error must be None
        with tempfile.TemporaryDirectory() as tmp:
            logs_dir = Path(tmp)
            sessions_dir = logs_dir / "pi" / "sessions"
            sessions_dir.mkdir(parents=True)
            entries = [
                {
                    "type": "message",
                    "message": {
                        "role": "assistant",
                        "stopReason": "error",
                        "errorMessage": "transient 429",
                        "content": [],
                    },
                },
                {
                    "type": "message",
                    "message": {
                        "role": "assistant",
                        "stopReason": "stop",
                        "content": [{"type": "text", "text": "Recovered"}],
                        "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0},
                    },
                },
            ]
            (sessions_dir / "rec.jsonl").write_text(
                "\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8"
            )
            parsed = core.extract_usage_and_steps(logs_dir)
            self.assertIsNone(parsed.terminal_error)

        # 3. Terminal stopReason == error -> terminal_error populated
        with tempfile.TemporaryDirectory() as tmp:
            logs_dir = Path(tmp)
            (logs_dir / "pi.jsonl").write_text(
                json.dumps(
                    {
                        "type": "message_end",
                        "message": {
                            "role": "assistant",
                            "stopReason": "error",
                            "errorMessage": "API Error: 500 Internal server error",
                            "content": [],
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            parsed = core.extract_usage_and_steps(logs_dir)
            self.assertEqual(parsed.assistant_count, 1)
            self.assertIn("500 Internal server error", parsed.terminal_error or "")

        # 4. Empty logs -> zero assistant messages flagged as terminal_error
        with tempfile.TemporaryDirectory() as tmp:
            parsed = core.extract_usage_and_steps(Path(tmp))
            self.assertEqual(parsed.assistant_count, 0)
            self.assertIsNotNone(parsed.terminal_error)

        # 5. Pi v4 {"kind": "header"} session_id + fallback to pi.jsonl when session lacks assistant
        with tempfile.TemporaryDirectory() as tmp:
            logs_dir = Path(tmp)
            sessions_dir = logs_dir / "pi" / "sessions"
            sessions_dir.mkdir(parents=True)
            (sessions_dir / "v4.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"kind": "header", "version": 4, "id": "v4-sess-id"}),
                        json.dumps(
                            {
                                "kind": "entry",
                                "type": "message",
                                "timestamp": "2026-12-13T00:00:01Z",
                                "message": {
                                    "role": "user",
                                    "content": [{"type": "text", "text": "task"}],
                                },
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            (logs_dir / "pi.jsonl").write_text(
                json.dumps(
                    {
                        "type": "message_end",
                        "message": {
                            "role": "assistant",
                            "stopReason": "error",
                            "errorMessage": "provider protocol error: test",
                            "content": [],
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            parsed = core.extract_usage_and_steps(logs_dir)
            self.assertEqual(parsed.session_id, "v4-sess-id")
            self.assertEqual(parsed.assistant_count, 1)
            self.assertIn("provider protocol error: test", parsed.terminal_error or "")

    def test_build_pi_linux_script_help_and_validation(self) -> None:
        script = SCRIPTS_DIR / "build-pi-linux.sh"
        self.assertTrue(script.is_file(), f"missing {script}")
        proc = subprocess.run([str(script), "--help"], capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        for flag in ("--arch", "--profile", "--output-dir", "--rust-image"):
            self.assertIn(flag, proc.stdout)

        bad = subprocess.run([str(script), "--arch", "mips"], capture_output=True, text=True)
        self.assertNotEqual(bad.returncode, 0)

    def test_harbor_pi_rs_module_compiles_and_declares_agent_classes(self) -> None:
        adapter_path = SCRIPTS_DIR / "harbor_pi_rs.py"
        self.assertTrue(adapter_path.is_file(), f"missing {adapter_path}")
        with tempfile.TemporaryDirectory() as tmp:
            py_compile.compile(str(adapter_path), cfile=str(Path(tmp) / "adapter.pyc"), doraise=True)
        tree = ast.parse(adapter_path.read_text(encoding="utf-8"))
        classes = {node.name for node in tree.body if isinstance(node, ast.ClassDef)}
        self.assertIn("PiRsOptions", classes)
        self.assertIn("PiRsAgent", classes)

    def test_loopback_tcp_relay_forwards_bytes_and_blocks_public_peer_ips(self) -> None:
        script_path = SCRIPTS_DIR / "tbench-eval.py"
        self.assertTrue(script_path.is_file(), f"missing {script_path}")
        spec = importlib.util.spec_from_file_location("tbench_eval", script_path)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        for allowed in ("127.0.0.1", "10.0.2.2", "172.17.0.2", "192.168.5.2", "::1", "fe80::1"):
            self.assertTrue(mod.is_allowed_peer_ip(allowed), f"should allow {allowed}")
        for blocked in ("8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"):
            self.assertFalse(mod.is_allowed_peer_ip(blocked), f"should block {blocked}")

        class EchoHandler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                data = self.request.recv(1024)
                if data:
                    self.request.sendall(b"echo:" + data)

        echo_server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), EchoHandler)
        echo_thread = threading.Thread(target=echo_server.serve_forever, daemon=True)
        echo_thread.start()
        try:
            echo_port = echo_server.server_address[1]
            with mod.LoopbackTcpRelay(target_port=echo_port, bind_host="127.0.0.1") as relay:
                with socket.create_connection(("127.0.0.1", relay.listen_port), timeout=5) as sock:
                    sock.sendall(b"ping")
                    sock.shutdown(socket.SHUT_WR)
                    response = sock.recv(1024)
                self.assertEqual(response, b"echo:ping")
        finally:
            echo_server.shutdown()
            echo_server.server_close()

        # Verify HTTP Host header rewriting to loopback (required by local gateways like ferry)
        seen_hosts: list[str] = []

        class HostCheckingHttpHandler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                raw = b""
                while b"\r\n\r\n" not in raw:
                    chunk = self.request.recv(4096)
                    if not chunk:
                        break
                    raw += chunk
                header_text = raw.split(b"\r\n\r\n", 1)[0].decode("latin1")
                host_val = ""
                for line in header_text.splitlines()[1:]:
                    if line.lower().startswith("host:"):
                        host_val = line.split(":", 1)[1].strip()
                seen_hosts.append(host_val)
                expected = f"127.0.0.1:{self.server.server_address[1]}"
                if host_val == expected:
                    self.request.sendall(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nconnection: keep-alive\r\n\r\nok"
                    )
                else:
                    self.request.sendall(
                        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndeny"
                    )

        http_server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), HostCheckingHttpHandler)
        http_thread = threading.Thread(target=http_server.serve_forever, daemon=True)
        http_thread.start()
        try:
            http_port = http_server.server_address[1]
            with mod.LoopbackTcpRelay(target_port=http_port, bind_host="127.0.0.1") as relay:
                for _ in range(2):
                    with socket.create_connection(("127.0.0.1", relay.listen_port), timeout=5) as sock:
                        req = (
                            f"POST /v1/responses HTTP/1.1\r\n"
                            f"Host: host.lima.internal:{relay.listen_port}\r\n"
                            f"Connection: keep-alive\r\n"
                            f"Content-Length: 2\r\n"
                            f"\r\n"
                            f"{{}}"
                        ).encode("latin1")
                        sock.sendall(req)
                        resp = sock.recv(4096)
                    self.assertIn(b"200 OK", resp)
                    self.assertIn(b"Connection: close", resp)
                    self.assertNotIn(b"keep-alive", resp.lower())
                    self.assertTrue(resp.endswith(b"ok"))
            self.assertEqual(seen_hosts, [f"127.0.0.1:{http_port}"] * 2)
        finally:
            http_server.shutdown()
            http_server.server_close()

        # Verify IPv6 Host bracketing, 100 Continue handling, and oversized header rejection
        ipv6_head = mod._rewrite_http_head(
            b"POST /v1 HTTP/1.1\r\nHost: host.lima.internal:1234",
            "::1",
            8790,
        )
        self.assertIn(b"Host: [::1]:8790", ipv6_head)
        self.assertIn(b"Connection: close", ipv6_head)

        class ContinueAndOversizeHandler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                raw = b""
                while b"\r\n\r\n" not in raw:
                    chunk = self.request.recv(4096)
                    if not chunk:
                        return
                    raw += chunk
                self.request.sendall(
                    b"HTTP/1.1 100 Continue\r\n\r\n"
                    b"HTTP/1.1 200 OK\r\nconnection: keep-alive\r\nContent-Length: 2\r\n\r\nok"
                )

        c_server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), ContinueAndOversizeHandler)
        c_thread = threading.Thread(target=c_server.serve_forever, daemon=True)
        c_thread.start()
        try:
            c_port = c_server.server_address[1]
            with mod.LoopbackTcpRelay(target_port=c_port, bind_host="127.0.0.1") as relay:
                with socket.create_connection(("127.0.0.1", relay.listen_port), timeout=5) as sock:
                    sock.sendall(
                        f"POST /v1 HTTP/1.1\r\nHost: host.lima.internal:{relay.listen_port}\r\nExpect: 100-continue\r\n\r\n".encode(
                            "latin1"
                        )
                    )
                    sock.shutdown(socket.SHUT_WR)
                    chunks = []
                    while True:
                        part = sock.recv(4096)
                        if not part:
                            break
                        chunks.append(part)
                    resp = b"".join(chunks)
                self.assertIn(b"100 Continue", resp)
                self.assertIn(b"200 OK", resp)
                self.assertIn(b"Connection: close", resp)
                self.assertNotIn(b"keep-alive", resp.lower())

                # Oversized HTTP header (>64 KiB without terminator) must be rejected with 431
                with socket.create_connection(("127.0.0.1", relay.listen_port), timeout=5) as sock:
                    try:
                        sock.sendall(b"POST /v1 HTTP/1.1\r\nX-Pad: " + (b"A" * 70000) + b"\r\n\r\n")
                        sock.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                    try:
                        resp_big = sock.recv(4096)
                    except ConnectionResetError:
                        resp_big = b""
                self.assertTrue(
                    resp_big == b"" or b"431 " in resp_big,
                    f"expected 431 or close for oversized header, got: {resp_big!r}",
                )
        finally:
            c_server.shutdown()
            c_server.server_close()

    def test_tbench_eval_dry_run_resolves_defaults_and_harbor_flags(self) -> None:
        script_path = SCRIPTS_DIR / "tbench-eval.py"
        self.assertTrue(script_path.is_file(), f"missing {script_path}")
        with tempfile.TemporaryDirectory() as tmp:
            agent_dir = Path(tmp)
            (agent_dir / "settings.json").write_text(
                json.dumps(
                    {
                        "defaultProvider": "ferry-openai",
                        "defaultModel": "ferry-gpt-6-2-sol",
                    }
                ),
                encoding="utf-8",
            )
            (agent_dir / "models.json").write_text(
                json.dumps(
                    {
                        "providers": {
                            "ferry-openai": {
                                "baseUrl": "http://127.0.0.1:8790/v1",
                                "apiKey": "k",
                                "models": [{"id": "ferry-gpt-6-2-sol"}],
                            }
                        }
                    }
                ),
                encoding="utf-8",
            )
            proc = subprocess.run(
                [
                    sys.executable,
                    str(script_path),
                    "--agent-dir",
                    str(agent_dir),
                    "--limit",
                    "2",
                    "--task",
                    "hello-world",
                    "--feature",
                    "hashline",
                    "--tools",
                    "read,write,edit,bash",
                    "--dry-run",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            out = proc.stdout
            self.assertIn("--dataset terminal-bench@2.0", out)
            self.assertIn("--agent harbor_pi_rs:PiRsAgent", out)
            self.assertIn("--model ferry-openai/ferry-gpt-6-2-sol", out)
            self.assertIn("-i hello-world", out)
            self.assertNotIn(" -t hello-world", out)
            self.assertIn("features=hashline", out)
            self.assertIn("tools=read,write,edit,bash", out)
            self.assertIn("PYTHONPATH=", out)

            # Duplicate provider/model prefix dedup, --tools "", --thinking max
            proc_edge = subprocess.run(
                [
                    sys.executable,
                    str(script_path),
                    "--agent-dir",
                    str(agent_dir),
                    "--provider",
                    "ferry-openai",
                    "--model",
                    "ferry-openai/ferry-gpt-6-2-sol",
                    "--tools",
                    "",
                    "--thinking",
                    "max",
                    "--dry-run",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc_edge.returncode, 0, proc_edge.stdout + proc_edge.stderr)
            self.assertIn("--model ferry-openai/ferry-gpt-6-2-sol", proc_edge.stdout)
            self.assertNotIn("ferry-openai/ferry-openai/", proc_edge.stdout)
            self.assertIn("tools=", proc_edge.stdout)
            self.assertIn("thinking=max", proc_edge.stdout)

            # Invalid --feature exits cleanly with status 2 (no raw traceback)
            proc_bad = subprocess.run(
                [
                    sys.executable,
                    str(script_path),
                    "--agent-dir",
                    str(agent_dir),
                    "--feature",
                    "nonexistent-flag",
                    "--dry-run",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc_bad.returncode, 2)
            self.assertIn("error:", proc_bad.stderr)
            self.assertNotIn("Traceback", proc_bad.stderr)


if __name__ == "__main__":
    unittest.main()
