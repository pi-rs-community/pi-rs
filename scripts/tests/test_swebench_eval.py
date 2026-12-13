from __future__ import annotations

import importlib.util
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "swebench-eval.py"


def load_module():
    if not SCRIPT_PATH.is_file():
        raise FileNotFoundError(f"missing script: {SCRIPT_PATH}")
    spec = importlib.util.spec_from_file_location("swebench_eval", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["swebench_eval"] = module
    spec.loader.exec_module(module)
    return module


def create_fixture_repo(base_dir: Path, owner: str = "demo", name: str = "repo") -> tuple[Path, str, str]:
    repo_dir = base_dir / owner / name
    repo_dir.mkdir(parents=True)
    subprocess.run(["git", "init", "-q"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.email", "eval@example.com"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.name", "Eval Fixture"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "uploadpack.allowAnySHA1InWant", "true"], cwd=repo_dir, check=True)
    (repo_dir / "app.py").write_text("def value():\n    return 'bug'\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=repo_dir, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "initial buggy commit"], cwd=repo_dir, check=True)
    c1 = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_dir, text=True).strip()

    (repo_dir / "app.py").write_text("def value():\n    return 'fix'\n", encoding="utf-8")
    subprocess.run(["git", "commit", "-q", "-am", "future fix commit"], cwd=repo_dir, check=True)
    c2 = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_dir, text=True).strip()
    subprocess.run(["git", "tag", "v2-future"], cwd=repo_dir, check=True)
    subprocess.run(["git", "branch", "future-fix"], cwd=repo_dir, check=True)
    return repo_dir, c1, c2


def write_stub_pi_eval(path: Path, state_file: Path) -> None:
    stub = f"""#!/usr/bin/env python3
import argparse
import json
from pathlib import Path

parser = argparse.ArgumentParser()
sub = parser.add_subparsers(dest="cmd", required=True)
p = sub.add_parser("exec")
p.add_argument("--workspace", required=True)
p.add_argument("--prompt-file", required=True)
p.add_argument("--case-id", required=True)
p.add_argument("--provider")
p.add_argument("--model")
p.add_argument("--base-url")
p.add_argument("--agent-dir")
p.add_argument("--artifact-dir", required=True)
p.add_argument("--variant", default="candidate")
p.add_argument("--repetition", type=int, default=1)
p.add_argument("--tools")
p.add_argument("--feature", action="append", default=[])
p.add_argument("--system-prompt")
p.add_argument("--step-timeout")
p.add_argument("--max-turns")
p.add_argument("--no-workspace-snapshot", action="store_true")
p.add_argument("--native-plugin", action="append", default=[])
p.add_argument("--result-out", required=True)
args = parser.parse_args()

state_path = Path({str(state_file)!r})
state = json.loads(state_path.read_text()) if state_path.exists() else {{"calls": []}}
state["calls"].append(args.case_id)
count = sum(1 for item in state["calls"] if item == args.case_id)
state_path.write_text(json.dumps(state))

run_id = f"run-{{args.case_id.replace('/', '-')}}-{{count}}"
run_dir = Path(args.artifact_dir) / "runs" / run_id
run_dir.mkdir(parents=True, exist_ok=True)
ws = Path(args.workspace)

if args.case_id.endswith("inst-2") and count == 1:
    outcome = "errored"
    passed = False
    errors = ["transient 503 error"]
    exit_code = 1
elif args.case_id.endswith("inst-3"):
    (ws / "app.py").write_text("def value():\\n    return 'partial-fix'\\n")
    outcome = "timed_out"
    passed = False
    errors = ["eval step timed out"]
    exit_code = 1
else:
    (ws / "app.py").write_text("def value():\\n    return 'fixed'\\n")
    outcome = "completed"
    passed = True
    errors = []
    exit_code = 0

summary = {{
    "runId": run_id,
    "caseId": args.case_id,
    "variant": args.variant,
    "repetition": args.repetition,
    "provider": args.provider or "openai",
    "model": args.model or "gpt-5",
    "executionOutcome": outcome,
    "passed": passed,
    "maxTurnsReached": False,
    "durationMs": 120,
    "usage": {{
        "inputTokens": 100,
        "outputTokens": 25,
        "cacheReadTokens": 0,
        "cacheWriteTokens": 0,
        "totalTokens": 125,
        "estimatedCostUsd": 0.005,
        "toolCalls": 2,
    }},
    "errors": errors,
    "runDir": str(run_dir),
}}
Path(args.result_out).parent.mkdir(parents=True, exist_ok=True)
Path(args.result_out).write_text(json.dumps(summary))
raise SystemExit(exit_code)
"""
    path.write_text(stub, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


class SweBenchEvalTests(unittest.TestCase):
    def test_shallow_cache_and_materialize_prevents_future_history_leak(self) -> None:
        mod = load_module()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origins = root / "origins"
            cache_dir = root / "cache"
            _, c1, _c2 = create_fixture_repo(origins)

            mirror = mod.ensure_cached_commit(
                repo="demo/repo",
                base_commit=c1,
                cache_dir=cache_dir,
                repo_base_url=str(origins),
                offline=False,
            )
            ws = root / "ws"
            mod.materialize_workspace(mirror, c1, ws)

            head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ws, text=True).strip()
            log_lines = subprocess.check_output(["git", "log", "--all", "--oneline"], cwd=ws, text=True).strip().splitlines()
            tags = subprocess.check_output(["git", "tag", "-l"], cwd=ws, text=True).strip()
            remotes = subprocess.check_output(["git", "remote"], cwd=ws, text=True).strip()

            self.assertEqual(head, c1)
            self.assertEqual(len(log_lines), 1)
            self.assertEqual(tags, "")
            self.assertEqual(remotes, "")
            self.assertIn("'bug'", (ws / "app.py").read_text(encoding="utf-8"))

            # Offline cache hit succeeds even when origin base path no longer exists.
            mirror_offline = mod.ensure_cached_commit(
                repo="demo/repo",
                base_commit=c1,
                cache_dir=cache_dir,
                repo_base_url=str(root / "removed-origin"),
                offline=True,
            )
            self.assertEqual(mirror_offline, mirror)

    def test_extract_and_verify_patch_handles_modified_untracked_committed_and_excludes_junk(self) -> None:
        mod = load_module()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origins = root / "origins"
            cache_dir = root / "cache"
            _, c1, _ = create_fixture_repo(origins)
            mirror = mod.ensure_cached_commit("demo/repo", c1, cache_dir, str(origins), offline=False)
            ws = root / "ws"
            mod.materialize_workspace(mirror, c1, ws)

            # Agent edits tracked file AND commits it inside workspace.
            subprocess.run(["git", "config", "user.email", "agent@example.com"], cwd=ws, check=True)
            subprocess.run(["git", "config", "user.name", "Agent"], cwd=ws, check=True)
            (ws / "app.py").write_text("def value():\n    return 'committed-fix'\n", encoding="utf-8")
            subprocess.run(["git", "commit", "-q", "-am", "agent local commit"], cwd=ws, check=True)

            # Agent also adds a new source file plus junk artifacts (including nested venv/.tox/.eggs).
            (ws / "helper.py").write_text("HELPER = True\n", encoding="utf-8")
            (ws / "sub" / "venv").mkdir(parents=True)
            (ws / "sub" / "venv" / "committed_junk.py").write_text("x = 1\n", encoding="utf-8")
            subprocess.run(["git", "add", "sub/venv/committed_junk.py"], cwd=ws, check=True)
            subprocess.run(["git", "commit", "-q", "-m", "accidental nested venv commit"], cwd=ws, check=True)
            (ws / ".pi").mkdir()
            (ws / ".pi" / "settings.json").write_text("{}\n", encoding="utf-8")
            (ws / ".eval").mkdir()
            (ws / ".eval" / "tmp.log").write_text("log\n", encoding="utf-8")
            (ws / "pkg" / "__pycache__").mkdir(parents=True)
            (ws / "pkg" / "__pycache__" / "a.cpython-39.pyc").write_bytes(b"pyc")
            (ws / ".DS_Store").write_text("junk", encoding="utf-8")

            result = mod.extract_and_verify_patch(ws, c1)
            self.assertTrue(result.patch_sanity_passed, result.rationale)
            self.assertIn("app.py", result.model_patch)
            self.assertIn("committed-fix", result.model_patch)
            self.assertIn("helper.py", result.model_patch)
            for forbidden in (".pi/", ".eval/", "__pycache__", ".pyc", ".DS_Store", "sub/venv/"):
                self.assertNotIn(forbidden, result.model_patch)

    def test_extract_and_verify_patch_rejects_binary_diff_safely(self) -> None:
        mod = load_module()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origins = root / "origins"
            cache_dir = root / "cache"
            _, c1, _ = create_fixture_repo(origins)
            mirror = mod.ensure_cached_commit("demo/repo", c1, cache_dir, str(origins), offline=False)
            ws = root / "ws"
            mod.materialize_workspace(mirror, c1, ws)

            (ws / "blob.bin").write_bytes(b"\x00\x01\x02\xff\xfe")
            result = mod.extract_and_verify_patch(ws, c1)
            self.assertFalse(result.patch_sanity_passed)
            self.assertEqual(result.model_patch, "")
            self.assertIn("GIT binary patch", result.raw_diff)
            self.assertIn("binary", result.rationale.lower())

    def test_end_to_end_driver_with_stub_pi_eval_resume_and_retriable_errors(self) -> None:
        load_module()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origins = root / "origins"
            cache_dir = root / "cache"
            artifact_dir = root / "artifacts"
            _, c1, _ = create_fixture_repo(origins)

            dataset_path = root / "dataset.jsonl"
            rows = [
                {
                    "instance_id": "demo__repo-inst-1",
                    "repo": "demo/repo",
                    "base_commit": c1,
                    "problem_statement": "Fix issue 1",
                    "hints_text": "secret hint 1",
                },
                {
                    "instance_id": "demo__repo-inst-2",
                    "repo": "demo/repo",
                    "base_commit": c1,
                    "problem_statement": "Fix issue 2",
                    "hints_text": "",
                },
                {
                    "instance_id": "demo__repo-inst-3",
                    "repo": "demo/repo",
                    "base_commit": c1,
                    "problem_statement": "Fix issue 3",
                    "hints_text": "",
                },
            ]
            dataset_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

            state_file = root / "stub-state.json"
            stub_bin = root / "stub-pi-eval"
            write_stub_pi_eval(stub_bin, state_file)

            base_cmd = [
                sys.executable,
                str(SCRIPT_PATH),
                "--dataset-file",
                str(dataset_path),
                "--repo-base-url",
                str(origins),
                "--cache-dir",
                str(cache_dir),
                "--artifact-dir",
                str(artifact_dir),
                "--pi-eval-bin",
                str(stub_bin),
                "--provider",
                "openai",
                "--model",
                "gpt-5",
            ]

            first = subprocess.run(base_cmd, capture_output=True, text=True)
            self.assertEqual(first.returncode, 1, first.stdout + first.stderr)

            preds_path = artifact_dir / "predictions.jsonl"
            preds = [json.loads(line) for line in preds_path.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertEqual([p["instance_id"] for p in preds], ["demo__repo-inst-1", "demo__repo-inst-3"])
            self.assertTrue(all(p["model_name_or_path"] == "pi-rs/openai/gpt-5" for p in preds))
            self.assertTrue(all("app.py" in p["model_patch"] for p in preds))

            grades_path = artifact_dir / "patch-grades.jsonl"
            grades = [json.loads(line) for line in grades_path.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertEqual(len(grades), 2)
            self.assertEqual(grades[0]["caseId"], "swebench/demo__repo-inst-1")
            self.assertEqual(grades[0]["grader"], "patch_sanity")
            self.assertEqual(grades[0]["score"], 1.0)
            self.assertTrue((artifact_dir / "runs" / "run-swebench-demo__repo-inst-1-1" / "patch.diff").is_file())

            summary1 = json.loads((artifact_dir / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary1["errored"], 1)
            self.assertEqual(summary1["completed"], 1)
            self.assertEqual(summary1["timed_out"], 1)

            # Second run with --resume skips inst-1 & inst-3 and retries inst-2 cleanly.
            second = subprocess.run(base_cmd + ["--resume"], capture_output=True, text=True)
            self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
            preds2 = [json.loads(line) for line in preds_path.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertEqual(
                [p["instance_id"] for p in preds2],
                ["demo__repo-inst-1", "demo__repo-inst-3", "demo__repo-inst-2"],
            )
            summary2 = json.loads((artifact_dir / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary2["skipped_resumed"], 2)
            self.assertEqual(summary2["attempted"], 1)
            self.assertEqual(summary2["completed"], 1)

    def test_fail_fast_aborts_on_first_errored_task(self) -> None:
        load_module()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origins = root / "origins"
            cache_dir = root / "cache"
            artifact_dir = root / "artifacts"
            _, c1, _ = create_fixture_repo(origins)

            dataset_path = root / "dataset.jsonl"
            rows = [
                {
                    "instance_id": "demo__repo-inst-2",
                    "repo": "demo/repo",
                    "base_commit": c1,
                    "problem_statement": "Error first",
                },
                {
                    "instance_id": "demo__repo-inst-1",
                    "repo": "demo/repo",
                    "base_commit": c1,
                    "problem_statement": "Should not run",
                },
            ]
            dataset_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

            state_file = root / "stub-state.json"
            stub_bin = root / "stub-pi-eval"
            write_stub_pi_eval(stub_bin, state_file)

            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT_PATH),
                    "--dataset-file",
                    str(dataset_path),
                    "--repo-base-url",
                    str(origins),
                    "--cache-dir",
                    str(cache_dir),
                    "--artifact-dir",
                    str(artifact_dir),
                    "--pi-eval-bin",
                    str(stub_bin),
                    "--provider",
                    "openai",
                    "--model",
                    "gpt-5",
                    "--fail-fast",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 1)
            calls = json.loads(state_file.read_text(encoding="utf-8"))["calls"]
            self.assertEqual(calls, ["swebench/demo__repo-inst-2"])

    def test_dataset_validation_and_slicing(self) -> None:
        mod = load_module()
        with self.assertRaises(ValueError):
            mod.resolve_dataset_spec("verified", "dev")
        self.assertEqual(mod.resolve_dataset_spec("lite", None), ("princeton-nlp/SWE-bench_Lite", "dev"))
        self.assertEqual(mod.resolve_dataset_spec("verified", None), ("princeton-nlp/SWE-bench_Verified", "test"))

        rows = [
            {"instance_id": "a-1", "repo": "org/a", "base_commit": "1", "problem_statement": "P1", "hints_text": "H1"},
            {"instance_id": "a-2", "repo": "org/a", "base_commit": "2", "problem_statement": "P2", "hints_text": "H2"},
            {"instance_id": "b-1", "repo": "org/b", "base_commit": "3", "problem_statement": "P3", "hints_text": ""},
        ]
        filtered = mod.filter_instances(rows, repos=["org/a"], instances=[], offset=1, limit=1)
        self.assertEqual([r["instance_id"] for r in filtered], ["a-2"])

        prompt_no_hints = mod.build_prompt(rows[0], include_hints=False)
        self.assertIn("P1", prompt_no_hints)
        self.assertNotIn("H1", prompt_no_hints)

        prompt_with_hints = mod.build_prompt(rows[0], include_hints=True)
        self.assertIn("H1", prompt_with_hints)

    def test_resume_requires_explicit_artifact_dir(self) -> None:
        load_module()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dataset_path = root / "dataset.jsonl"
            dataset_path.write_text(
                json.dumps(
                    {
                        "instance_id": "demo__repo-1",
                        "repo": "demo/repo",
                        "base_commit": "0" * 40,
                        "problem_statement": "Fix bug",
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT_PATH),
                    "--dataset-file",
                    str(dataset_path),
                    "--provider",
                    "openai",
                    "--model",
                    "gpt-5",
                    "--resume",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("--artifact-dir", proc.stderr)

    def test_git_fetch_error_continues_batch_and_writes_summary(self) -> None:
        load_module()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origins = root / "origins"
            cache_dir = root / "cache"
            artifact_dir = root / "artifacts"
            _, c1, _ = create_fixture_repo(origins)

            dataset_path = root / "dataset.jsonl"
            rows = [
                {
                    "instance_id": "missing__repo-1",
                    "repo": "missing/repo",
                    "base_commit": "deadbeef" * 5,
                    "problem_statement": "Missing repo",
                },
                {
                    "instance_id": "demo__repo-inst-1",
                    "repo": "demo/repo",
                    "base_commit": c1,
                    "problem_statement": "Valid repo",
                },
            ]
            dataset_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

            state_file = root / "stub-state.json"
            stub_bin = root / "stub-pi-eval"
            write_stub_pi_eval(stub_bin, state_file)

            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT_PATH),
                    "--dataset-file",
                    str(dataset_path),
                    "--repo-base-url",
                    str(origins),
                    "--cache-dir",
                    str(cache_dir),
                    "--artifact-dir",
                    str(artifact_dir),
                    "--pi-eval-bin",
                    str(stub_bin),
                    "--provider",
                    "openai",
                    "--model",
                    "gpt-5",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 1)
            summary = json.loads((artifact_dir / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["errored"], 1)
            self.assertEqual(summary["completed"], 1)
            preds = [
                json.loads(line)
                for line in (artifact_dir / "predictions.jsonl").read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            self.assertEqual([p["instance_id"] for p in preds], ["demo__repo-inst-1"])


if __name__ == "__main__":
    unittest.main()
