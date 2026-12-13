#!/usr/bin/env python3
"""Lightweight, zero-dependency SWE-bench Lite / Verified driver for pi-eval.

Uses Python 3.9+ standard library only (no pip/uv/datasets/Docker required):
1. Downloads and caches SWE-bench rows via Hugging Face Datasets Server JSON API
   (or reads an offline local --dataset-file).
2. Caches only the requested base commits in per-repo bare Git repositories and
   materializes a leak-free single-commit detached checkout per task.
3. Executes each task via `pi-eval exec` against the prepared workspace.
4. Extracts a clean unified diff against `base_commit`, verifies applicability
   with `git apply --check`, persists per-run `patch.diff`, and streams official
   SWE-bench `predictions*.jsonl` + `patch-grades.jsonl`.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Optional

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TOOLS = "read,write,edit,bash,grep,find,ls"
HF_PAGE_SIZE = 100

DATASET_MAP: dict[str, tuple[str, tuple[str, ...], str]] = {
    "lite": ("princeton-nlp/SWE-bench_Lite", ("dev", "test"), "dev"),
    "verified": ("princeton-nlp/SWE-bench_Verified", ("test",), "test"),
}

EXCLUDED_DIR_NAMES = frozenset(
    {
        ".pi",
        ".eval",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".venv",
        "venv",
        "node_modules",
        ".tox",
        ".eggs",
    }
)

GIT_DIFF_EXCLUDE_PATHSPECS = [
    ":(glob,exclude).pi/**",
    ":(glob,exclude)**/.pi/**",
    ":(glob,exclude).eval/**",
    ":(glob,exclude)**/.eval/**",
    ":(glob,exclude)__pycache__/**",
    ":(glob,exclude)**/__pycache__/**",
    ":(glob,exclude)**/*.pyc",
    ":(glob,exclude)**/*.pyo",
    ":(glob,exclude).pytest_cache/**",
    ":(glob,exclude)**/.pytest_cache/**",
    ":(glob,exclude).mypy_cache/**",
    ":(glob,exclude)**/.mypy_cache/**",
    ":(glob,exclude).ruff_cache/**",
    ":(glob,exclude)**/.ruff_cache/**",
    ":(glob,exclude)**/.DS_Store",
    ":(glob,exclude).venv/**",
    ":(glob,exclude)**/.venv/**",
    ":(glob,exclude)venv/**",
    ":(glob,exclude)**/venv/**",
    ":(glob,exclude)node_modules/**",
    ":(glob,exclude)**/node_modules/**",
    ":(glob,exclude).tox/**",
    ":(glob,exclude)**/.tox/**",
    ":(glob,exclude).eggs/**",
    ":(glob,exclude)**/.eggs/**",
    ":(glob,exclude)**/*.egg-info/**",
]


@dataclasses.dataclass
class PatchCheckResult:
    model_patch: str
    raw_diff: str
    patch_sanity_passed: bool
    rationale: str


def resolve_dataset_spec(dataset: str, split: Optional[str]) -> tuple[str, str]:
    key = dataset.strip().lower()
    if key not in DATASET_MAP:
        raise ValueError(f"unsupported dataset `{dataset}`; expected one of: lite, verified")
    hf_dataset, valid_splits, default_split = DATASET_MAP[key]
    resolved_split = split.strip().lower() if split else default_split
    if resolved_split not in valid_splits:
        raise ValueError(
            f"dataset `{key}` does not provide split `{resolved_split}`; valid splits: {', '.join(valid_splits)}"
        )
    return hf_dataset, resolved_split


def _validate_row(row: Any, source: str, index: int) -> dict[str, Any]:
    if not isinstance(row, dict):
        raise ValueError(f"invalid row at {source}:{index}: expected JSON object")
    for field in ("instance_id", "repo", "base_commit", "problem_statement"):
        value = row.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"missing or invalid `{field}` at {source}:{index}")
    return row


def _read_local_dataset(path: Path) -> list[dict[str, Any]]:
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    if text.startswith("["):
        parsed = json.loads(text)
        if not isinstance(parsed, list):
            raise ValueError(f"expected JSON array in {path}")
        return [_validate_row(item, str(path), i + 1) for i, item in enumerate(parsed)]
    rows: list[dict[str, Any]] = []
    for i, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        rows.append(_validate_row(json.loads(stripped), str(path), i))
    return rows


def _http_get_json(url: str, max_attempts: int = 4) -> dict[str, Any]:
    headers = {"Accept": "application/json", "User-Agent": "pi-rs-swebench-eval/1.0"}
    hf_token = os.environ.get("HF_TOKEN", "").strip()
    if hf_token:
        headers["Authorization"] = f"Bearer {hf_token}"

    last_error: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            last_error = err
            if err.code in (429, 500, 502, 503, 504) and attempt < max_attempts:
                time.sleep(min(2 ** (attempt - 1), 8))
                continue
            raise RuntimeError(f"HTTP {err.code} fetching {url}: {err.reason}") from err
        except (urllib.error.URLError, TimeoutError) as err:
            last_error = err
            if attempt < max_attempts:
                time.sleep(min(2 ** (attempt - 1), 8))
                continue
            raise RuntimeError(f"network error fetching {url}: {err}") from err
    raise RuntimeError(f"failed fetching {url}: {last_error}")


def load_dataset_rows(
    *,
    dataset: str,
    split: Optional[str],
    dataset_file: Optional[Path],
    cache_dir: Path,
    hf_base_url: str = "https://datasets-server.huggingface.co",
    offline: bool = False,
) -> tuple[list[dict[str, Any]], str, str]:
    if dataset_file is not None:
        if not dataset_file.is_file():
            raise FileNotFoundError(f"dataset file not found: {dataset_file}")
        rows = _read_local_dataset(dataset_file)
        resolved_split = split or ("dev" if dataset == "lite" else "test")
        return rows, dataset, resolved_split

    hf_dataset, resolved_split = resolve_dataset_spec(dataset, split)
    datasets_dir = cache_dir / "datasets"
    cache_path = datasets_dir / f"{dataset.lower()}_{resolved_split}.jsonl"
    if cache_path.is_file() and cache_path.stat().st_size > 0:
        return _read_local_dataset(cache_path), dataset.lower(), resolved_split

    if offline:
        raise RuntimeError(
            f"offline mode enabled and dataset cache is missing: {cache_path}"
        )

    print(f"[swebench] fetching {hf_dataset} ({resolved_split}) from {hf_base_url} ...")
    rows: list[dict[str, Any]] = []
    offset = 0
    total: Optional[int] = None
    while total is None or offset < total:
        query = urllib.parse.urlencode(
            {
                "dataset": hf_dataset,
                "config": "default",
                "split": resolved_split,
                "offset": offset,
                "length": HF_PAGE_SIZE,
            }
        )
        payload = _http_get_json(f"{hf_base_url.rstrip('/')}/rows?{query}")
        if total is None:
            total = int(payload.get("num_rows_total", 0))
        page_rows = payload.get("rows", [])
        if not page_rows:
            break
        for idx, item in enumerate(page_rows):
            row = item.get("row") if isinstance(item, dict) else None
            rows.append(_validate_row(row, f"{hf_dataset}:{resolved_split}", offset + idx + 1))
        offset += len(page_rows)

    datasets_dir.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=datasets_dir, prefix=f".{dataset}_{resolved_split}-", suffix=".jsonl")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, ensure_ascii=False) + "\n")
        os.replace(tmp_path, cache_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()

    return rows, dataset.lower(), resolved_split


def filter_instances(
    rows: list[dict[str, Any]],
    *,
    repos: list[str],
    instances: list[str],
    offset: int = 0,
    limit: Optional[int] = None,
) -> list[dict[str, Any]]:
    if offset < 0:
        raise ValueError("--offset must be >= 0")
    if limit is not None and limit <= 0:
        raise ValueError("--limit must be > 0")
    repo_set = {r.strip() for r in repos if r.strip()}
    instance_set = {i.strip() for i in instances if i.strip()}
    selected = [
        row
        for row in rows
        if (not repo_set or row["repo"] in repo_set)
        and (not instance_set or row["instance_id"] in instance_set)
    ]
    selected = selected[offset:]
    if limit is not None:
        selected = selected[:limit]
    return selected


def _run_git(args: list[str], *, cwd: Optional[Path] = None, input_bytes: Optional[bytes] = None) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd) if cwd is not None else None,
        env=env,
        input=input_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def _remote_url_for_repo(repo_base_url: str, repo: str) -> str:
    if "://" in repo_base_url:
        return f"{repo_base_url.rstrip('/')}/{repo}.git"
    base_path = Path(repo_base_url)
    for candidate in (base_path / repo, base_path / f"{repo}.git"):
        if candidate.exists():
            return f"file://{candidate.resolve()}"
    return f"file://{(base_path / repo).resolve()}"


def ensure_cached_commit(
    repo: str,
    base_commit: str,
    cache_dir: Path,
    repo_base_url: str = "https://github.com",
    *,
    offline: bool = False,
) -> Path:
    repos_dir = cache_dir / "repos"
    repos_dir.mkdir(parents=True, exist_ok=True)
    slug = repo.replace("/", "__")
    mirror = repos_dir / f"{slug}.git"

    if not mirror.exists():
        tmp_dir = Path(tempfile.mkdtemp(dir=repos_dir, prefix=f".tmp-{slug}-"))
        try:
            init = _run_git(["init", "-q", "--bare", str(tmp_dir)])
            if init.returncode != 0:
                raise RuntimeError(f"git init --bare failed for {repo}: {init.stderr.decode('utf-8', 'replace').strip()}")
            try:
                os.replace(tmp_dir, mirror)
            except OSError:
                if not mirror.exists():
                    raise
        finally:
            if tmp_dir.exists():
                shutil.rmtree(tmp_dir, ignore_errors=True)

    ref_name = f"refs/swebench/{base_commit}"
    verify = _run_git(["--git-dir", str(mirror), "rev-parse", "--verify", "--quiet", f"{ref_name}^{{commit}}"])
    if verify.returncode == 0 and verify.stdout.decode("utf-8", "replace").strip() == base_commit:
        return mirror

    if offline:
        raise RuntimeError(
            f"offline mode enabled and commit {base_commit} for {repo} is not cached in {mirror}"
        )

    remote_url = _remote_url_for_repo(repo_base_url, repo)
    fetch = _run_git(
        ["--git-dir", str(mirror), "fetch", "-q", "--no-tags", "--depth", "1", remote_url, base_commit]
    )
    if fetch.returncode != 0:
        raise RuntimeError(
            f"git fetch {repo}@{base_commit} failed from {remote_url}: "
            f"{fetch.stderr.decode('utf-8', 'replace').strip()}"
        )
    resolved = _run_git(["--git-dir", str(mirror), "rev-parse", "FETCH_HEAD"])
    actual_sha = resolved.stdout.decode("utf-8", "replace").strip()
    if resolved.returncode != 0 or actual_sha != base_commit:
        raise RuntimeError(
            f"fetched commit mismatch for {repo}: expected {base_commit}, got {actual_sha}"
        )
    pin = _run_git(["--git-dir", str(mirror), "update-ref", ref_name, "FETCH_HEAD"])
    if pin.returncode != 0:
        raise RuntimeError(
            f"git update-ref failed for {repo}@{base_commit}: {pin.stderr.decode('utf-8', 'replace').strip()}"
        )
    return mirror


def materialize_workspace(mirror: Path, base_commit: str, workspace: Path) -> None:
    workspace.mkdir(parents=True, exist_ok=True)
    ref_name = f"refs/swebench/{base_commit}"
    mirror_url = f"file://{mirror.resolve()}"
    for cmd in (
        ["init", "-q"],
        ["fetch", "-q", "--no-tags", "--depth", "1", mirror_url, ref_name],
        ["checkout", "-q", "--detach", "FETCH_HEAD"],
    ):
        proc = _run_git(cmd, cwd=workspace)
        if proc.returncode != 0:
            raise RuntimeError(
                f"git {' '.join(cmd)} failed in {workspace}: {proc.stderr.decode('utf-8', 'replace').strip()}"
            )


def build_prompt(row: dict[str, Any], *, include_hints: bool = False) -> str:
    sections = [
        f"You are resolving a real software engineering issue in repository `{row['repo']}`.",
        "The repository is checked out in your current working directory at the exact issue base commit.",
        "Note: this is a lightweight local checkout without a pre-built container test suite; "
        "read the relevant source code carefully, make minimal, targeted edits directly in the workspace, "
        "and run lightweight local checks only when feasible. Do not leave scratch files, `.pi/`, or `.eval/` artifacts behind.",
        "",
        "## Issue Description",
        row["problem_statement"].strip(),
    ]
    hints = (row.get("hints_text") or "").strip()
    if include_hints and hints:
        sections.extend(["", "## Hints", hints])
    return "\n".join(sections) + "\n"


def _is_excluded_path(relative_path: str) -> bool:
    parts = Path(relative_path).parts
    for part in parts:
        if part in EXCLUDED_DIR_NAMES or part.endswith(".egg-info"):
            return True
    name = parts[-1] if parts else relative_path
    if name == ".DS_Store" or name.endswith((".pyc", ".pyo")):
        return True
    return False


def _contains_binary_diff(diff_text: str) -> bool:
    return (
        diff_text.startswith("GIT binary patch\n")
        or "\nGIT binary patch\n" in diff_text
        or "\nBinary files " in diff_text
    )


def extract_and_verify_patch(workspace: Path, base_commit: str) -> PatchCheckResult:
    untracked = _run_git(["ls-files", "--others", "--exclude-standard", "-z"], cwd=workspace)
    if untracked.returncode != 0:
        return PatchCheckResult(
            model_patch="",
            raw_diff="",
            patch_sanity_passed=False,
            rationale=f"git ls-files failed: {untracked.stderr.decode('utf-8', 'replace').strip()}",
        )

    eligible_untracked = [
        rel
        for rel in untracked.stdout.decode("utf-8", "surrogateescape").split("\0")
        if rel and not _is_excluded_path(rel)
    ]
    if eligible_untracked:
        payload = ("\0".join(eligible_untracked) + "\0").encode("utf-8", "surrogateescape")
        stage = _run_git(
            ["add", "-N", "--pathspec-from-file=-", "--pathspec-file-nul"],
            cwd=workspace,
            input_bytes=payload,
        )
        if stage.returncode != 0:
            return PatchCheckResult(
                model_patch="",
                raw_diff="",
                patch_sanity_passed=False,
                rationale=f"git add -N failed: {stage.stderr.decode('utf-8', 'replace').strip()}",
            )

    diff_proc = _run_git(
        ["diff", "--binary", base_commit, "--", ".", *GIT_DIFF_EXCLUDE_PATHSPECS],
        cwd=workspace,
    )
    if diff_proc.returncode != 0:
        return PatchCheckResult(
            model_patch="",
            raw_diff="",
            patch_sanity_passed=False,
            rationale=f"git diff failed: {diff_proc.stderr.decode('utf-8', 'replace').strip()}",
        )

    raw_diff = diff_proc.stdout.decode("utf-8", "replace")
    if not raw_diff.strip():
        return PatchCheckResult(
            model_patch="",
            raw_diff="",
            patch_sanity_passed=False,
            rationale="empty patch",
        )
    if _contains_binary_diff(raw_diff):
        return PatchCheckResult(
            model_patch="",
            raw_diff=raw_diff,
            patch_sanity_passed=False,
            rationale="diff contains binary patch data",
        )

    # Reset disposable workspace back to pristine base_commit and verify applicability.
    reset = _run_git(["checkout", "-q", "--detach", "--force", base_commit], cwd=workspace)
    clean = _run_git(["clean", "-q", "-fdx"], cwd=workspace)
    if reset.returncode != 0 or clean.returncode != 0:
        return PatchCheckResult(
            model_patch="",
            raw_diff=raw_diff,
            patch_sanity_passed=False,
            rationale="failed resetting workspace for git apply --check",
        )

    apply_check = _run_git(
        ["apply", "--check", "-"],
        cwd=workspace,
        input_bytes=raw_diff.encode("utf-8"),
    )
    if apply_check.returncode != 0:
        err = apply_check.stderr.decode("utf-8", "replace").strip()
        return PatchCheckResult(
            model_patch="",
            raw_diff=raw_diff,
            patch_sanity_passed=False,
            rationale=f"git apply --check failed: {err}",
        )

    return PatchCheckResult(
        model_patch=raw_diff,
        raw_diff=raw_diff,
        patch_sanity_passed=True,
        rationale="non-empty unified diff applies cleanly to base_commit",
    )


def prediction_filename(variant: str, repetition: int) -> str:
    if variant == "candidate" and repetition == 1:
        return "predictions.jsonl"
    if repetition == 1:
        return f"predictions-{variant}.jsonl"
    return f"predictions-{variant}-rep{repetition}.jsonl"


def _load_resumed_ids(predictions_path: Path) -> set[str]:
    if not predictions_path.is_file():
        return set()
    seen: set[str] = set()
    for line in predictions_path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        item = json.loads(stripped)
        if isinstance(item, dict) and isinstance(item.get("instance_id"), str):
            seen.add(item["instance_id"])
    return seen


def _resolve_pi_eval_bin(explicit: Optional[Path], release: bool) -> Path:
    if explicit is not None:
        if not explicit.is_file():
            raise FileNotFoundError(f"pi-eval binary not found: {explicit}")
        return explicit.resolve()
    cmd = ["cargo", "build", "--bin", "pi-eval"]
    if release:
        cmd.append("--release")
    print(f"[swebench] building pi-eval binary: {' '.join(cmd)}")
    proc = subprocess.run(cmd, cwd=str(REPO_ROOT), check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build --bin pi-eval failed with exit code {proc.returncode}")
    profile = "release" if release else "debug"
    suffix = ".exe" if os.name == "nt" else ""
    binary = REPO_ROOT / "target" / profile / f"pi-eval{suffix}"
    if not binary.is_file():
        raise FileNotFoundError(f"built pi-eval binary not found at {binary}")
    return binary


def _default_cache_dir() -> Path:
    env_dir = os.environ.get("PI_SWEBENCH_CACHE_DIR", "").strip()
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".cache" / "pi-eval" / "swebench"


def _append_jsonl(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        handle.flush()


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run lightweight Docker-free SWE-bench evaluations via pi-eval exec."
    )
    parser.add_argument("--dataset", default="lite", choices=["lite", "verified"])
    parser.add_argument("--split", default=None, choices=["dev", "test"])
    parser.add_argument("--dataset-file", type=Path, default=None)
    parser.add_argument("--instance", dest="instances", action="append", default=[])
    parser.add_argument("--repo", dest="repos", action="append", default=[])
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--provider", default=None)
    parser.add_argument("--model", default=None)
    parser.add_argument("--base-url", default=None)
    parser.add_argument("--agent-dir", type=Path, default=None)
    parser.add_argument("--artifact-dir", type=Path, default=None)
    parser.add_argument("--cache-dir", type=Path, default=None)
    parser.add_argument("--variant", default="candidate")
    parser.add_argument("--repetition", type=int, default=1)
    parser.add_argument("--model-name-or-path", default=None)
    parser.add_argument("--tools", default=DEFAULT_TOOLS)
    parser.add_argument("--feature", dest="features", action="append", default=[])
    parser.add_argument("--system-prompt", default="default", choices=["default", "without-pi-docs"])
    parser.add_argument("--step-timeout", type=int, default=600)
    parser.add_argument("--max-turns", type=int, default=40)
    parser.add_argument("--include-hints", action="store_true")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--repo-base-url", default="https://github.com")
    parser.add_argument("--hf-base-url", default="https://datasets-server.huggingface.co")
    parser.add_argument("--pi-eval-bin", type=Path, default=None)
    parser.add_argument("--release", action="store_true")
    parser.add_argument("--fail-fast", action="store_true")
    parser.add_argument("--native-plugin", dest="native_plugins", action="append", default=[])
    return parser.parse_args(argv)


def run_swebench(args: argparse.Namespace) -> int:
    if args.repetition <= 0:
        raise ValueError("--repetition must be > 0")
    if args.step_timeout <= 0:
        raise ValueError("--step-timeout must be > 0")
    if args.max_turns < 0:
        raise ValueError("--max-turns must be >= 0")
    if args.resume and args.artifact_dir is None:
        raise ValueError("--resume requires an explicit --artifact-dir")

    provider = (args.provider or os.environ.get("PI_PROVIDER") or "").strip()
    model = (args.model or os.environ.get("PI_MODEL") or "").strip()
    if not provider:
        raise ValueError("select --provider or set PI_PROVIDER")
    if not model:
        raise ValueError("select --model or set PI_MODEL")

    cache_dir = (args.cache_dir or _default_cache_dir()).expanduser()
    rows, dataset_key, resolved_split = load_dataset_rows(
        dataset=args.dataset,
        split=args.split,
        dataset_file=args.dataset_file,
        cache_dir=cache_dir,
        hf_base_url=args.hf_base_url,
        offline=args.offline,
    )
    selected = filter_instances(
        rows,
        repos=args.repos,
        instances=args.instances,
        offset=args.offset,
        limit=args.limit,
    )
    if not selected:
        raise RuntimeError("no SWE-bench instances matched the requested filters")

    artifact_dir = args.artifact_dir or (
        Path(".eval") / f"swebench-{dataset_key}-{resolved_split}-{int(time.time())}"
    )
    artifact_dir.mkdir(parents=True, exist_ok=True)
    predictions_path = artifact_dir / prediction_filename(args.variant, args.repetition)
    grades_path = artifact_dir / "patch-grades.jsonl"
    resumed_ids = _load_resumed_ids(predictions_path) if args.resume else set()

    model_name_or_path = args.model_name_or_path
    if not model_name_or_path:
        base_label = f"pi-rs/{provider}/{model}"
        model_name_or_path = (
            base_label if args.variant == "candidate" else f"{base_label}@{args.variant}"
        )

    pi_eval_bin = _resolve_pi_eval_bin(args.pi_eval_bin, args.release)

    stats: dict[str, Any] = {
        "dataset": dataset_key,
        "split": resolved_split,
        "variant": args.variant,
        "repetition": args.repetition,
        "provider": provider,
        "model": model,
        "model_name_or_path": model_name_or_path,
        "selected": len(selected),
        "attempted": 0,
        "skipped_resumed": 0,
        "completed": 0,
        "timed_out": 0,
        "errored": 0,
        "fatal_exec_errors": 0,
        "max_turns_reached": 0,
        "non_empty_patches": 0,
        "patch_sanity_passed": 0,
        "total_tokens": 0,
        "total_duration_ms": 0,
        "estimated_cost_usd": 0.0,
        "predictions_path": str(predictions_path),
        "patch_grades_path": str(grades_path),
    }

    print(
        f"[swebench] dataset={dataset_key} split={resolved_split} selected={len(selected)} "
        f"variant={args.variant} artifacts={artifact_dir}"
    )

    for index, row in enumerate(selected, start=1):
        instance_id = row["instance_id"]
        repo = row["repo"]
        base_commit = row["base_commit"]
        if instance_id in resumed_ids:
            stats["skipped_resumed"] += 1
            print(f"[swebench] ({index}/{len(selected)}) skip (resumed): {instance_id}")
            continue

        stats["attempted"] += 1
        print(f"[swebench] ({index}/{len(selected)}) running {instance_id} ({repo}@{base_commit[:10]})")

        scratch_dir = Path(tempfile.mkdtemp(prefix="pi-swebench-ws-"))
        ws_dir = scratch_dir / "workspace"
        prompt_file = scratch_dir / "prompt.txt"
        result_out = scratch_dir / "result.json"
        try:
            try:
                mirror = ensure_cached_commit(
                    repo=repo,
                    base_commit=base_commit,
                    cache_dir=cache_dir,
                    repo_base_url=args.repo_base_url,
                    offline=args.offline,
                )
                materialize_workspace(mirror, base_commit, ws_dir)
            except Exception as prep_error:
                stats["errored"] += 1
                print(
                    f"[swebench] ERROR {instance_id}: workspace setup failed (retriable with --resume): {prep_error}",
                    file=sys.stderr,
                )
                if args.fail_fast:
                    break
                continue
            prompt_file.write_text(
                build_prompt(row, include_hints=args.include_hints),
                encoding="utf-8",
            )

            case_id = f"swebench/{instance_id}"
            cmd = [
                str(pi_eval_bin),
                "exec",
                "--workspace",
                str(ws_dir),
                "--prompt-file",
                str(prompt_file),
                "--case-id",
                case_id,
                "--provider",
                provider,
                "--model",
                model,
                "--artifact-dir",
                str(artifact_dir),
                "--variant",
                args.variant,
                "--repetition",
                str(args.repetition),
                "--tools",
                args.tools,
                "--system-prompt",
                args.system_prompt,
                "--step-timeout",
                str(args.step_timeout),
                "--max-turns",
                str(args.max_turns),
                "--no-workspace-snapshot",
                "--result-out",
                str(result_out),
            ]
            if args.base_url:
                cmd.extend(["--base-url", args.base_url])
            if args.agent_dir:
                cmd.extend(["--agent-dir", str(args.agent_dir)])
            for feat in args.features:
                cmd.extend(["--feature", feat])
            for plugin in args.native_plugins:
                cmd.extend(["--native-plugin", str(plugin)])

            exec_proc = subprocess.run(cmd, check=False)
            if not result_out.is_file():
                stats["fatal_exec_errors"] += 1
                print(
                    f"[swebench] ERROR {instance_id}: pi-eval exec exited {exec_proc.returncode} without writing --result-out",
                    file=sys.stderr,
                )
                if args.fail_fast:
                    break
                continue

            exec_summary = json.loads(result_out.read_text(encoding="utf-8"))
            outcome = exec_summary.get("executionOutcome", "errored")
            run_dir_raw = exec_summary.get("runDir")
            usage = exec_summary.get("usage") or {}
            stats["total_tokens"] += int(usage.get("totalTokens") or 0)
            stats["total_duration_ms"] += int(exec_summary.get("durationMs") or 0)
            if usage.get("estimatedCostUsd") is not None:
                stats["estimated_cost_usd"] += float(usage["estimatedCostUsd"])
            if exec_summary.get("maxTurnsReached"):
                stats["max_turns_reached"] += 1

            patch = extract_and_verify_patch(ws_dir, base_commit)
            if run_dir_raw:
                run_dir = Path(run_dir_raw)
                if run_dir.is_dir():
                    (run_dir / "patch.diff").write_text(patch.raw_diff, encoding="utf-8")

            if outcome in ("completed", "timed_out"):
                if outcome == "completed":
                    stats["completed"] += 1
                else:
                    stats["timed_out"] += 1
                if patch.model_patch.strip():
                    stats["non_empty_patches"] += 1
                if patch.patch_sanity_passed:
                    stats["patch_sanity_passed"] += 1
                elif patch.raw_diff.strip():
                    print(
                        f"[swebench] WARN {instance_id}: patch failed local sanity check ({patch.rationale}); writing empty model_patch",
                        file=sys.stderr,
                    )

                _append_jsonl(
                    predictions_path,
                    {
                        "instance_id": instance_id,
                        "model_name_or_path": model_name_or_path,
                        "model_patch": patch.model_patch,
                    },
                )
                _append_jsonl(
                    grades_path,
                    {
                        "caseId": case_id,
                        "variant": args.variant,
                        "repetition": args.repetition,
                        "grader": "patch_sanity",
                        "score": 1.0 if patch.patch_sanity_passed else 0.0,
                        "passed": patch.patch_sanity_passed,
                        "required": True,
                        "rationale": patch.rationale,
                    },
                )
                print(
                    f"[swebench] done {instance_id}: outcome={outcome} "
                    f"patch_sanity={patch.patch_sanity_passed} tokens={usage.get('totalTokens', 0)}"
                )
            else:
                stats["errored"] += 1
                print(
                    f"[swebench] ERROR {instance_id}: outcome={outcome} (retriable with --resume) "
                    f"errors={exec_summary.get('errors')}",
                    file=sys.stderr,
                )
                if args.fail_fast:
                    break
        finally:
            shutil.rmtree(scratch_dir, ignore_errors=True)

    summary_path = artifact_dir / "summary.json"
    summary_path.write_text(json.dumps(stats, indent=2) + "\n", encoding="utf-8")

    terminal = stats["completed"] + stats["timed_out"]
    sb_dataset_arg = "swe-bench_verified" if dataset_key == "verified" else "swe-bench_lite"
    print("")
    print("=== SWE-bench Local Run Summary ===")
    print(f"  Dataset / Split      : {dataset_key} / {resolved_split}")
    print(f"  Selected / Attempted : {stats['selected']} / {stats['attempted']} (resumed skip: {stats['skipped_resumed']})")
    print(f"  Outcomes             : completed={stats['completed']}, timed_out={stats['timed_out']}, errored={stats['errored']}, fatal={stats['fatal_exec_errors']}, max_turns={stats['max_turns_reached']}")
    print(f"  Local Patch Sanity   : {stats['patch_sanity_passed']}/{terminal} non-empty & clean `git apply --check` (NOT official unit-test resolution)")
    print(f"  Predictions JSONL    : {predictions_path}")
    print(f"  Patch Grades JSONL   : {grades_path}")
    print("")
    print("Next step — official SWE-bench test-suite grading (cloud, no local Docker):")
    print(
        f"  sb-cli submit {sb_dataset_arg} {resolved_split} "
        f"--predictions_path {predictions_path} --run_id {artifact_dir.name}"
    )
    if stats["errored"] > 0 or stats["fatal_exec_errors"] > 0:
        print(
            f"Note: {stats['errored'] + stats['fatal_exec_errors']} task(s) errored and were omitted from predictions; "
            f"re-run with `--artifact-dir {artifact_dir} --resume` to retry them."
        )
        return 1
    return 0


def main(argv: Optional[list[str]] = None) -> int:
    try:
        args = parse_args(sys.argv[1:] if argv is None else argv)
        return run_swebench(args)
    except Exception as error:
        print(f"swebench-eval: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
