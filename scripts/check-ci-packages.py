#!/usr/bin/env python3
"""Validates that Cargo package selector flags in .github/workflows and scripts
reference existing workspace members declared in Cargo.toml, without invoking
cargo or rustup."""

from __future__ import annotations

import re
import sys
from pathlib import Path

try:
    import tomllib  # type: ignore[import-not-found]
except ModuleNotFoundError:  # Python < 3.11 fallback
    tomllib = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parent.parent
SCAN_ROOTS = (".github/workflows", "scripts")
NON_CARGO_PREFIX_RE = re.compile(r"\b(?:mkdir|node)\s+$")
PACKAGE_SELECTOR_RE = re.compile(r"(?:--package|(?:^|(?<=\s))-p)\s+([A-Za-z0-9_-]+)")


def _strip_toml_comments(text: str) -> str:
    lines: list[str] = []
    for line in text.splitlines():
        quote: str | None = None
        escaped = False
        for idx, ch in enumerate(line):
            if escaped:
                escaped = False
                continue
            if ch == "\\" and quote == '"':
                escaped = True
                continue
            if ch in ('"', "'"):
                if quote is None:
                    quote = ch
                elif quote == ch:
                    quote = None
            elif ch == "#" and quote is None:
                line = line[:idx]
                break
        lines.append(line)
    return "\n".join(lines)


def _parse_package_name(manifest: Path) -> str | None:
    raw = manifest.read_text(encoding="utf-8")
    if tomllib is not None:
        data = tomllib.loads(raw)
        pkg = data.get("package")
        if isinstance(pkg, dict) and isinstance(pkg.get("name"), str):
            return pkg["name"]
        return None

    section = ""
    for line in _strip_toml_comments(raw).splitlines():
        stripped = line.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            section = stripped[1:-1].strip()
            continue
        if section == "package":
            match = re.match(r'^name\s*=\s*["\']([^"\']+)["\']\s*$', stripped)
            if match:
                return match.group(1)
    return None


def load_workspace_packages(repo_root: Path) -> set[str]:
    root_manifest = repo_root / "Cargo.toml"
    raw = root_manifest.read_text(encoding="utf-8")
    packages: set[str] = set()

    root_pkg = _parse_package_name(root_manifest)
    if root_pkg:
        packages.add(root_pkg)

    if tomllib is not None:
        ws = tomllib.loads(raw).get("workspace", {})
        members: list[str] = list(ws.get("members", [])) if isinstance(ws, dict) else []
        exclude_list: list[str] = list(ws.get("exclude", [])) if isinstance(ws, dict) else []
    else:
        cleaned = _strip_toml_comments(raw)
        ws_match = re.search(r"(?ms)^\[workspace\]\s*(.*?)(?=^\[|\Z)", cleaned)
        ws_body = ws_match.group(1) if ws_match else ""
        members_match = re.search(r"(?s)\bmembers\s*=\s*\[(.*?)\]", ws_body)
        excludes_match = re.search(r"(?s)\bexclude\s*=\s*\[(.*?)\]", ws_body)
        members = re.findall(r'["\']([^"\']+)["\']', members_match.group(1)) if members_match else []
        exclude_list = (
            re.findall(r'["\']([^"\']+)["\']', excludes_match.group(1)) if excludes_match else []
        )

    excludes = {(repo_root / entry).resolve() for entry in exclude_list}
    for pattern in members:
        if any(ch in pattern for ch in "*?["):
            member_dirs = sorted(repo_root.glob(pattern))
        else:
            member_dirs = [repo_root / pattern]
        for member_dir in member_dirs:
            if member_dir.resolve() in excludes:
                continue
            manifest = member_dir / "Cargo.toml"
            if manifest.is_file():
                pkg_name = _parse_package_name(manifest)
                if pkg_name:
                    packages.add(pkg_name)
    return packages


def iter_target_files(repo_root: Path) -> list[Path]:
    files: list[Path] = []
    for rel_root in SCAN_ROOTS:
        root = repo_root / rel_root
        if not root.is_dir():
            continue
        for path in sorted(root.rglob("*")):
            if not path.is_file():
                continue
            if "__pycache__" in path.parts or path.suffix in (".pyc", ".pyo"):
                continue
            files.append(path)
    return files


def main() -> int:
    packages = load_workspace_packages(REPO_ROOT)
    if not packages:
        print("ERROR: no workspace packages discovered in Cargo.toml", file=sys.stderr)
        return 1

    files = iter_target_files(REPO_ROOT)
    errors: list[str] = []
    for path in files:
        rel = path.relative_to(REPO_ROOT)
        text = path.read_text(encoding="utf-8", errors="replace")
        for line_no, line in enumerate(text.splitlines(), start=1):
            for match in PACKAGE_SELECTOR_RE.finditer(line):
                prefix = line[: match.start()]
                if NON_CARGO_PREFIX_RE.search(prefix):
                    continue
                target = match.group(1)
                if target.startswith("$"):
                    continue
                if target not in packages:
                    errors.append(f"{rel}:{line_no}: unknown workspace package `{target}`")

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        print(f"\nFound {len(errors)} stale workspace package target(s).", file=sys.stderr)
        return 1

    print(
        f"check-ci-packages: OK ({len(packages)} workspace packages verified across {len(files)} files)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
