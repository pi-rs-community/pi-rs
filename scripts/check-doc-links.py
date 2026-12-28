#!/usr/bin/env python3
"""Validates local Markdown links across docs/ and AGENTS.md, enforces modular
docs/architecture/README.md size (< 500 lines) and zero phantom codex/desktop refs,
and ensures the monolithic docs/architecture.md has been removed."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
CODE_FENCE_RE = re.compile(r"^\s*(```|~~~)")
PHANTOM_RE = re.compile(r"\b(codex-desktop|apps/pi-desktop|pi-desktop)\b", re.IGNORECASE)


def git_ignored_set(paths: list[Path]) -> set[Path]:
    if not paths:
        return set()
    rels = [str(p.relative_to(REPO_ROOT)) for p in paths]
    try:
        proc = subprocess.run(
            ["git", "check-ignore", "--stdin"],
            cwd=REPO_ROOT,
            input="\n".join(rels) + "\n",
            text=True,
            capture_output=True,
            check=False,
        )
    except OSError:
        return set()
    if proc.returncode not in (0, 1):
        return set()
    return {(REPO_ROOT / line.strip()).resolve() for line in proc.stdout.splitlines() if line.strip()}


def iter_markdown_files() -> list[Path]:
    files: list[Path] = []
    for rel in ("AGENTS.md", "README.md"):
        p = REPO_ROOT / rel
        if p.is_file():
            files.append(p)
    docs_root = REPO_ROOT / "docs"
    if docs_root.is_dir():
        candidates: list[Path] = []
        for p in sorted(docs_root.rglob("*.md")):
            # Skip archived legacy plans/specs & transient research snapshots
            rel_parts = p.relative_to(docs_root).parts
            if rel_parts and rel_parts[0] in ("archive", "superpowers", "research"):
                continue
            candidates.append(p)
        ignored = git_ignored_set(candidates)
        files.extend(p for p in candidates if p.resolve() not in ignored)
    return files


def strip_fenced_code(text: str) -> list[tuple[int, str]]:
    out: list[tuple[int, str]] = []
    in_fence = False
    for idx, line in enumerate(text.splitlines(), start=1):
        if CODE_FENCE_RE.match(line):
            in_fence = not in_fence
            continue
        if not in_fence:
            out.append((idx, line))
    return out


def check_links(path: Path) -> list[str]:
    errors: list[str] = []
    text = path.read_text(encoding="utf-8", errors="replace")
    for line_no, line in strip_fenced_code(text):
        # Remove inline code spans so example links inside backticks are ignored.
        cleaned = re.sub(r"`[^`]*`", "", line)
        for match in LINK_RE.finditer(cleaned):
            raw_target = match.group(1).strip()
            if not raw_target:
                continue
            # Strip optional title `"title"`
            target = raw_target.split()[0].strip("<>")
            if target.startswith(("http://", "https://", "mailto:", "tel:", "#", "gitnexus://")):
                continue
            file_part = target.split("#", 1)[0]
            if not file_part:
                continue
            resolved = (path.parent / file_part).resolve()
            if not resolved.exists():
                rel = path.relative_to(REPO_ROOT)
                errors.append(f"{rel}:{line_no}: broken link `{target}` -> {resolved}")
    return errors


def main() -> int:
    errors: list[str] = []

    monolith = REPO_ROOT / "docs" / "architecture.md"
    if monolith.exists():
        errors.append("docs/architecture.md still exists; expected modular docs/architecture/ directory")

    arch_readme = REPO_ROOT / "docs" / "architecture" / "README.md"
    if not arch_readme.is_file():
        errors.append("docs/architecture/README.md is missing")
    else:
        lines = arch_readme.read_text(encoding="utf-8").splitlines()
        if len(lines) >= 500:
            errors.append(f"docs/architecture/README.md has {len(lines)} lines; budget is < 500 lines")
        for idx, line in enumerate(lines, start=1):
            if PHANTOM_RE.search(line):
                errors.append(f"docs/architecture/README.md:{idx}: phantom reference `{line.strip()}`")

    for required in (
        "docs/architecture/engine.md",
        "docs/architecture/session.md",
        "docs/architecture/daemon-rpc.md",
        "docs/architecture/tui.md",
        "docs/architecture/plugins.md",
        "docs/adr/0001-pi-rs-2.0-platform-architecture.md",
    ):
        if not (REPO_ROOT / required).is_file():
            errors.append(f"missing required architecture doc: {required}")

    for md in iter_markdown_files():
        errors.extend(check_links(md))

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        print(f"\nFound {len(errors)} documentation error(s).", file=sys.stderr)
        return 1

    print(f"check-doc-links: OK ({len(iter_markdown_files())} files checked, 0 broken links)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
