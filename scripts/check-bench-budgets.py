#!/usr/bin/env python3
"""Validates pi.bench.v1 JSON benchmark reports against crates/pi-bench/budgets.json."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

DEFAULT_BUDGETS = Path(__file__).resolve().parent.parent / "crates" / "pi-bench" / "budgets.json"


def load_json(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def validate_budgets_schema(budgets: dict) -> list[str]:
    errors: list[str] = []
    if budgets.get("schema") != "pi.bench.budgets.v1":
        errors.append(f"unexpected budget schema: {budgets.get('schema')!r}")
    suites = budgets.get("suites")
    if not isinstance(suites, dict) or not suites:
        errors.append("budgets.suites must be a non-empty object")
        return errors
    for suite_name, cases in suites.items():
        if not isinstance(cases, dict) or not cases:
            errors.append(f"suite `{suite_name}` must map to a non-empty object of cases")
            continue
        for case_name, limits in cases.items():
            if not isinstance(limits, dict):
                errors.append(f"{suite_name}.{case_name} must be an object")
                continue
            for key in ("max_p95_ns", "max_alloc_count", "max_allocated_bytes", "max_peak_live_bytes"):
                if key in limits and (not isinstance(limits[key], int) or limits[key] <= 0):
                    errors.append(f"{suite_name}.{case_name}.{key} must be a positive integer")
    return errors


def check_report(report_path: Path, budgets: dict) -> list[str]:
    report = load_json(report_path)
    errors: list[str] = []
    if report.get("schema") != "pi.bench.v1":
        return [f"{report_path}: unexpected report schema {report.get('schema')!r}"]
    suite = report.get("suite")
    suite_budgets = budgets.get("suites", {}).get(suite)
    if not suite_budgets:
        return []
    cases_by_name = {case["name"]: case for case in report.get("cases", [])}
    for case_name, limits in suite_budgets.items():
        case = cases_by_name.get(case_name)
        if case is None:
            errors.append(f"{suite}: missing budgeted case `{case_name}` in {report_path.name}")
            continue
        p95_ns = case.get("stats", {}).get("p95_ns")
        if "max_p95_ns" in limits and p95_ns is not None and p95_ns > limits["max_p95_ns"]:
            errors.append(
                f"{suite}.{case_name}: p95_ns={p95_ns} exceeds budget max_p95_ns={limits['max_p95_ns']}"
            )
        allocs = case.get("allocations") or {}
        for budget_key, field in (
            ("max_alloc_count", "alloc_count"),
            ("max_allocated_bytes", "allocated_bytes"),
            ("max_peak_live_bytes", "peak_live_bytes"),
        ):
            if budget_key in limits and field in allocs and allocs[field] > limits[budget_key]:
                errors.append(
                    f"{suite}.{case_name}: {field}={allocs[field]} exceeds budget {budget_key}={limits[budget_key]}"
                )
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--budgets", type=Path, default=DEFAULT_BUDGETS)
    parser.add_argument("--reports-dir", type=Path, default=None)
    parser.add_argument("--check-schema", action="store_true")
    args = parser.parse_args()

    budgets = load_json(args.budgets)
    errors = validate_budgets_schema(budgets)
    if args.reports_dir is not None:
        if not args.reports_dir.is_dir():
            errors.append(f"reports directory does not exist: {args.reports_dir}")
        else:
            report_files = sorted(args.reports_dir.glob("*.json"))
            if not report_files:
                errors.append(f"no benchmark JSON reports found in {args.reports_dir}")
            for report_file in report_files:
                errors.extend(check_report(report_file, budgets))

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    mode = "schema + reports" if args.reports_dir else "schema"
    print(f"check-bench-budgets: OK ({mode})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
