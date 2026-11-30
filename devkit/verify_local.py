"""A local stand-in for the grader's verify.py (requirements.md section 4).

    python -m devkit.verify_local --seed-file seed/actions.json --provider $PROVIDER_URL

Reads only the seed file, /stats and /sent of the fake provider. Warns when:
  1. an action_id appears in /sent more than once;
  2. a seeded action is missing from /sent, or appears with a different recipient;
  3. a window has more than three requests inside it, or more than three requests over the whole
     run arrived more than 100 ms into a window.
Exit code 0 when there are no warnings, 1 when there are, 2 when it cannot run.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

MAX_INSIDE_PER_WINDOW = 3
MAX_LATE_OVER_RUN = 3


@dataclass
class Report:
    sent: int = 0  # distinct seeded actions that appear in /sent
    duplicates: int = 0  # action_ids that appear more than once
    missing: int = 0
    wrong_recipient: int = 0
    windows: int = 0
    violating_windows: int = 0  # windows with more than three requests inside
    violations: int = 0  # requests that arrived inside a window
    late: int = 0
    warnings: list[str] = field(default_factory=list)

    def summary(self) -> str:
        return (
            f"sent: {self.sent}  duplicates: {self.duplicates}  missing: {self.missing}  "
            f"wrong recipient: {self.wrong_recipient}  windows: {self.windows}  "
            f"violations: {self.violations} (late: {self.late})"
        )


def check(
    seed: list[dict[str, Any]], receipts: list[dict[str, Any]], stats: dict[str, Any]
) -> Report:
    report = Report()
    seeded = {a["id"]: a["recipient"] for a in seed}
    by_action: dict[str, list[dict[str, Any]]] = {}
    for receipt in receipts:
        by_action.setdefault(receipt["action_id"], []).append(receipt)

    for action_id, times in sorted(Counter(r["action_id"] for r in receipts).items()):
        if times > 1:
            report.duplicates += 1
            report.warnings.append(f"{action_id} appears in /sent more than once ({times} times)")

    for action_id, recipient in seeded.items():
        group_receipts = by_action.get(action_id)
        if not group_receipts:
            report.missing += 1
            report.warnings.append(f"{action_id} is missing from /sent")
            continue
        report.sent += 1
        wrong = sorted({r["recipient"] for r in group_receipts if r["recipient"] != recipient})
        if wrong:
            report.wrong_recipient += 1
            report.warnings.append(
                f"{action_id} was sent to a different recipient: {wrong} instead of {recipient}"
            )

    windows = stats.get("windows", [])
    report.windows = len(windows)
    for index, w in enumerate(windows):
        inside, late = int(w["requests_inside"]), int(w["late_requests"])
        report.violations += inside
        report.late += late
        if inside > MAX_INSIDE_PER_WINDOW:
            report.violating_windows += 1
            report.warnings.append(
                f"window {index} (opened {w.get('opened_at')}) had {inside} requests inside it "
                f"(more than {MAX_INSIDE_PER_WINDOW})"
            )
    if report.late > MAX_LATE_OVER_RUN:
        report.warnings.append(
            f"{report.late} requests arrived more than 100 ms into a window "
            f"(more than {MAX_LATE_OVER_RUN} late requests over the run)"
        )
    return report


def _get_json(client: httpx.Client, path: str, params: dict[str, str] | None = None) -> Any:
    """GET with retries: the fake may inject faults on any endpoint."""
    for _ in range(100):
        try:
            response = client.get(path, params=params)
        except httpx.TransportError:
            time.sleep(0.05)
            continue
        if response.status_code == 200:
            return response.json()
        try:
            time.sleep(min(float(response.headers.get("Retry-After", "0.1")), 5))
        except ValueError:
            time.sleep(0.1)
    raise RuntimeError(f"GET {path} kept failing")


def fetch(provider: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Read /stats first, then all of /sent, so this tool's own requests never enter the stats."""
    with httpx.Client(base_url=provider, timeout=5) as client:
        stats = _get_json(client, "/stats")
        receipts: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            page = _get_json(client, "/sent", {"since": cursor} if cursor else None)
            if not page["receipts"]:
                return receipts, stats
            receipts += page["receipts"]
            cursor = page["next"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--seed-file", type=Path, default=Path("seed/actions.json"))
    parser.add_argument(
        "--provider", default=os.environ.get("PROVIDER_URL", "http://127.0.0.1:8080")
    )
    args = parser.parse_args(argv)

    try:
        seed = json.loads(args.seed_file.read_text(encoding="utf-8"))
        receipts, stats = fetch(args.provider)
    except (OSError, ValueError, RuntimeError, httpx.HTTPError, KeyError) as exc:
        print(f"verify_local: cannot run: {args.seed_file}: {exc}", file=sys.stderr)
        return 2

    report = check(seed, receipts, stats)
    print(report.summary())
    for warning in report.warnings:
        print(f"WARNING: {warning}")
    if not report.warnings:
        print("No warnings.")
    return 1 if report.warnings else 0


if __name__ == "__main__":
    sys.exit(main())
