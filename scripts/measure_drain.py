"""Measure one drain: N actions, K workers, the fake provider with faults, a throwaway database.

    python scripts/measure_drain.py --actions 500 --seed 7 [--workers 3] [--timeout 400]
        [--worker-env KEY=VALUE ...] [--fault-env KEY=VALUE ...] [--json-out FILE]

Prints one JSON object: drain time (first claim to last terminal transition, from the database),
provider requests per endpoint and rate-limit windows (from the fake's /stats), reconciliation
passes (from the workers' logs), the final status counts and the `verify_local` result. A
development tool for tuning; the graded run is reproduced by Backend QA's harness, not by this.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from devkit import verify_local  # noqa: E402
from scripts import generate_actions as gen  # noqa: E402

DEV_DATABASE_URL = "postgresql://dispatch:dispatch@127.0.0.1:5432/dispatch"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def parse_pairs(pairs: list[str]) -> dict[str, str]:
    return dict(pair.split("=", 1) for pair in pairs)


def run(args: argparse.Namespace) -> dict[str, Any]:
    admin_url = os.environ.get("DATABASE_URL", DEV_DATABASE_URL)
    db_name = f"measure_{uuid.uuid4().hex[:12]}"
    db_url = make_conninfo(admin_url, dbname=db_name)
    port = free_port()
    provider_url = f"http://127.0.0.1:{port}"
    work = Path(tempfile.mkdtemp(prefix="measure-drain-"))
    seed_file = work / "actions.json"
    entries = gen.generate(args.actions, 42)
    seed_file.write_text(gen.render(entries))

    base_env = {k: v for k, v in os.environ.items() if k not in ("MAKELEVEL", "MAKEFLAGS")}
    fake_env = {
        **base_env,
        "PORT": str(port),
        "FAULT_SEED": str(args.seed),
        **parse_pairs(args.fault_env),
    }
    worker_env = {
        **base_env,
        "DATABASE_URL": db_url,
        "PROVIDER_URL": provider_url,
        "SEED_FILE": str(seed_file),
        **parse_pairs(args.worker_env),
    }

    with psycopg.connect(admin_url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))
    procs: list[subprocess.Popen[bytes]] = []
    try:
        fake = subprocess.Popen(
            [sys.executable, "-m", "devkit.fake_provider"],
            cwd=ROOT,
            env=fake_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        procs.append(fake)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                httpx.get(f"{provider_url}/stats", timeout=1)
                break
            except httpx.TransportError:
                time.sleep(0.1)
        subprocess.run(
            [sys.executable, "-m", "dispatcher.seed"],
            cwd=ROOT,
            env=worker_env,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        logs = [work / f"w-{n}.log" for n in range(1, args.workers + 1)]
        workers = []
        for n, log in enumerate(logs, start=1):
            with log.open("wb") as out:
                workers.append(
                    subprocess.Popen(
                        [sys.executable, "-m", "dispatcher.worker"],
                        cwd=ROOT,
                        env={**worker_env, "WORKER_ID": f"w-{n}"},
                        stdout=out,
                        stderr=subprocess.STDOUT,
                        start_new_session=True,
                    )
                )
        procs.extend(workers)

        started = time.monotonic()
        with psycopg.connect(db_url, autocommit=True) as conn:
            while time.monotonic() - started < args.timeout:
                row = conn.execute(
                    "SELECT count(*) FROM actions WHERE status IN ('SENT', 'FAILED')"
                ).fetchone()
                if row and row[0] == args.actions:
                    break
                time.sleep(0.5)
            counts = dict(
                conn.execute("SELECT status, count(*) FROM actions GROUP BY 1").fetchall()
            )
            span = conn.execute(
                "SELECT extract(epoch FROM "
                "max(created_at) FILTER (WHERE to_status IN ('SENT', 'FAILED')) "
                "- min(created_at) FILTER (WHERE transition = 'T1')) FROM action_history"
            ).fetchone()
            transitions = dict(
                conn.execute(
                    "SELECT transition, count(*) FROM action_history GROUP BY 1 ORDER BY 1"
                ).fetchall()
            )
        stats = httpx.get(f"{provider_url}/stats", timeout=5).json()
        for w in workers:
            os.killpg(w.pid, signal.SIGTERM)
        for w in workers:
            w.wait(timeout=30)
        receipts, stats_for_verify = verify_local.fetch(provider_url)
        report = verify_local.check(entries, receipts, stats_for_verify)

        events: Counter[str] = Counter()
        aborted: Counter[str] = Counter()
        waited_s: dict[str, float] = {}
        for log in logs:
            for line in log.read_text().splitlines():
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                events[record["event"]] += 1
                if record["event"] == "reconcile_aborted":
                    aborted[record.get("outcome", "?")] += 1
                if record["event"] == "cooldown_wait":
                    wid = record["worker_id"]
                    waited_s[wid] = waited_s.get(wid, 0.0) + float(record["seconds"])
        windows = stats["windows"]
        return {
            "actions": args.actions,
            "workers": args.workers,
            "fault_seed": args.seed,
            "worker_env": parse_pairs(args.worker_env),
            "fault_env": parse_pairs(args.fault_env),
            "final": counts,
            "drain_s": round(float(span[0]), 1) if span and span[0] is not None else None,
            "requests": stats["total_requests"],
            "requests_by_endpoint": stats["requests_by_endpoint"],
            "windows": len(windows),
            "seconds_in_windows": round(sum(w["retry_after_s"] for w in windows), 1),
            "inside_windows": stats["total_violations"],
            "late": stats["late_violations"],
            "passes_complete": events["reconcile_pass"],
            "passes_aborted": dict(aborted),
            "transitions": transitions,
            "cooldown_wait_s_per_worker": {k: round(v, 1) for k, v in sorted(waited_s.items())},
            "stale_results": events["stale_result"],
            "verify_warnings": report.warnings,
        }
    finally:
        for p in procs:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        with psycopg.connect(admin_url, autocommit=True) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(db_name))
            )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--actions", type=int, default=500)
    parser.add_argument("--seed", type=int, default=7, help="the fake provider's FAULT_SEED")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=400.0)
    parser.add_argument("--worker-env", action="append", default=[], metavar="KEY=VALUE")
    parser.add_argument("--fault-env", action="append", default=[], metavar="KEY=VALUE")
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args(argv)
    result = run(args)
    text = json.dumps(result, indent=2)
    print(text)
    if args.json_out:
        args.json_out.write_text(text + "\n")
    return 0 if not result["verify_warnings"] and set(result["final"]) <= {"SENT", "FAILED"} else 1


if __name__ == "__main__":
    sys.exit(main())
