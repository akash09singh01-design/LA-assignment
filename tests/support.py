"""Helpers shared by the integration tests."""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

from dispatcher import seed
from dispatcher.config import Config
from scripts import generate_actions as gen


def seed_actions(url: str, count: int, directory: Path) -> list[str]:
    """Seed `count` generated actions (and the provider_state row); returns the action ids."""
    entries = gen.generate(count, 42)
    path = directory / f"seed-{count}.json"
    path.write_text(gen.render(entries))
    with psycopg.connect(url) as conn:
        seed.seed(conn, path)
    return [e["id"] for e in entries]


def fetch_action(conn: psycopg.Connection, action_id: str) -> dict[str, Any]:
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute("SELECT * FROM actions WHERE action_id = %s", [action_id]).fetchone()
    assert row is not None
    return row


def history(conn: psycopg.Connection, action_id: str) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            "SELECT * FROM action_history WHERE action_id = %s ORDER BY history_id", [action_id]
        ).fetchall()


def status_counts(url: str) -> dict[str, int]:
    with psycopg.connect(url, autocommit=True) as conn:
        rows = conn.execute("SELECT status, count(*) FROM actions GROUP BY status").fetchall()
    return {status: count for status, count in rows}


def wait_until(
    predicate: Callable[[], bool], timeout_s: float = 20.0, every_s: float = 0.05
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(every_s)
    return predicate()


def make_config(url: str, provider_url: str = "http://127.0.0.1:1", **overrides: str) -> Config:
    """A Config built through the real loader, with short test durations."""
    from dispatcher.config import load

    env = {
        "DATABASE_URL": url,
        "PROVIDER_URL": provider_url,
        "WORKER_ID": "w-test",
        "SEND_TIMEOUT_S": "0.5",
        "LEASE_S": "2",
        "LEASE_MARGIN_S": "1",
        "POLL_INTERVAL_S": "0.02",
        "RETRY_BACKOFF_BASE_S": "0.05",
        "RETRY_BACKOFF_MAX_S": "0.2",
        "DEFAULT_RETRY_AFTER_S": "0.3",
        **overrides,
    }
    return load(env)


ROOT = Path(__file__).resolve().parents[1]


def park(conn: psycopg.Connection, worker_id: str = "w-1") -> str:
    """Claim the next action and park it in RECONCILING (T1, then T6), as a timeout would."""
    from dispatcher import transitions as tr

    claim = tr.t1_claim(conn, worker_id=worker_id, lease_s=15)
    assert claim is not None, "no claimable action to park"
    assert tr.t6_unknown(
        conn,
        action_id=claim.action_id,
        lease_token=claim.lease_token,
        worker_id=worker_id,
        outcome="TIMEOUT",
        http_status=None,
        detail=None,
    )
    return claim.action_id


def receipt_json(n: int, **overrides: Any) -> dict[str, Any]:
    """The `/sent` entry for the n-th action `seed_actions` generates, as the provider sends it."""
    return {
        "receipt_id": f"r-{n}",
        "action_id": f"act-{n:04d}",
        "recipient": f"contact-{n:04d}@example.test",
        "sent_at": "2026-01-01T00:00:00+00:00",
        **overrides,
    }


class SentScript:
    """An httpx handler serving `/sent` from a script: {since cursor or None: page or fault}.

    A value is a page dict (served as 200), an `httpx.Response`, or an exception to raise. Each
    request's `since` is recorded in `requests`; `on_request` (if set) runs before each answer.
    """

    def __init__(self, pages: dict[str | None, Any]) -> None:
        self.pages = pages
        self.requests: list[str | None] = []
        self.request_times: list[float] = []
        self.on_request: Callable[[str | None], None] | None = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        since = request.url.params.get("since")
        self.requests.append(since)
        self.request_times.append(time.monotonic())
        if self.on_request is not None:
            self.on_request(since)
        outcome = self.pages[since]
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, httpx.Response):
            return outcome
        return httpx.Response(200, json=outcome)


def mock_provider(
    handler: Callable[[httpx.Request], httpx.Response], timeout_s: float = 1.0
) -> Any:
    from dispatcher.provider import Provider

    return Provider(
        "http://provider",
        timeout_s=timeout_s,
        default_retry_after_s=0.3,
        transport=httpx.MockTransport(handler),
    )


@dataclass
class WorkerProcess:
    """A `make worker` process in its own process group; its output goes to files."""

    proc: subprocess.Popen[bytes]
    stdout_path: Path
    stderr_path: Path

    def signal_group(self, sig: int) -> None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(self.proc.pid, sig)

    def stop(self) -> int:
        """SIGTERM the group, wait for the worker to exit, return its exit code."""
        self.signal_group(signal.SIGTERM)
        try:
            return self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.signal_group(signal.SIGKILL)
            return self.proc.wait()

    def kill9(self) -> None:
        self.signal_group(signal.SIGKILL)
        self.proc.wait()

    @property
    def stdout(self) -> str:
        return self.stdout_path.read_text()

    @property
    def stderr(self) -> str:
        return self.stderr_path.read_text()


def spawn_worker(
    url: str, provider_url: str, worker_id: str, directory: Path, **env: str
) -> WorkerProcess:
    """Start `make worker` in its own process group, as the graders do."""
    # Start from a clean `make` environment: when the tests run under `make check`, an inherited
    # MAKELEVEL/MAKEFLAGS makes the child print "Entering directory" lines into the worker's log.
    inherited = {
        k: v for k, v in os.environ.items() if k not in ("MAKELEVEL", "MAKEFLAGS", "MFLAGS")
    }
    environ = {
        **inherited,
        "DATABASE_URL": url,
        "PROVIDER_URL": provider_url,
        "WORKER_ID": worker_id,
        "POLL_INTERVAL_S": "0.05",
        **env,
    }
    out, err = directory / f"{worker_id}.out", directory / f"{worker_id}.err"
    with out.open("wb") as out_file, err.open("wb") as err_file:
        proc = subprocess.Popen(
            ["make", "-s", "--no-print-directory", "worker"],
            cwd=ROOT,
            env=environ,
            stdout=out_file,
            stderr=err_file,
            start_new_session=True,
        )
    return WorkerProcess(proc, out, err)
