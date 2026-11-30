"""One reconciler at a time: a session-level advisory lock, released if the process dies."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Any

import psycopg
import pytest

from dispatcher import reconcile
from tests.support import SentScript, fetch_action, mock_provider, park, receipt_json, seed_actions


@pytest.fixture
def ids(db_url: str, tmp_path: Path) -> list[str]:
    return seed_actions(db_url, 5, tmp_path)


def mirrored(url: str) -> list[str]:
    with psycopg.connect(url, autocommit=True) as c:
        return [r[0] for r in c.execute("SELECT receipt_id FROM provider_receipts ORDER BY seq")]


def start_pass_that_blocks(
    db_url: str, script: SentScript, block_on: str | None
) -> tuple[threading.Thread, threading.Event, threading.Event, list[Any]]:
    """Run a pass on its own connection; it blocks inside the request for page `block_on`."""
    entered, release = threading.Event(), threading.Event()
    outcome: list[Any] = []

    def on_request(since: str | None) -> None:
        if since == block_on:
            entered.set()
            release.wait(20)

    script.on_request = on_request

    def run() -> None:
        try:
            with psycopg.connect(db_url, autocommit=True) as conn:
                outcome.append(
                    reconcile.run_pass(conn, mock_provider(script), worker_id="w-a", max_attempts=3)
                )
        except psycopg.Error as exc:
            outcome.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    return thread, entered, release, outcome


PAGES: dict[str | None, Any] = {
    None: {"receipts": [receipt_json(1)], "next": "c1"},
    "c1": {"receipts": [receipt_json(2)], "next": "c2"},
    "c2": {"receipts": [], "next": "c2"},
}


def test_two_workers_at_once_exactly_one_runs_a_pass_and_the_other_skips(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    script_a = SentScript(PAGES)
    thread, entered, release, outcome = start_pass_that_blocks(db_url, script_a, block_on="c1")
    assert entered.wait(10)  # worker A is mid-pass, holding the lock

    script_b = SentScript(PAGES)
    result_b = reconcile.run_pass(ac, mock_provider(script_b), worker_id="w-b", max_attempts=3)
    assert (result_b.ran, result_b.locked_out) == (False, True)
    assert script_b.requests == []  # B sent nothing to the provider

    release.set()
    thread.join(timeout=10)
    result_a = outcome[0]
    assert result_a.ran and result_a.complete
    assert fetch_action(ac, "act-0001")["status"] == "SENT"
    result_after = reconcile.run_pass(
        ac, mock_provider(SentScript(PAGES)), worker_id="w-b", max_attempts=3
    )
    assert result_after.ran is False and result_after.locked_out is False  # nothing left to do


def test_a_killed_worker_releases_the_lock_and_the_next_pass_resumes_from_the_cursor(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    first, second = park(ac), park(ac)
    script_a = SentScript(PAGES)
    thread, entered, release, outcome = start_pass_that_blocks(db_url, script_a, block_on="c1")
    assert entered.wait(10)
    assert mirrored(db_url) == ["r-1"]  # page 1 is committed with its cursor

    # kill -9: the session ends, so PostgreSQL drops its advisory lock.
    with psycopg.connect(db_url, autocommit=True) as admin:
        pids = admin.execute(
            "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted "
            "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
        ).fetchall()
        assert len(pids) == 1
        admin.execute("SELECT pg_terminate_backend(%s)", [pids[0][0]])
    release.set()
    thread.join(timeout=10)
    assert isinstance(outcome[0], psycopg.Error)  # the dead worker never finished

    script_b = SentScript(PAGES)
    result_b = reconcile.run_pass(ac, mock_provider(script_b), worker_id="w-b", max_attempts=3)
    assert result_b.ran and result_b.complete
    assert script_b.requests == ["c1", "c2"]  # resumed from the committed cursor
    assert mirrored(db_url) == ["r-1", "r-2"]  # nothing lost, nothing doubled
    assert fetch_action(ac, first)["receipt_id"] == "r-1"
    assert fetch_action(ac, second)["receipt_id"] == "r-2"
