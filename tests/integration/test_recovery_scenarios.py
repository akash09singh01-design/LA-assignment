"""End-to-end recovery scenarios: real `make worker` processes against the fake provider."""

from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from devkit import verify_local
from devkit.fake_provider.server import FakeServer, Settings, serve_in_thread
from scripts import generate_actions as gen
from tests.support import (
    WorkerProcess,
    fetch_action,
    history,
    park,
    seed_actions,
    spawn_worker,
    status_counts,
    wait_until,
)

FAST = {
    "SEND_TIMEOUT_S": "0.5",
    "LEASE_S": "2",
    "LEASE_MARGIN_S": "1",
    "RETRY_BACKOFF_BASE_S": "0.05",
    "RETRY_BACKOFF_MAX_S": "0.3",
    "DEFAULT_RETRY_AFTER_S": "0.3",
}


@contextmanager
def fake(**settings: Any) -> Iterator[FakeServer]:
    server = serve_in_thread(Settings(**{"seed": 7, **settings}))
    try:
        yield server
    finally:
        server.stop()


def set_faults(server: FakeServer, **rates: Any) -> None:
    """Replace the fake's fault rates (all zero unless given). Reseeds its fault sequence."""
    zero = {"faults": True, "rate_429": 0.0, "rate_500": 0.0, "rate_hang": 0.0, "rate_drop": 0.0}
    response = httpx.post(f"{server.url}/__config", json={**zero, **rates}, timeout=5)
    assert response.status_code == 200, response.text


def sends(server: FakeServer) -> list[dict[str, Any]]:
    return list(httpx.get(f"{server.url}/__sends", timeout=5).json())


def transitions(ac: psycopg.Connection, action_id: str) -> list[str]:
    return [h["transition"] for h in history(ac, action_id)]


def stop_all(*workers: WorkerProcess) -> None:
    for w in workers:
        w.stop()


def pre_sent_and_parked(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, server: FakeServer, count: int
) -> list[str]:
    """`count` actions the provider has recorded, whose outcome our side lost (RECONCILING)."""
    ids = seed_actions(db_url, count, tmp_path)
    with httpx.Client(base_url=server.url, timeout=5) as client:
        for entry in gen.generate(count, 42):
            payload = {
                "action_id": entry["id"],
                "recipient": entry["recipient"],
                "body": entry["body"],
            }
            assert client.post("/send", json=payload).status_code == 200
    for _ in ids:
        park(ac)
    return ids


# --- scenario table ----------------------------------------------------------------------------


@pytest.mark.parametrize("fault", ["rate_hang", "rate_drop"])
def test_a_hang_or_drop_on_the_first_send_resolves_through_t8_with_one_receipt(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, fault: str
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    with fake(**{fault: 1.0, "hang_s": 3.0}) as server:
        worker = spawn_worker(db_url, server.url, "w-1", tmp_path, **FAST)
        try:
            assert wait_until(lambda: len(sends(server)) == 1, timeout_s=20), worker.stderr
            set_faults(server)  # the provider recovers
            assert wait_until(lambda: fetch_action(ac, action_id)["status"] == "SENT", timeout_s=20)
        finally:
            stop_all(worker)
        recorded = sends(server)
    assert transitions(ac, action_id) == ["SEED", "T1", "T6", "T8"]
    assert history(ac, action_id)[2]["outcome"] in ("TIMEOUT", "CONNECTION_ERROR")
    assert len(recorded) == 1  # one receipt in /sent: never resent
    assert fetch_action(ac, action_id)["receipt_id"] == recorded[0]["receipt_id"]


def test_connection_refused_is_proven_absent_by_a_later_pass_then_resent_once(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    with fake(faults=False) as first:
        url, port = first.url, first.server_address[1]
    # The provider is now down: nothing listens on that port.
    worker = spawn_worker(db_url, url, "w-1", tmp_path, **FAST)
    try:
        assert wait_until(lambda: "T6" in transitions(ac, action_id), timeout_s=20), worker.stderr
        time.sleep(1.0)  # several passes fail to read /sent
        row = fetch_action(ac, action_id)
        assert row["status"] == "RECONCILING"  # never resent without proof of absence
        assert transitions(ac, action_id) == ["SEED", "T1", "T6"]
        revived = serve_in_thread(Settings(faults=False), port=port)  # a fresh provider
        try:
            assert wait_until(lambda: fetch_action(ac, action_id)["status"] == "SENT", timeout_s=20)
            recorded = sends(revived)
        finally:
            revived.stop()
    finally:
        stop_all(worker)
    assert transitions(ac, action_id) == ["SEED", "T1", "T6", "T9", "T1", "T2"]
    assert history(ac, action_id)[2]["outcome"] == "CONNECTION_ERROR"
    assert history(ac, action_id)[3]["outcome"] == "PROVEN_ABSENT"
    assert len(recorded) == 1  # one receipt


def test_kill_9_mid_send_another_worker_recovers_through_t7_then_t8(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    env = {**FAST, "SEND_TIMEOUT_S": "3", "LEASE_S": "4"}
    with fake(rate_hang=1.0, hang_s=10.0) as server:
        victim = spawn_worker(db_url, server.url, "w-victim", tmp_path, **env)
        survivor = None
        try:
            assert wait_until(lambda: len(sends(server)) == 1, timeout_s=20), victim.stderr
            assert fetch_action(ac, action_id)["lease_owner"] == "w-victim"
            set_faults(server)  # the request is held open by the fake; /sent now answers
            survivor = spawn_worker(db_url, server.url, "w-survivor", tmp_path, **env)
            victim.kill9()
            assert wait_until(lambda: fetch_action(ac, action_id)["status"] == "SENT", timeout_s=30)
        finally:
            if survivor is not None:
                survivor.stop()
        recorded = sends(server)
    assert transitions(ac, action_id) == ["SEED", "T1", "T7", "T8"]
    assert len(recorded) == 1
    assert fetch_action(ac, action_id)["receipt_id"] == recorded[0]["receipt_id"]
    assert history(ac, action_id)[2]["worker_id"] == "w-survivor"


def test_kill_9_during_a_reconciliation_pass_the_next_pass_loses_and_doubles_nothing(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    with fake(faults=False, hang_s=10.0) as server:
        ids = pre_sent_and_parked(db_url, ac, tmp_path, server, 5)
        set_faults(server, rate_hang=1.0)  # /sent hangs: the pass blocks inside a request
        first = spawn_worker(
            db_url,
            server.url,
            "w-first",
            tmp_path,
            **{**FAST, "SEND_TIMEOUT_S": "3", "LEASE_S": "4"},
        )
        second = None
        try:
            assert wait_until(
                lambda: (
                    ac.execute(
                        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted "
                        "AND database = "
                        "(SELECT oid FROM pg_database WHERE datname = current_database())"
                    ).fetchone()
                    == (1,)
                ),
                timeout_s=20,
            ), first.stderr
            first.kill9()  # killed in the middle of a pass, holding the reconciler lock
            set_faults(server)
            second = spawn_worker(db_url, server.url, "w-second", tmp_path, **FAST)
            assert wait_until(lambda: status_counts(db_url).get("SENT") == 5, timeout_s=30)
        finally:
            if second is not None:
                second.stop()
        recorded = sends(server)
    assert len(recorded) == 5 and len({s["receipt_id"] for s in recorded}) == 5
    assert ac.execute(
        "SELECT count(*), count(DISTINCT receipt_id) FROM provider_receipts"
    ).fetchone() == (5, 5)
    by_action = {s["action_id"]: s["receipt_id"] for s in recorded}
    for action_id in ids:
        assert fetch_action(ac, action_id)["receipt_id"] == by_action[action_id]
        assert transitions(ac, action_id) == ["SEED", "T1", "T6", "T8"]


def test_a_429_storm_during_reconciliation_aborts_the_pass_respects_the_cooldown_then_completes(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    with fake(faults=False, retry_after_min_s=0.5, retry_after_max_s=0.5) as server:
        ids = pre_sent_and_parked(db_url, ac, tmp_path, server, 4)
        set_faults(server, rate_429=1.0)
        worker = spawn_worker(db_url, server.url, "w-1", tmp_path, **FAST)
        try:
            # A pass starts once the oldest unresolved action is 3 s old; each attempt is answered
            # with a 429 and retried after a growing backoff, so several windows open and close.
            def windows_seen() -> int:
                return len(httpx.get(f"{server.url}/stats", timeout=5).json()["windows"])

            assert wait_until(lambda: windows_seen() >= 3, timeout_s=30), worker.stderr
            assert status_counts(db_url) == {"RECONCILING": 4}
            set_faults(server)
            assert wait_until(lambda: status_counts(db_url).get("SENT") == 4, timeout_s=30)
        finally:
            stop_all(worker)
        stats = httpx.get(f"{server.url}/stats", timeout=5).json()
        recorded = sends(server)
    assert stats["total_violations"] == 0  # no request started inside a window
    assert len(recorded) == 4  # nothing was resent
    aborted = [line for line in worker.stdout.splitlines() if '"reconcile_aborted"' in line]
    assert aborted and all('"RATE_LIMITED"' in line for line in aborted)
    for action_id in ids:
        assert transitions(ac, action_id) == ["SEED", "T1", "T6", "T8"]


def test_three_workers_with_faults_on_drain_everything_and_verify_local_has_no_warnings(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    """The phase's exit criterion at small scale: faults on, 3 `make worker`, 60 actions."""
    seed_actions(db_url, 60, tmp_path)
    entries = gen.generate(60, 42)
    faults = {
        "rate_429": 0.10,
        "rate_500": 0.10,
        "rate_hang": 0.05,
        "rate_drop": 0.05,
        "hang_s": 3.0,
        "retry_after_min_s": 0.3,
        "retry_after_max_s": 0.6,
        "seed": 5,
    }
    with fake(**faults) as server:
        workers = [spawn_worker(db_url, server.url, f"w-{n}", tmp_path, **FAST) for n in range(3)]
        try:
            assert wait_until(
                lambda: (
                    sum(c for s, c in status_counts(db_url).items() if s in ("SENT", "FAILED"))
                    == 60
                ),
                timeout_s=120,
            ), (status_counts(db_url), [w.stderr for w in workers])
        finally:
            stop_all(*workers)
        set_faults(server)  # a quiet provider for the check
        receipts, stats = verify_local.fetch(server.url)
    counts = status_counts(db_url)
    assert counts == {"SENT": 60}, counts
    report = verify_local.check(entries, receipts, stats)
    assert report.warnings == [], report.warnings
    assert all(w.proc.returncode is not None for w in workers)
