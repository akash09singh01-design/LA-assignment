"""The cooldown gate (architecture section 6)."""

from __future__ import annotations

import threading
import time
from pathlib import Path

import psycopg
import pytest
from psycopg import errors
from psycopg.pq import TransactionStatus

from dispatcher import gate
from tests.support import seed_actions


@pytest.fixture
def ids(db_url: str, tmp_path: Path) -> list[str]:
    return seed_actions(db_url, 3, tmp_path)


def set_cooldown(conn: psycopg.Connection, seconds: float) -> None:
    conn.execute(
        "UPDATE provider_state SET cooldown_until = now() + make_interval(secs => %s)", [seconds]
    )


def db_now(conn: psycopg.Connection) -> float:
    row = conn.execute("SELECT extract(epoch FROM clock_timestamp())").fetchone()
    assert row is not None
    return float(row[0])


def test_with_no_cooldown_the_callback_runs_at_once_inside_the_locked_transaction(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    seen: dict[str, object] = {}

    def callback() -> str:
        seen["status"] = ac.info.transaction_status
        with psycopg.connect(db_url, autocommit=True) as probe:
            try:
                probe.execute("SELECT 1 FROM provider_state FOR UPDATE NOWAIT")
                seen["locked"] = False
            except errors.LockNotAvailable:
                seen["locked"] = True
        return "ran"

    started = time.monotonic()
    assert gate.run(ac, callback) == "ran"
    assert time.monotonic() - started < 0.5
    assert seen == {"status": TransactionStatus.INTRANS, "locked": True}


def test_the_callback_result_is_committed_with_the_lock_released(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    gate.run(
        ac, lambda: ac.execute("UPDATE actions SET body = 'changed' WHERE action_id = %s", [ids[0]])
    )
    with psycopg.connect(db_url, autocommit=True) as other:
        assert other.execute(
            "SELECT body FROM actions WHERE action_id = %s", [ids[0]]
        ).fetchone() == ("changed",)
        other.execute("SELECT 1 FROM provider_state FOR UPDATE NOWAIT")  # not locked any more


def test_an_exception_in_the_callback_rolls_back_and_propagates(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    def callback() -> None:
        ac.execute("UPDATE actions SET body = 'changed'")
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        gate.run(ac, callback)
    assert ac.info.transaction_status == TransactionStatus.IDLE
    assert ac.execute("SELECT count(*) FROM actions WHERE body = 'changed'").fetchone() == (0,)


def test_an_open_cooldown_is_waited_out_against_database_time(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    set_cooldown(ac, 1.0)
    cooldown_end = db_now(ac) + 1.0
    ran_at: list[float] = []
    started = time.monotonic()
    gate.run(ac, lambda: ran_at.append(db_now(ac)))
    elapsed = time.monotonic() - started
    assert 0.8 < elapsed < 2.0
    assert ran_at[0] >= cooldown_end - 0.05


def test_the_wait_is_done_with_no_transaction_and_no_lock_held(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    set_cooldown(ac, 1.0)
    observed: list[tuple[object, bool]] = []

    def wait(seconds: float) -> None:
        with psycopg.connect(db_url, autocommit=True) as probe:
            try:
                probe.execute("SELECT 1 FROM provider_state FOR UPDATE NOWAIT")
                free = True
            except errors.LockNotAvailable:
                free = False
        observed.append((ac.info.transaction_status, free))
        time.sleep(seconds)

    gate.run(ac, lambda: None, wait=wait)
    assert observed and all(o == (TransactionStatus.IDLE, True) for o in observed)


def test_a_cooldown_set_by_another_connection_while_waiting_is_respected(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    set_cooldown(ac, 0.5)
    ran_at: list[float] = []
    started_at = db_now(ac)

    def extend_while_waiting() -> None:
        time.sleep(0.2)
        with psycopg.connect(db_url, autocommit=True) as other:
            set_cooldown(other, 1.2)  # now ends ~1.4 s after we started

    thread = threading.Thread(target=extend_while_waiting)
    thread.start()
    gate.run(ac, lambda: ran_at.append(db_now(ac)))
    thread.join()
    assert ran_at[0] - started_at >= 1.3


def test_two_concurrent_users_are_serialised_and_neither_starts_inside_a_cooldown(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    set_cooldown(ac, 0.6)
    cooldown_end = db_now(ac) + 0.6
    spans: list[tuple[float, float]] = []
    barrier = threading.Barrier(2)

    def user() -> None:
        with psycopg.connect(db_url, autocommit=True) as c:
            barrier.wait()

            def callback() -> None:
                begin = db_now(c)
                time.sleep(0.2)  # hold the lock for a while, as a slow claim would
                spans.append((begin, db_now(c)))

            gate.run(c, callback)

    threads = [threading.Thread(target=user) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    first, second = sorted(spans)
    assert first[0] >= cooldown_end - 0.05
    assert second[0] >= first[1] - 0.01  # the second began after the first had finished


def test_no_transaction_is_open_when_the_gate_returns(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    gate.run(ac, lambda: None)
    assert ac.info.transaction_status == TransactionStatus.IDLE
    with psycopg.connect(db_url, autocommit=True) as observer:
        row = observer.execute(
            "SELECT state FROM pg_stat_activity WHERE pid = %s", [ac.info.backend_pid]
        ).fetchone()
    assert row == ("idle",)


def test_the_gate_refuses_to_start_inside_an_open_transaction(db_url: str, ids: list[str]) -> None:
    with psycopg.connect(db_url) as c:  # autocommit off: this read opens a transaction
        c.execute("SELECT 1")
        with pytest.raises(RuntimeError, match="transaction"):
            gate.run(c, lambda: None)


def test_a_missing_provider_state_row_is_a_clear_error(
    empty_db_url: str,
) -> None:
    from dispatcher import db

    with psycopg.connect(empty_db_url) as c:
        db.apply_schema(c)
    with psycopg.connect(empty_db_url, autocommit=True) as c:
        with pytest.raises(RuntimeError, match="make seed"):
            gate.run(c, lambda: None)
