"""Transitions T1-T7 (architecture section 3) against a real PostgreSQL."""

from __future__ import annotations

import threading
import time
import uuid
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import errors

from dispatcher import transitions as tr
from tests.support import fetch_action, history, seed_actions

LEASE_S = 15.0
MAX_ATTEMPTS = 3


@pytest.fixture
def ids(db_url: str, tmp_path: Path) -> list[str]:
    return seed_actions(db_url, 5, tmp_path)


def claim(conn: psycopg.Connection, worker: str = "w-1", lease_s: float = LEASE_S) -> tr.Claim:
    got = tr.t1_claim(conn, worker_id=worker, lease_s=lease_s)
    assert got is not None
    return got


def count_history(conn: psycopg.Connection) -> int:
    row = conn.execute("SELECT count(*) FROM action_history").fetchone()
    assert row is not None
    return int(row[0])


def scalar(conn: psycopg.Connection, query: str, *params: Any) -> Any:
    row = conn.execute(query, params).fetchone()  # type: ignore[arg-type]
    assert row is not None
    return row[0]


def assert_unchanged(
    conn: psycopg.Connection, action_id: str, before: dict[str, Any], n: int
) -> None:
    assert fetch_action(conn, action_id) == before
    assert count_history(conn) == n


def sending_columns(row: dict[str, Any]) -> bool:
    return row["lease_token"] is not None and row["lease_owner"] and row["lease_until"]


def no_lease(row: dict[str, Any]) -> bool:
    return row["lease_token"] is None and row["lease_owner"] is None and row["lease_until"] is None


# --- T1 ----------------------------------------------------------------------------------------


def test_t1_claims_a_pending_action(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac, "w-1")
    assert got.action_id == ids[0]
    row = fetch_action(ac, got.action_id)
    assert row["status"] == "SENDING"
    assert row["attempt_count"] == 1 and got.attempt_count == 1
    assert row["lease_owner"] == "w-1"
    assert row["lease_token"] == got.lease_token
    assert row["reconcile_after"] is None and row["receipt_id"] is None
    assert (got.recipient, got.body) == (row["recipient"], row["body"])


def test_t1_lease_is_about_lease_s_from_database_now(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac, lease_s=15)
    seconds = scalar(
        ac,
        "SELECT extract(epoch FROM lease_until - now()) FROM actions WHERE action_id = %s",
        got.action_id,
    )
    assert 14.0 < float(seconds) <= 15.0


def test_t1_writes_one_history_row(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac, "w-9")
    rows = history(ac, got.action_id)
    assert len(rows) == 2  # SEED, then T1
    t1 = rows[1]
    assert (t1["from_status"], t1["to_status"], t1["transition"]) == ("PENDING", "SENDING", "T1")
    assert (t1["outcome"], t1["attempt_number"], t1["worker_id"]) == ("CLAIMED", 1, "w-9")


def test_t1_each_claim_gets_a_fresh_token_and_a_different_action(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    claims = [claim(ac) for _ in range(5)]
    assert [c.action_id for c in claims] == ids
    assert len({c.lease_token for c in claims}) == 5


def test_t1_returns_none_when_nothing_is_claimable_and_writes_nothing(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    for _ in ids:
        claim(ac)
    n = count_history(ac)
    assert tr.t1_claim(ac, worker_id="w-1", lease_s=LEASE_S) is None
    assert count_history(ac) == n


def test_t1_guard_ignores_actions_that_are_not_pending(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    ac.execute(
        "UPDATE actions SET status = 'FAILED', failure_reason = 'x' WHERE action_id = %s", [ids[0]]
    )
    ac.execute(
        "UPDATE actions SET status = 'RECONCILING', reconcile_after = now() WHERE action_id = %s",
        [ids[1]],
    )
    assert claim(ac).action_id == ids[2]


def test_t1_guard_respects_next_attempt_at(ac: psycopg.Connection, ids: list[str]) -> None:
    ac.execute("UPDATE actions SET next_attempt_at = now() + interval '1 hour'")
    n = count_history(ac)
    assert tr.t1_claim(ac, worker_id="w-1", lease_s=LEASE_S) is None
    assert count_history(ac) == n
    ac.execute("UPDATE actions SET next_attempt_at = now() WHERE action_id = %s", [ids[3]])
    assert claim(ac).action_id == ids[3]


def test_t1_claims_in_next_attempt_at_order(ac: psycopg.Connection, ids: list[str]) -> None:
    ac.execute(
        "UPDATE actions SET next_attempt_at = now() - interval '1 minute' WHERE action_id = %s",
        [ids[4]],
    )
    assert claim(ac).action_id == ids[4]


def test_t1_guard_skips_an_action_with_a_mirrored_receipt(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    ac.execute(
        "INSERT INTO provider_receipts (receipt_id, action_id, recipient, sent_at) "
        "VALUES ('r-1', %s, 'x@example.test', 't')",
        [ids[0]],
    )
    assert claim(ac).action_id == ids[1]
    assert fetch_action(ac, ids[0])["status"] == "PENDING"
    assert len(history(ac, ids[0])) == 1


def test_t1_skips_a_row_locked_by_another_transaction(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    with psycopg.connect(db_url) as other:
        other.execute("SELECT 1 FROM actions WHERE action_id = %s FOR UPDATE", [ids[0]])
        assert claim(ac).action_id == ids[1]


def test_three_threads_claim_every_action_exactly_once(db_url: str, tmp_path: Path) -> None:
    all_ids = seed_actions(db_url, 50, tmp_path)
    barrier = threading.Barrier(3)
    claimed: dict[int, list[tuple[str, uuid.UUID]]] = {0: [], 1: [], 2: []}
    errors_seen: list[BaseException] = []

    def worker(n: int) -> None:
        try:
            with psycopg.connect(db_url, autocommit=True) as c:
                barrier.wait()
                while True:
                    got = tr.t1_claim(c, worker_id=f"w-{n}", lease_s=LEASE_S)
                    if got is None:
                        return
                    claimed[n].append((got.action_id, got.lease_token))
        except BaseException as exc:
            errors_seen.append(exc)

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors_seen == []

    every = [a for n in claimed for a, _ in claimed[n]]
    assert sorted(every) == sorted(all_ids)  # each action claimed, and exactly once
    assert len(every) == len(set(every))
    assert all(len(v) > 0 for v in claimed.values())  # the work really was shared
    with psycopg.connect(db_url, autocommit=True) as c:
        rows = c.execute(
            "SELECT count(*), count(DISTINCT lease_token), min(attempt_count), max(attempt_count) "
            "FROM actions WHERE status = 'SENDING'"
        ).fetchone()
        assert rows == (50, 50, 1, 1)
        owners = dict(c.execute("SELECT action_id, lease_owner FROM actions").fetchall())
    for n in claimed:
        assert all(owners[a] == f"w-{n}" for a, _ in claimed[n])


# --- T2 ----------------------------------------------------------------------------------------


def test_t2_marks_sent_with_the_receipt_and_clears_the_lease(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac)
    assert tr.t2_complete(
        ac, action_id=got.action_id, lease_token=got.lease_token, worker_id="w-1", receipt_id="r-1"
    )
    row = fetch_action(ac, got.action_id)
    assert (row["status"], row["receipt_id"], row["attempt_count"]) == ("SENT", "r-1", 1)
    assert no_lease(row) and row["reconcile_after"] is None
    t2 = history(ac, got.action_id)[-1]
    assert (t2["from_status"], t2["to_status"], t2["transition"]) == ("SENDING", "SENT", "T2")
    assert (t2["outcome"], t2["http_status"], t2["receipt_id"]) == ("OK", 200, "r-1")
    assert (t2["attempt_number"], t2["worker_id"]) == (1, "w-1")


def test_t2_guard_rejects_a_wrong_token_and_writes_nothing(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac)
    before, n = fetch_action(ac, got.action_id), count_history(ac)
    assert not tr.t2_complete(
        ac, action_id=got.action_id, lease_token=uuid.uuid4(), worker_id="w-2", receipt_id="r-1"
    )
    assert_unchanged(ac, got.action_id, before, n)


def test_t2_guard_rejects_a_wrong_status(ac: psycopg.Connection, ids: list[str]) -> None:
    before, n = fetch_action(ac, ids[0]), count_history(ac)
    assert not tr.t2_complete(
        ac, action_id=ids[0], lease_token=uuid.uuid4(), worker_id="w-1", receipt_id="r-1"
    )
    assert_unchanged(ac, ids[0], before, n)


# --- T3 ----------------------------------------------------------------------------------------


def t3(ac: psycopg.Connection, got: tr.Claim, retry_after_s: float = 2.0, **kw: Any) -> str | None:
    return tr.t3_rate_limited(
        ac,
        action_id=got.action_id,
        lease_token=kw.pop("lease_token", got.lease_token),
        worker_id="w-1",
        retry_after_s=retry_after_s,
        max_attempts=kw.pop("max_attempts", MAX_ATTEMPTS),
    )


def cooldown_seconds(ac: psycopg.Connection) -> float:
    return float(
        scalar(ac, "SELECT extract(epoch FROM cooldown_until - now()) FROM provider_state")
    )


def test_t3_returns_the_action_to_pending_at_the_cooldown_end(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac)
    assert t3(ac, got, 2.0) == "T3"
    row = fetch_action(ac, got.action_id)
    assert row["status"] == "PENDING" and no_lease(row) and row["attempt_count"] == 1
    assert 1.0 < cooldown_seconds(ac) <= 2.0
    assert row["next_attempt_at"] == scalar(ac, "SELECT cooldown_until FROM provider_state")
    t = history(ac, got.action_id)[-1]
    assert (t["from_status"], t["to_status"], t["transition"]) == ("SENDING", "PENDING", "T3")
    assert (t["outcome"], t["http_status"], t["attempt_number"]) == ("RATE_LIMITED", 429, 1)


def test_t3_never_shortens_an_open_window(ac: psycopg.Connection, ids: list[str]) -> None:
    ac.execute("UPDATE provider_state SET cooldown_until = now() + interval '10 seconds'")
    got = claim(ac)
    assert t3(ac, got, 1.0) == "T3"
    assert 9.0 < cooldown_seconds(ac) <= 10.0
    row = fetch_action(ac, got.action_id)
    assert row["next_attempt_at"] == scalar(ac, "SELECT cooldown_until FROM provider_state")


def test_t3_extends_a_shorter_window(ac: psycopg.Connection, ids: list[str]) -> None:
    ac.execute("UPDATE provider_state SET cooldown_until = now() + interval '1 second'")
    got = claim(ac)
    t3(ac, got, 5.0)
    assert 4.0 < cooldown_seconds(ac) <= 5.0


def test_t3_at_max_attempts_fails_the_action_and_still_extends_the_cooldown(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac)
    ac.execute(
        "UPDATE actions SET attempt_count = %s WHERE action_id = %s", [MAX_ATTEMPTS, got.action_id]
    )
    assert t3(ac, got, 2.0) == "T5"
    row = fetch_action(ac, got.action_id)
    assert (row["status"], row["failure_reason"]) == ("FAILED", "max attempts exceeded")
    assert no_lease(row)
    t = history(ac, got.action_id)[-1]
    assert (t["transition"], t["outcome"], t["http_status"]) == ("T5", "MAX_ATTEMPTS", 429)
    assert 1.0 < cooldown_seconds(ac) <= 2.0


def test_t3_stale_token_changes_no_action_and_writes_no_history(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac)
    before, n = fetch_action(ac, got.action_id), count_history(ac)
    assert t3(ac, got, 2.0, lease_token=uuid.uuid4()) is None
    assert_unchanged(ac, got.action_id, before, n)
    # The 429 is a fact about the provider, not about our lease: the window is still recorded.
    assert 1.0 < cooldown_seconds(ac) <= 2.0


def test_t3_locks_provider_state_before_the_action_row(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac)
    done = threading.Event()

    def run() -> None:
        with psycopg.connect(db_url, autocommit=True) as c:
            tr.t3_rate_limited(
                c,
                action_id=got.action_id,
                lease_token=got.lease_token,
                worker_id="w-1",
                retry_after_s=1.0,
                max_attempts=MAX_ATTEMPTS,
            )
        done.set()

    with psycopg.connect(db_url) as holder, psycopg.connect(db_url) as probe:
        holder.execute("SELECT 1 FROM provider_state FOR UPDATE")
        thread = threading.Thread(target=run)
        thread.start()
        time.sleep(0.4)
        assert not done.is_set()  # waiting for provider_state
        # ... and it has not touched the action row yet: we can lock it without waiting.
        probe.execute(
            "SELECT 1 FROM actions WHERE action_id = %s FOR UPDATE NOWAIT", [got.action_id]
        )
        probe.rollback()
        holder.rollback()
        thread.join(timeout=10)
    assert done.is_set()
    assert fetch_action(ac, got.action_id)["status"] == "PENDING"


# --- T4 ----------------------------------------------------------------------------------------


def t4(ac: psycopg.Connection, got: tr.Claim, backoff: float = 2.0, **kw: Any) -> str | None:
    return tr.t4_server_error(
        ac,
        action_id=got.action_id,
        lease_token=kw.pop("lease_token", got.lease_token),
        worker_id="w-1",
        backoff_s=backoff,
        max_attempts=kw.pop("max_attempts", MAX_ATTEMPTS),
    )


def test_t4_returns_to_pending_with_backoff(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac)
    assert t4(ac, got, 2.0) == "T4"
    row = fetch_action(ac, got.action_id)
    assert row["status"] == "PENDING" and no_lease(row) and row["attempt_count"] == 1
    wait = float(
        scalar(
            ac,
            "SELECT extract(epoch FROM next_attempt_at - now()) FROM actions WHERE action_id = %s",
            got.action_id,
        )
    )
    assert 1.0 < wait <= 2.0
    t = history(ac, got.action_id)[-1]
    assert (t["from_status"], t["to_status"], t["transition"]) == ("SENDING", "PENDING", "T4")
    assert (t["outcome"], t["http_status"], t["attempt_number"]) == ("SERVER_ERROR", 500, 1)
    assert scalar(ac, "SELECT cooldown_until = '-infinity' FROM provider_state") is True


def test_t4_at_max_attempts_fails_the_action(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac)
    ac.execute(
        "UPDATE actions SET attempt_count = %s WHERE action_id = %s", [MAX_ATTEMPTS, got.action_id]
    )
    assert t4(ac, got) == "T5"
    row = fetch_action(ac, got.action_id)
    assert (row["status"], row["failure_reason"]) == ("FAILED", "max attempts exceeded")
    t = history(ac, got.action_id)[-1]
    assert (t["transition"], t["outcome"], t["http_status"]) == ("T5", "MAX_ATTEMPTS", 500)


def test_t4_stale_token_writes_nothing(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac)
    before, n = fetch_action(ac, got.action_id), count_history(ac)
    assert t4(ac, got, lease_token=uuid.uuid4()) is None
    assert_unchanged(ac, got.action_id, before, n)


def test_t4_wrong_status_writes_nothing(ac: psycopg.Connection, ids: list[str]) -> None:
    before, n = fetch_action(ac, ids[0]), count_history(ac)
    assert (
        tr.t4_server_error(
            ac,
            action_id=ids[0],
            lease_token=uuid.uuid4(),
            worker_id="w",
            backoff_s=1,
            max_attempts=3,
        )
        is None
    )
    assert_unchanged(ac, ids[0], before, n)


# --- T5 ----------------------------------------------------------------------------------------


def test_t5_fails_the_action_with_a_reason(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac)
    assert tr.t5_reject(
        ac,
        action_id=got.action_id,
        lease_token=got.lease_token,
        worker_id="w-1",
        http_status=404,
        detail="no such thing",
    )
    row = fetch_action(ac, got.action_id)
    assert row["status"] == "FAILED" and no_lease(row)
    assert "404" in row["failure_reason"]
    t = history(ac, got.action_id)[-1]
    assert (t["from_status"], t["to_status"], t["transition"]) == ("SENDING", "FAILED", "T5")
    assert (t["outcome"], t["http_status"], t["detail"]) == ("REJECTED", 404, "no such thing")


def test_t5_guard_rejects_a_stale_token(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac)
    before, n = fetch_action(ac, got.action_id), count_history(ac)
    assert not tr.t5_reject(
        ac,
        action_id=got.action_id,
        lease_token=uuid.uuid4(),
        worker_id="w",
        http_status=400,
        detail="",
    )
    assert_unchanged(ac, got.action_id, before, n)


# --- T6 ----------------------------------------------------------------------------------------


def test_t6_parks_the_action_in_reconciling(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac)
    assert tr.t6_unknown(
        ac,
        action_id=got.action_id,
        lease_token=got.lease_token,
        worker_id="w-1",
        outcome="TIMEOUT",
        http_status=None,
        detail="ReadTimeout",
    )
    row = fetch_action(ac, got.action_id)
    assert row["status"] == "RECONCILING" and no_lease(row) and row["attempt_count"] == 1
    assert row["reconcile_after"] is not None
    t = history(ac, got.action_id)[-1]
    assert (t["from_status"], t["to_status"], t["transition"]) == ("SENDING", "RECONCILING", "T6")
    assert (t["outcome"], t["http_status"], t["detail"]) == ("TIMEOUT", None, "ReadTimeout")


def test_t6_guard_rejects_a_stale_token_and_a_wrong_status(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    got = claim(ac)
    before, n = fetch_action(ac, got.action_id), count_history(ac)
    for action_id, token in ((got.action_id, uuid.uuid4()), (ids[1], got.lease_token)):
        assert not tr.t6_unknown(
            ac,
            action_id=action_id,
            lease_token=token,
            worker_id="w",
            outcome="TIMEOUT",
            http_status=None,
            detail=None,
        )
    assert_unchanged(ac, got.action_id, before, n)


# --- T7 ----------------------------------------------------------------------------------------


def expire(ac: psycopg.Connection, action_id: str) -> None:
    ac.execute(
        "UPDATE actions SET lease_until = now() - interval '1 second' WHERE action_id = %s",
        [action_id],
    )


def test_t7_moves_only_expired_sending_rows_to_reconciling(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    expired, live = claim(ac), claim(ac)
    expire(ac, expired.action_id)
    assert tr.t7_expire_leases(ac, worker_id="w-2") == [expired.action_id]
    row = fetch_action(ac, expired.action_id)
    assert row["status"] == "RECONCILING" and no_lease(row) and row["reconcile_after"] is not None
    assert row["attempt_count"] == 1
    assert fetch_action(ac, live.action_id)["status"] == "SENDING"
    assert fetch_action(ac, ids[4])["status"] == "PENDING"
    t = history(ac, expired.action_id)[-1]
    assert (t["from_status"], t["to_status"], t["transition"]) == ("SENDING", "RECONCILING", "T7")
    assert (t["outcome"], t["attempt_number"], t["worker_id"]) == ("LEASE_EXPIRED", 1, "w-2")
    assert len(history(ac, live.action_id)) == 2


def test_t7_with_nothing_expired_does_nothing(ac: psycopg.Connection, ids: list[str]) -> None:
    claim(ac)
    n = count_history(ac)
    assert tr.t7_expire_leases(ac, worker_id="w-2") == []
    assert count_history(ac) == n


def test_t7_makes_the_old_owners_late_result_stale(ac: psycopg.Connection, ids: list[str]) -> None:
    got = claim(ac)
    expire(ac, got.action_id)
    tr.t7_expire_leases(ac, worker_id="w-2")
    n = count_history(ac)
    assert not tr.t2_complete(
        ac, action_id=got.action_id, lease_token=got.lease_token, worker_id="w-1", receipt_id="r-1"
    )
    assert fetch_action(ac, got.action_id)["status"] == "RECONCILING"
    assert count_history(ac) == n
    assert tr.t7_expire_leases(ac, worker_id="w-2") == []


def test_t7_run_by_two_workers_at_once_writes_one_history_row_per_action(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    got = [claim(ac) for _ in range(5)]
    for g in got:
        expire(ac, g.action_id)
    barrier = threading.Barrier(2)
    results: list[list[str]] = []

    def run(n: int) -> None:
        with psycopg.connect(db_url, autocommit=True) as c:
            barrier.wait()
            results.append(tr.t7_expire_leases(c, worker_id=f"w-{n}"))

    threads = [threading.Thread(target=run, args=(n,)) for n in (1, 2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(a for r in results for a in r) == sorted(ids)
    for action_id in ids:
        assert [h["transition"] for h in history(ac, action_id)] == ["SEED", "T1", "T7"]


def test_history_is_written_in_the_same_transaction_as_the_update(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    """If the history insert fails, the status change is rolled back."""
    got = claim(ac)
    ac.execute("ALTER TABLE action_history ADD CONSTRAINT no_t2 CHECK (transition <> 'T2')")
    with pytest.raises(errors.CheckViolation):
        tr.t2_complete(
            ac,
            action_id=got.action_id,
            lease_token=got.lease_token,
            worker_id="w",
            receipt_id="r-1",
        )
    assert fetch_action(ac, got.action_id)["status"] == "SENDING"
