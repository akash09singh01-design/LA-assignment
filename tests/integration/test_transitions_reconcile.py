"""Transitions T8-T10 (architecture section 3): resolving RECONCILING actions from the mirror."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg
import pytest

from dispatcher import transitions as tr
from tests.support import fetch_action, history, seed_actions

MAX_ATTEMPTS = 3


@pytest.fixture
def ids(db_url: str, tmp_path: Path) -> list[str]:
    return seed_actions(db_url, 4, tmp_path)


def park(ac: psycopg.Connection) -> str:
    """Claim the next action and park it in RECONCILING (T1 then T6), as a timeout would."""
    claim = tr.t1_claim(ac, worker_id="w-1", lease_s=15)
    assert claim is not None
    assert tr.t6_unknown(
        ac,
        action_id=claim.action_id,
        lease_token=claim.lease_token,
        worker_id="w-1",
        outcome="TIMEOUT",
        http_status=None,
        detail=None,
    )
    return claim.action_id


def mirror(ac: psycopg.Connection, action_id: str, receipt_id: str, recipient: str = "x") -> None:
    ac.execute(
        "INSERT INTO provider_receipts (receipt_id, action_id, recipient, sent_at) "
        "VALUES (%s, %s, %s, 't')",
        [receipt_id, action_id, recipient],
    )


def sync(ac: psycopg.Connection, *, after_reconcile: bool) -> None:
    """Set synced_through just after (proof) or just before (no proof) every reconcile_after."""
    if after_reconcile:
        ac.execute(
            "UPDATE provider_state SET synced_through = "
            "(SELECT max(reconcile_after) FROM actions) + interval '1 second'"
        )
    else:
        ac.execute(
            "UPDATE provider_state SET synced_through = "
            "(SELECT min(reconcile_after) FROM actions) - interval '1 second'"
        )


def only_this_one_is_claimable(ac: psycopg.Connection, action_id: str) -> None:
    ac.execute(
        "UPDATE actions SET next_attempt_at = now() + interval '1 hour' WHERE action_id <> %s",
        [action_id],
    )


def t8(ac: psycopg.Connection) -> list[str]:
    return tr.t8_receipt_found(ac, worker_id="w-2")


def t9(ac: psycopg.Connection) -> list[str]:
    return tr.t9_proven_absent(ac, worker_id="w-2", max_attempts=MAX_ATTEMPTS)


def t10(ac: psycopg.Connection) -> list[str]:
    return tr.t10_exhausted(ac, worker_id="w-2", max_attempts=MAX_ATTEMPTS)


def last(ac: psycopg.Connection, action_id: str) -> dict[str, Any]:
    return history(ac, action_id)[-1]


# --- T8 ----------------------------------------------------------------------------------------


def test_t8_a_mirrored_receipt_moves_the_action_to_sent(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a = park(ac)
    mirror(ac, a, "r-1")
    assert t8(ac) == [a]
    row = fetch_action(ac, a)
    assert (row["status"], row["receipt_id"], row["reconcile_after"]) == ("SENT", "r-1", None)
    assert row["attempt_count"] == 1
    t = last(ac, a)
    assert (t["from_status"], t["to_status"], t["transition"]) == ("RECONCILING", "SENT", "T8")
    assert (t["outcome"], t["receipt_id"], t["attempt_number"], t["worker_id"]) == (
        "RECEIPT_FOUND",
        "r-1",
        1,
        "w-2",
    )


def test_t8_takes_the_receipt_with_the_lowest_seq(ac: psycopg.Connection, ids: list[str]) -> None:
    a = park(ac)
    mirror(ac, a, "r-zzz-first-seq")
    mirror(ac, a, "r-aaa-a-duplicate-send")
    assert t8(ac) == [a]
    assert fetch_action(ac, a)["receipt_id"] == "r-zzz-first-seq"


def test_t8_needs_no_proof_of_absence_only_the_receipt(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a = park(ac)
    mirror(ac, a, "r-1")
    sync(ac, after_reconcile=False)  # synced_through is older than reconcile_after
    assert t8(ac) == [a]


def test_t8_leaves_actions_without_a_receipt_and_actions_in_other_states(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a, b = park(ac), park(ac)
    mirror(ac, a, "r-a")
    mirror(ac, ids[3], "r-other")  # a PENDING action with a receipt: T8 is only for RECONCILING
    assert t8(ac) == [a]
    assert fetch_action(ac, b)["status"] == "RECONCILING"
    assert fetch_action(ac, ids[3])["status"] == "PENDING"
    assert len(history(ac, b)) == 3  # SEED, T1, T6
    assert t8(ac) == []  # nothing left to do, and nothing is written twice


def test_t8_then_t1_never_claims_the_action_again(ac: psycopg.Connection, ids: list[str]) -> None:
    a = park(ac)
    mirror(ac, a, "r-1")
    t8(ac)
    claimed = []
    while (c := tr.t1_claim(ac, worker_id="w-3", lease_s=15)) is not None:
        claimed.append(c.action_id)
    assert a not in claimed


# --- T9 ----------------------------------------------------------------------------------------


def test_t9_proven_absent_returns_the_action_to_pending_at_once(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a = park(ac)
    sync(ac, after_reconcile=True)
    assert t9(ac) == [a]
    row = fetch_action(ac, a)
    assert (row["status"], row["reconcile_after"], row["attempt_count"]) == ("PENDING", None, 1)
    assert row["receipt_id"] is None and row["lease_token"] is None
    assert ac.execute(
        "SELECT next_attempt_at <= now() FROM actions WHERE action_id = %s", [a]
    ).fetchone() == (True,)
    t = last(ac, a)
    assert (t["from_status"], t["to_status"], t["transition"]) == ("RECONCILING", "PENDING", "T9")
    assert (t["outcome"], t["attempt_number"], t["worker_id"]) == ("PROVEN_ABSENT", 1, "w-2")


def test_no_proof_yet_the_action_stays_in_reconciling(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    """An earlier pass must never count as proof for a later failure."""
    a = park(ac)
    sync(ac, after_reconcile=False)
    n = len(history(ac, a))
    assert t9(ac) == [] and t10(ac) == [] and t8(ac) == []
    assert fetch_action(ac, a)["status"] == "RECONCILING"
    assert len(history(ac, a)) == n


def test_no_proof_when_synced_through_equals_reconcile_after(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a = park(ac)
    ac.execute(
        "UPDATE provider_state SET synced_through = "
        "(SELECT reconcile_after FROM actions WHERE action_id = %s)",
        [a],
    )
    assert t9(ac) == [] and fetch_action(ac, a)["status"] == "RECONCILING"


def test_no_proof_before_any_pass_has_completed(ac: psycopg.Connection, ids: list[str]) -> None:
    a = park(ac)  # provider_state.synced_through is still -infinity
    assert t9(ac) == [] and t10(ac) == []
    assert fetch_action(ac, a)["status"] == "RECONCILING"


def test_a_later_failure_is_not_proven_by_an_earlier_pass(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a = park(ac)
    ac.execute("UPDATE provider_state SET synced_through = now()")  # a pass that began just now
    assert t9(ac) == [a]  # proven absent by the pass that began after the first failure
    only_this_one_is_claimable(ac, a)
    claim = tr.t1_claim(ac, worker_id="w-1", lease_s=15)
    assert claim is not None and claim.action_id == a
    tr.t6_unknown(
        ac,
        action_id=a,
        lease_token=claim.lease_token,
        worker_id="w-1",
        outcome="TIMEOUT",
        http_status=None,
        detail=None,
    )
    assert t9(ac) == []  # the same synced_through is older than the new reconcile_after
    assert fetch_action(ac, a)["status"] == "RECONCILING"


def test_t9_does_not_touch_an_action_that_has_a_receipt(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a = park(ac)
    mirror(ac, a, "r-1")
    sync(ac, after_reconcile=True)
    assert t9(ac) == [] and t10(ac) == []
    assert fetch_action(ac, a)["status"] == "RECONCILING"  # T8 decides this one


def test_t9_then_t1_claims_the_action_again(ac: psycopg.Connection, ids: list[str]) -> None:
    a = park(ac)
    sync(ac, after_reconcile=True)
    t9(ac)
    only_this_one_is_claimable(ac, a)
    claim = tr.t1_claim(ac, worker_id="w-3", lease_s=15)
    assert claim is not None and claim.action_id == a and claim.attempt_count == 2


def test_t9_handles_several_actions_with_one_history_row_each(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    parked = [park(ac) for _ in range(3)]
    sync(ac, after_reconcile=True)
    assert t9(ac) == sorted(parked)
    for a in parked:
        assert [h["transition"] for h in history(ac, a)] == ["SEED", "T1", "T6", "T9"]


# --- T10 ---------------------------------------------------------------------------------------


def test_t10_proven_absent_at_max_attempts_fails_the_action(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    a = park(ac)
    ac.execute("UPDATE actions SET attempt_count = %s WHERE action_id = %s", [MAX_ATTEMPTS, a])
    sync(ac, after_reconcile=True)
    assert t9(ac) == []  # not T9: attempts are exhausted
    assert t10(ac) == [a]
    row = fetch_action(ac, a)
    assert (row["status"], row["failure_reason"], row["reconcile_after"]) == (
        "FAILED",
        "max attempts exceeded",
        None,
    )
    t = last(ac, a)
    assert (t["from_status"], t["to_status"], t["transition"]) == ("RECONCILING", "FAILED", "T10")
    assert (t["outcome"], t["attempt_number"]) == ("MAX_ATTEMPTS", MAX_ATTEMPTS)


def test_t10_needs_the_same_proof_as_t9(ac: psycopg.Connection, ids: list[str]) -> None:
    a = park(ac)
    ac.execute("UPDATE actions SET attempt_count = %s WHERE action_id = %s", [MAX_ATTEMPTS, a])
    sync(ac, after_reconcile=False)
    assert t10(ac) == [] and fetch_action(ac, a)["status"] == "RECONCILING"
    mirror(ac, a, "r-1")
    sync(ac, after_reconcile=True)
    assert t10(ac) == []  # a receipt exists: T8, not T10
    assert t8(ac) == [a]


def test_t9_and_t10_split_actions_by_attempt_count(ac: psycopg.Connection, ids: list[str]) -> None:
    low, high = park(ac), park(ac)
    ac.execute("UPDATE actions SET attempt_count = %s WHERE action_id = %s", [MAX_ATTEMPTS, high])
    sync(ac, after_reconcile=True)
    assert t9(ac) == [low] and t10(ac) == [high]
