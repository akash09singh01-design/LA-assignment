"""Reconciliation pass: mirroring `/sent` (architecture section 5), with scripted pages."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from dispatcher import reconcile
from dispatcher import transitions as tr
from dispatcher.reconcile import PassResult
from tests.support import (
    SentScript,
    fetch_action,
    mock_provider,
    park,
    receipt_json,
    seed_actions,
)


@pytest.fixture
def ids(db_url: str, tmp_path: Path) -> list[str]:
    return seed_actions(db_url, 6, tmp_path)


def run_pass(ac: psycopg.Connection, script: SentScript, **kwargs: Any) -> PassResult:
    kwargs.setdefault("worker_id", "w-1")
    kwargs.setdefault("max_attempts", 3)
    return reconcile.run_pass(ac, mock_provider(script), **kwargs)


def state(ac: psycopg.Connection) -> dict[str, Any]:
    row = ac.execute(
        "SELECT sent_cursor, synced_through = '-infinity', cooldown_until > now() "
        "FROM provider_state"
    ).fetchone()
    assert row is not None
    return {"cursor": row[0], "never_synced": row[1], "cooling": row[2]}


def mirrored(ac: psycopg.Connection) -> list[str]:
    return [r[0] for r in ac.execute("SELECT receipt_id FROM provider_receipts ORDER BY seq")]


def lock_is_free(db_url: str) -> bool:
    with psycopg.connect(db_url, autocommit=True) as other:
        row = other.execute(
            "SELECT pg_try_advisory_lock(%s)", [reconcile.RECONCILE_LOCK_KEY]
        ).fetchone()
        assert row is not None
        if row[0]:
            other.execute("SELECT pg_advisory_unlock(%s)", [reconcile.RECONCILE_LOCK_KEY])
        return bool(row[0])


PAGES: dict[str | None, Any] = {
    None: {"receipts": [receipt_json(1), receipt_json(2)], "next": "c1"},
    "c1": {"receipts": [receipt_json(3)], "next": "c2"},
    "c2": {"receipts": [], "next": "c2"},
}


# --- pages -------------------------------------------------------------------------------------


def test_pages_are_mirrored_in_order_and_the_cursor_follows_them(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    script = SentScript(PAGES)
    result = run_pass(ac, script)
    assert script.requests == [None, "c1", "c2"]
    assert mirrored(ac) == ["r-1", "r-2", "r-3"]
    assert state(ac)["cursor"] == "c2"
    assert (result.ran, result.complete, result.pages, result.new_receipts) == (True, True, 3, 3)
    assert result.error is None


def test_synced_through_is_set_only_when_the_end_has_been_reached(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    seen: list[bool] = []
    script = SentScript(PAGES)
    script.on_request = lambda since: seen.append(state(ac)["never_synced"])
    before = ac.execute("SELECT now()").fetchone()
    assert before is not None
    run_pass(ac, script)
    assert seen == [True, True, True]  # never set while reading
    row = ac.execute(
        "SELECT synced_through >= %s, synced_through <= now() FROM provider_state", [before[0]]
    ).fetchone()
    assert row == (True, True)  # the database time at which the pass started


def test_the_pass_stops_at_the_first_page_with_no_receipts(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    script = SentScript(
        {
            None: {"receipts": [], "next": "c0"},
            "c0": {"receipts": [receipt_json(1)], "next": "c1"},  # never requested
        }
    )
    result = run_pass(ac, script)
    assert script.requests == [None]
    assert result.complete and mirrored(ac) == []


def test_a_null_next_keeps_the_previous_cursor_and_ends_the_list(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    ac.execute("UPDATE provider_state SET sent_cursor = 'c5'")
    script = SentScript({"c5": {"receipts": [receipt_json(1)], "next": None}})
    result = run_pass(ac, script)
    assert script.requests == ["c5"]
    assert state(ac)["cursor"] == "c5"
    assert result.complete and mirrored(ac) == ["r-1"]


def test_a_null_next_on_an_empty_page_also_keeps_the_cursor(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    ac.execute("UPDATE provider_state SET sent_cursor = 'c5'")
    result = run_pass(ac, SentScript({"c5": {"receipts": [], "next": None}}))
    assert result.complete and state(ac)["cursor"] == "c5"


def test_the_pass_resumes_from_the_committed_cursor(ac: psycopg.Connection, ids: list[str]) -> None:
    park(ac)
    ac.execute("UPDATE provider_state SET sent_cursor = 'c1'")
    script = SentScript({"c1": PAGES["c1"], "c2": PAGES["c2"]})
    run_pass(ac, script)
    assert script.requests == ["c1", "c2"]
    assert mirrored(ac) == ["r-3"]


def test_a_page_read_again_after_a_crash_inserts_nothing_twice(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    ac.execute(
        "INSERT INTO provider_receipts (receipt_id, action_id, recipient, sent_at) "
        "VALUES ('r-1', 'act-0001', 'contact-0001@example.test', 't')"
    )  # committed by an earlier pass whose cursor update never happened
    result = run_pass(ac, SentScript(PAGES))
    assert mirrored(ac) == ["r-1", "r-2", "r-3"]
    assert result.new_receipts == 2  # r-1 was already there


def test_each_page_and_its_cursor_update_commit_in_one_transaction(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    ac.execute(
        "CREATE FUNCTION refuse_cursor() RETURNS trigger LANGUAGE plpgsql AS $$ "
        "BEGIN RAISE EXCEPTION 'cursor update refused'; END $$"
    )
    ac.execute(
        "CREATE TRIGGER refuse BEFORE UPDATE ON provider_state FOR EACH ROW "
        "WHEN (NEW.sent_cursor = 'c1') EXECUTE FUNCTION refuse_cursor()"
    )
    with pytest.raises(psycopg.Error, match="refused"):
        run_pass(ac, SentScript(PAGES))
    assert mirrored(ac) == []  # the first page's receipts were rolled back with its cursor
    assert state(ac)["cursor"] is None and state(ac)["never_synced"]
    assert lock_is_free(db_url)  # and a failure never leaves the reconciler lock behind


# --- provider errors ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("second_page", "outcome"),
    [
        (httpx.Response(429, headers={"Retry-After": "7"}), "RATE_LIMITED"),
        (httpx.Response(500), "SERVER_ERROR"),
        (httpx.Response(503), "INVALID_RESPONSE"),
        (httpx.ReadTimeout("slow"), "TIMEOUT"),
        (httpx.RemoteProtocolError("dropped"), "CONNECTION_ERROR"),
        (httpx.ConnectError("refused"), "CONNECTION_ERROR"),
        (httpx.Response(200, json={"receipts": "nope", "next": "c9"}), "INVALID_RESPONSE"),
        (httpx.Response(200, content=b"not json"), "INVALID_RESPONSE"),
        (
            httpx.Response(200, json={"receipts": [{"receipt_id": "r-9"}], "next": "c9"}),
            "INVALID_RESPONSE",
        ),
    ],
)
def test_a_provider_error_mid_pass_ends_it_and_keeps_what_was_committed(
    db_url: str,
    ac: psycopg.Connection,
    ids: list[str],
    second_page: Any,
    outcome: str,
) -> None:
    park(ac)
    script = SentScript({None: PAGES[None], "c1": second_page})
    result = run_pass(ac, script)
    assert (result.ran, result.complete, result.error) == (True, False, outcome)
    assert mirrored(ac) == ["r-1", "r-2"]  # the committed page stays
    s = state(ac)
    assert s["cursor"] == "c1" and s["never_synced"]  # synced_through is unchanged
    assert fetch_action(ac, "act-0001")["status"] == "RECONCILING"  # nothing was resolved
    assert lock_is_free(db_url)
    if outcome == "RATE_LIMITED":
        left = ac.execute("SELECT extract(epoch FROM cooldown_until - now()) FROM provider_state")
        row = left.fetchone()
        assert row is not None and 5.0 < float(row[0]) <= 7.0
    else:
        assert not s["cooling"]


def test_a_429_extends_the_shared_cooldown_and_never_shortens_it(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    run_pass(ac, SentScript({None: httpx.Response(429, headers={"Retry-After": "2"})}))
    row = ac.execute("SELECT extract(epoch FROM cooldown_until - now()) FROM provider_state")
    value = row.fetchone()
    assert value is not None and 1.0 < float(value[0]) <= 2.0
    tr.extend_cooldown(ac, 0.2)  # a shorter window never shortens an open one
    row2 = ac.execute("SELECT extract(epoch FROM cooldown_until - now()) FROM provider_state")
    value2 = row2.fetchone()
    assert value2 is not None and float(value2[0]) > 0.5
    tr.extend_cooldown(ac, 5)  # a longer one extends it
    row3 = ac.execute("SELECT extract(epoch FROM cooldown_until - now()) FROM provider_state")
    value3 = row3.fetchone()
    assert value3 is not None and 4.0 < float(value3[0]) <= 5.0


def test_a_page_that_does_not_advance_the_cursor_is_an_error_not_a_loop(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    script = SentScript({None: PAGES[None], "c1": {"receipts": [receipt_json(3)], "next": "c1"}})
    result = run_pass(ac, script)
    assert result.complete is False and result.error == "INVALID_RESPONSE"
    assert script.requests == [None, "c1"]


# --- the gate and the lock ---------------------------------------------------------------------


def test_every_sent_request_passes_the_gate(ac: psycopg.Connection, ids: list[str]) -> None:
    park(ac)
    ac.execute("UPDATE provider_state SET cooldown_until = now() + interval '0.8 seconds'")
    started = time.monotonic()
    open_during_request: list[Any] = []
    script = SentScript(PAGES)
    script.on_request = lambda since: open_during_request.append(ac.info.transaction_status)
    run_pass(ac, script)
    assert script.request_times[0] - started >= 0.7  # the first request waited for the cooldown
    assert all(s == psycopg.pq.TransactionStatus.IDLE for s in open_during_request)
    assert len(script.requests) == 3


def test_the_pass_waits_through_the_given_wait_function(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    ac.execute("UPDATE provider_state SET cooldown_until = now() + interval '5 seconds'")
    waited: list[float] = []

    def wait(seconds: float) -> None:
        waited.append(seconds)
        ac.execute("UPDATE provider_state SET cooldown_until = '-infinity'")

    run_pass(ac, SentScript(PAGES), wait=wait)
    assert len(waited) == 1 and 4.0 < waited[0] <= 5.0


def test_the_lock_is_held_during_the_pass_and_released_after(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    during: list[bool] = []
    script = SentScript(PAGES)
    script.on_request = lambda since: during.append(lock_is_free(db_url))
    run_pass(ac, script)
    assert during == [False, False, False]
    assert lock_is_free(db_url)


def test_a_stop_request_ends_the_pass_between_pages_and_releases_the_lock(
    db_url: str, ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    stop = {"now": False}
    script = SentScript(PAGES)
    script.on_request = lambda since: stop.update(now=True)
    result = run_pass(ac, script, should_stop=lambda: stop["now"])
    assert script.requests == [None]
    assert (result.complete, result.error) == (False, "STOPPING")
    assert mirrored(ac) == ["r-1", "r-2"] and lock_is_free(db_url)


# --- when a pass runs --------------------------------------------------------------------------


def test_no_pass_and_no_request_when_nothing_is_reconciling(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    script = SentScript(PAGES)
    result = run_pass(ac, script)
    assert (result.ran, result.locked_out, script.requests) == (False, False, [])
    assert reconcile.needs_pass(ac) is False


def test_a_pass_runs_for_an_action_not_yet_covered_by_a_complete_read(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    assert reconcile.needs_pass(ac) is True
    run_pass(ac, SentScript(PAGES))
    assert reconcile.needs_pass(ac) is False  # resolved by T8: act-0001 has a receipt in PAGES


def test_a_failure_after_the_read_needs_a_new_pass(ac: psycopg.Connection, ids: list[str]) -> None:
    first = park(ac)
    run_pass(ac, SentScript({None: {"receipts": [], "next": "c0"}}))
    assert fetch_action(ac, first)["status"] == "PENDING"  # T9: absent from a complete read
    assert reconcile.needs_pass(ac) is False
    park(ac)  # a new unknown outcome, after that pass started
    assert reconcile.needs_pass(ac) is True


# --- resolving ---------------------------------------------------------------------------------


def test_a_complete_pass_applies_t8_t9_and_t10_in_one_go(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    found, absent, exhausted = park(ac), park(ac), park(ac)  # act-0001, act-0002, act-0003
    ac.execute("UPDATE actions SET attempt_count = 3 WHERE action_id = %s", [exhausted])
    script = SentScript(
        {
            None: {"receipts": [receipt_json(1)], "next": "c1"},
            "c1": {"receipts": [], "next": "c1"},
        }
    )
    result = run_pass(ac, script)
    assert (found, absent, exhausted) == ("act-0001", "act-0002", "act-0003")
    assert (result.t8, result.t9, result.t10) == ([found], [absent], [exhausted])
    assert fetch_action(ac, found)["status"] == "SENT"
    assert fetch_action(ac, found)["receipt_id"] == "r-1"
    assert fetch_action(ac, absent)["status"] == "PENDING"
    assert fetch_action(ac, exhausted)["status"] == "FAILED"


def test_an_incomplete_pass_resolves_nothing_even_with_receipts_mirrored(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    run_pass(ac, SentScript({None: PAGES[None], "c1": httpx.Response(500)}))
    assert fetch_action(ac, "act-0001")["status"] == "RECONCILING"  # r-1 is mirrored, but
    # T8 waits for a complete read so every resolution of a pass uses one consistent mirror.
