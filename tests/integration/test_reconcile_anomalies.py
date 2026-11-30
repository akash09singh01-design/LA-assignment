"""Anomalies (architecture section 5): logged once per pass, never acted on."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

import psycopg
import pytest

from dispatcher import log, reconcile
from tests.support import (
    SentScript,
    fetch_action,
    history,
    mock_provider,
    park,
    receipt_json,
    seed_actions,
)

ANOMALIES = ("duplicate_send", "recipient_mismatch", "receipt_conflict", "unknown_action")


@pytest.fixture
def ids(db_url: str, tmp_path: Path) -> list[str]:
    return seed_actions(db_url, 6, tmp_path)


@pytest.fixture
def captured_log() -> io.StringIO:
    stream = io.StringIO()
    log.configure(worker_id="w-1", stream=stream)
    return stream


def anomalies(stream: io.StringIO) -> list[dict[str, Any]]:
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    return [r for r in records if r["event"] in ANOMALIES]


def run_pass(ac: psycopg.Connection, script: SentScript) -> reconcile.PassResult:
    return reconcile.run_pass(ac, mock_provider(script), worker_id="w-1", max_attempts=3)


def snapshot(ac: psycopg.Connection, action_id: str) -> tuple[dict[str, Any], int]:
    return fetch_action(ac, action_id), len(history(ac, action_id))


def test_two_receipts_for_one_action_log_duplicate_send_once_and_change_nothing(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    park(ac)  # act-0001 triggers the pass; the anomaly concerns act-0002
    before = snapshot(ac, "act-0002")
    pages = {
        None: {
            "receipts": [receipt_json(2, receipt_id="r-a"), receipt_json(2, receipt_id="r-b")],
            "next": "c1",
        },
        "c1": {"receipts": [], "next": "c1"},
    }
    run_pass(ac, SentScript(pages))
    found = anomalies(captured_log)
    assert [(a["event"], a["action_id"], a["receipt_id"]) for a in found] == [
        ("duplicate_send", "act-0002", "r-b")
    ]
    assert snapshot(ac, "act-0002") == before  # logged, never acted on


def test_a_duplicate_that_arrives_in_a_later_pass_is_still_detected(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    park(ac)
    run_pass(
        ac,
        SentScript(
            {
                None: {"receipts": [receipt_json(2, receipt_id="r-a")], "next": "c1"},
                "c1": {"receipts": [], "next": "c1"},
            }
        ),
    )
    assert anomalies(captured_log) == []
    park(ac)  # act-0003 (act-0001 is resolved)
    run_pass(
        ac,
        SentScript(
            {
                "c1": {"receipts": [receipt_json(2, receipt_id="r-b")], "next": "c2"},
                "c2": {"receipts": [], "next": "c2"},
            }
        ),
    )
    assert [(a["event"], a["receipt_id"]) for a in anomalies(captured_log)] == [
        ("duplicate_send", "r-b")
    ]


def test_a_receipt_whose_recipient_differs_logs_recipient_mismatch(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    park(ac)
    before = snapshot(ac, "act-0003")
    pages = {
        None: {
            "receipts": [receipt_json(3, recipient="someone-else@example.test")],
            "next": "c1",
        },
        "c1": {"receipts": [], "next": "c1"},
    }
    run_pass(ac, SentScript(pages))
    (found,) = anomalies(captured_log)
    assert (found["event"], found["action_id"], found["receipt_id"]) == (
        "recipient_mismatch",
        "act-0003",
        "r-3",
    )
    assert found["recipient"] == "someone-else@example.test"
    assert found["expected_recipient"] == "contact-0003@example.test"
    assert snapshot(ac, "act-0003") == before


def test_a_receipt_for_an_action_already_sent_with_another_receipt_logs_receipt_conflict(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    park(ac)
    ac.execute(
        "UPDATE actions SET status = 'SENT', receipt_id = 'r-own' WHERE action_id = 'act-0004'"
    )
    before = snapshot(ac, "act-0004")
    pages = {
        None: {"receipts": [receipt_json(4, receipt_id="r-other")], "next": "c1"},
        "c1": {"receipts": [], "next": "c1"},
    }
    run_pass(ac, SentScript(pages))
    (found,) = anomalies(captured_log)
    assert (found["event"], found["action_id"], found["receipt_id"]) == (
        "receipt_conflict",
        "act-0004",
        "r-other",
    )
    assert found["recorded_receipt_id"] == "r-own"
    assert snapshot(ac, "act-0004") == before


def test_a_receipt_matching_the_one_we_recorded_is_not_an_anomaly(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    park(ac)
    ac.execute(
        "UPDATE actions SET status = 'SENT', receipt_id = 'r-4' WHERE action_id = 'act-0004'"
    )
    pages = {
        None: {"receipts": [receipt_json(4, receipt_id="r-4")], "next": "c1"},
        "c1": {"receipts": [], "next": "c1"},
    }
    run_pass(ac, SentScript(pages))
    assert anomalies(captured_log) == []


def test_a_receipt_for_an_unknown_action_logs_unknown_action(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    park(ac)
    pages = {
        None: {"receipts": [receipt_json(99, action_id="act-nope")], "next": "c1"},
        "c1": {"receipts": [], "next": "c1"},
    }
    run_pass(ac, SentScript(pages))
    (found,) = anomalies(captured_log)
    assert (found["event"], found["action_id"], found["receipt_id"]) == (
        "unknown_action",
        "act-nope",
        "r-99",
    )
    assert ac.execute("SELECT count(*) FROM actions").fetchone() == (6,)


def test_each_anomaly_is_logged_once_per_pass_and_not_again_by_later_passes(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    park(ac)
    pages = {
        None: {
            "receipts": [
                receipt_json(2, receipt_id="r-a"),
                receipt_json(2, receipt_id="r-b"),
                receipt_json(3, recipient="x@example.test"),
                receipt_json(99, action_id="act-nope"),
            ],
            "next": "c1",
        },
        "c1": {"receipts": [], "next": "c1"},
    }
    run_pass(ac, SentScript(pages))
    first = sorted(a["event"] for a in anomalies(captured_log))
    assert first == ["duplicate_send", "recipient_mismatch", "unknown_action"]
    park(ac)  # another unknown outcome: another pass, reading from the stored cursor
    run_pass(ac, SentScript({"c1": {"receipts": [], "next": "c1"}}))
    assert sorted(a["event"] for a in anomalies(captured_log)) == first  # nothing new


def test_anomalies_found_in_a_pass_that_later_failed_are_still_logged_once(
    ac: psycopg.Connection, ids: list[str], captured_log: io.StringIO
) -> None:
    import httpx

    park(ac)
    pages = {
        None: {"receipts": [receipt_json(99, action_id="act-nope")], "next": "c1"},
        "c1": httpx.Response(500),
    }
    run_pass(ac, SentScript(pages))
    assert [a["event"] for a in anomalies(captured_log)] == ["unknown_action"]
