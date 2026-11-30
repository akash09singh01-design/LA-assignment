"""Seeding: architecture section 7. Real PostgreSQL, one fresh database per test."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import psycopg
import pytest

from dispatcher import seed
from scripts import generate_actions as gen


def write_seed(path: Path, data: Any) -> Path:
    path.write_text(json.dumps(data))
    return path


def good(n: int) -> list[dict[str, str]]:
    return gen.generate(n, 42)


def counts(url: str) -> tuple[int, int, int]:
    with psycopg.connect(url) as conn:
        row = conn.execute(
            "SELECT (SELECT count(*) FROM actions), (SELECT count(*) FROM action_history), "
            "(SELECT count(*) FROM provider_state)"
        ).fetchone()
    assert row is not None
    return row


def run_seed(url: str, path: Path) -> seed.SeedResult:
    with psycopg.connect(url) as conn:
        return seed.seed(conn, path)


def test_loads_500_pending_actions_each_with_one_seed_history_row(
    empty_db_url: str, tmp_path: Path
) -> None:
    path = write_seed(tmp_path / "actions.json", good(500))
    result = run_seed(empty_db_url, path)
    assert (result.inserted, result.total) == (500, 500)
    with psycopg.connect(empty_db_url) as conn:
        statuses = conn.execute("SELECT DISTINCT status, attempt_count FROM actions").fetchall()
        assert statuses == [("PENDING", 0)]
        per_action = conn.execute(
            "SELECT count(*), count(DISTINCT action_id) FROM action_history"
        ).fetchone()
        assert per_action == (500, 500)
        rows = conn.execute(
            "SELECT DISTINCT from_status, to_status, transition, attempt_number FROM action_history"
        ).fetchall()
        assert rows == [(None, "PENDING", "SEED", 0)]


def test_payload_is_stored_as_given(db_url: str, tmp_path: Path) -> None:
    entries = good(3)
    run_seed(db_url, write_seed(tmp_path / "a.json", entries))
    with psycopg.connect(db_url) as conn:
        rows = conn.execute("SELECT action_id, recipient, body FROM actions ORDER BY 1").fetchall()
    assert rows == [(e["id"], e["recipient"], e["body"]) for e in entries]


def test_running_twice_changes_nothing(empty_db_url: str, tmp_path: Path) -> None:
    path = write_seed(tmp_path / "actions.json", good(500))
    run_seed(empty_db_url, path)
    with psycopg.connect(empty_db_url) as conn:
        before = conn.execute("SELECT max(history_id) FROM action_history").fetchone()
    second = run_seed(empty_db_url, path)
    assert (second.inserted, second.total) == (0, 500)
    assert counts(empty_db_url) == (500, 500, 1)
    with psycopg.connect(empty_db_url) as conn:
        assert conn.execute("SELECT max(history_id) FROM action_history").fetchone() == before


def test_inserts_the_provider_state_row_once(empty_db_url: str, tmp_path: Path) -> None:
    path = write_seed(tmp_path / "actions.json", good(5))
    run_seed(empty_db_url, path)
    run_seed(empty_db_url, path)
    run_seed(empty_db_url, path)
    assert counts(empty_db_url)[2] == 1


def test_creates_the_schema_when_the_database_is_empty(empty_db_url: str, tmp_path: Path) -> None:
    run_seed(empty_db_url, write_seed(tmp_path / "a.json", good(2)))
    assert counts(empty_db_url) == (2, 2, 1)


def test_new_entries_are_added_and_existing_ones_left_alone(db_url: str, tmp_path: Path) -> None:
    entries = good(5)
    run_seed(db_url, write_seed(tmp_path / "a.json", entries[:3]))
    edited = [{**entries[0], "body": "changed"}, *entries[1:]]
    result = run_seed(db_url, write_seed(tmp_path / "b.json", edited))
    assert (result.inserted, result.total) == (2, 5)
    assert counts(db_url) == (5, 5, 1)
    with psycopg.connect(db_url) as conn:
        body = conn.execute("SELECT body FROM actions WHERE action_id = %s", [entries[0]["id"]])
        assert body.fetchone() == (entries[0]["body"],)


def entry(**overrides: Any) -> dict[str, Any]:
    return {**{"id": "act-9", "recipient": "x@example.test", "body": "hi"}, **overrides}


@pytest.mark.parametrize(
    ("case", "data", "needle"),
    [
        ("missing body", [*good(2), {"id": "act-9", "recipient": "x@example.test"}], "[2]"),
        ("missing id", [{"recipient": "x@example.test", "body": "hi"}], "[0]"),
        ("empty recipient", [*good(1), entry(recipient="")], "[1]"),
        ("empty id", [entry(id="")], "[0]"),
        ("integer body", [*good(1), entry(body=5)], "[1]"),
        ("null recipient", [entry(recipient=None)], "[0]"),
        ("list id", [entry(id=["a"])], "[0]"),
        ("entry is not an object", [*good(3), "act-9"], "[3]"),
        ("duplicate id", [*good(2), entry(id="act-0001")], "act-0001"),
        ("top level is an object", {"actions": good(2)}, "list"),
        ("top level is a string", "nope", "list"),
    ],
)
def test_invalid_seed_file_is_rejected_and_nothing_is_inserted(
    db_url: str, tmp_path: Path, case: str, data: Any, needle: str
) -> None:
    path = write_seed(tmp_path / "bad.json", data)
    with pytest.raises(seed.SeedError) as exc:
        run_seed(db_url, path)
    assert needle in str(exc.value), case
    assert counts(db_url) == (0, 0, 0)


def test_invalid_json_is_rejected(db_url: str, tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_text("[{")
    with pytest.raises(seed.SeedError, match="bad.json"):
        run_seed(db_url, path)
    assert counts(db_url) == (0, 0, 0)


def test_missing_seed_file_is_rejected(db_url: str, tmp_path: Path) -> None:
    with pytest.raises(seed.SeedError, match="nope.json"):
        run_seed(db_url, tmp_path / "nope.json")


def test_invalid_file_on_a_second_run_changes_nothing(db_url: str, tmp_path: Path) -> None:
    run_seed(db_url, write_seed(tmp_path / "a.json", good(3)))
    with pytest.raises(seed.SeedError):
        run_seed(db_url, write_seed(tmp_path / "b.json", [*good(5), entry(body="")]))
    assert counts(db_url) == (3, 3, 1)


def test_main_reports_what_it_did_and_honours_seed_file(
    empty_db_url: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = write_seed(tmp_path / "custom.json", good(7))
    env = {"DATABASE_URL": empty_db_url, "PROVIDER_URL": "http://unused", "SEED_FILE": str(path)}
    assert seed.main(env) == 0
    first = capsys.readouterr().out
    assert "7" in first and "nothing changed" not in first
    assert seed.main(env) == 0
    assert "nothing changed" in capsys.readouterr().out
    assert counts(empty_db_url) == (7, 7, 1)


def test_main_fails_with_a_message_on_a_bad_seed_file(
    db_url: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = write_seed(tmp_path / "bad.json", {"not": "a list"})
    env = {"DATABASE_URL": db_url, "PROVIDER_URL": "http://unused", "SEED_FILE": str(path)}
    assert seed.main(env) == 1
    assert "list" in capsys.readouterr().err
    assert counts(db_url) == (0, 0, 0)


def test_main_fails_with_a_message_on_bad_configuration(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert seed.main({"PROVIDER_URL": "http://unused"}) == 1
    assert "DATABASE_URL" in capsys.readouterr().err
