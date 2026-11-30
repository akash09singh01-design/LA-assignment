"""Schema: schema.md section 1. Real PostgreSQL, one fresh database per test."""

from __future__ import annotations

import uuid
from typing import Any

import psycopg
import pytest
from psycopg import errors

from dispatcher import db

LEASE = {"lease_token": str(uuid.uuid4()), "lease_owner": "w-1", "lease_until": "now()"}


def insert_action(conn: psycopg.Connection, **overrides: Any) -> None:
    """Insert an action; values given as the string 'now()' are sent as SQL expressions."""
    cols: dict[str, Any] = {"action_id": "act-1", "recipient": "a@example.test", "body": "hi"}
    cols.update(overrides)
    names = ", ".join(cols)
    marks = ", ".join("now()" if v == "now()" else "%s" for v in cols.values())
    params = [v for v in cols.values() if v != "now()"]
    conn.execute(f"INSERT INTO actions ({names}) VALUES ({marks})", params)  # type: ignore[arg-type]


def catalog(conn: psycopg.Connection) -> list[Any]:
    columns = conn.execute(
        "SELECT table_name, column_name, data_type, is_nullable, column_default "
        "FROM information_schema.columns WHERE table_schema = 'public' ORDER BY 1, 2"
    ).fetchall()
    constraints = conn.execute(
        "SELECT conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
        "FROM pg_constraint WHERE connamespace = 'public'::regnamespace ORDER BY 1, 2"
    ).fetchall()
    indexes = conn.execute(
        "SELECT tablename, indexname, indexdef FROM pg_indexes "
        "WHERE schemaname = 'public' ORDER BY 1, 2"
    ).fetchall()
    return [columns, constraints, indexes]


def test_applying_the_schema_twice_changes_nothing(conn: psycopg.Connection) -> None:
    insert_action(conn)
    conn.commit()
    before = catalog(conn)
    db.apply_schema(conn)
    conn.commit()
    assert catalog(conn) == before
    assert conn.execute("SELECT count(*) FROM actions").fetchone() == (1,)


def test_all_four_tables_exist(conn: psycopg.Connection) -> None:
    rows = conn.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1"
    ).fetchall()
    assert [r[0] for r in rows] == [
        "action_history",
        "actions",
        "provider_receipts",
        "provider_state",
    ]


@pytest.mark.parametrize(
    ("case", "values", "constraint"),
    [
        ("sending without lease columns", {"status": "SENDING"}, "lease_iff_sending"),
        ("lease columns outside sending", {"status": "PENDING", **LEASE}, "lease_iff_sending"),
        (
            "sending with a token but no owner or expiry",
            {"status": "SENDING", "lease_token": LEASE["lease_token"]},
            "lease_columns_together",
        ),
        (
            "lease owner alone",
            {"status": "PENDING", "lease_owner": "w-1"},
            "lease_columns_together",
        ),
        (
            "reconciling without reconcile_after",
            {"status": "RECONCILING"},
            "reconcile_after_iff_reconciling",
        ),
        (
            "reconcile_after outside reconciling",
            {"status": "PENDING", "reconcile_after": "now()"},
            "reconcile_after_iff_reconciling",
        ),
        ("sent without receipt_id", {"status": "SENT"}, "receipt_iff_sent"),
        ("receipt_id outside sent", {"status": "PENDING", "receipt_id": "r-1"}, "receipt_iff_sent"),
        ("failed without failure_reason", {"status": "FAILED"}, "reason_iff_failed"),
        (
            "failure_reason outside failed",
            {"status": "PENDING", "failure_reason": "boom"},
            "reason_iff_failed",
        ),
        ("unknown status", {"status": "BOGUS"}, "actions_status_check"),
    ],
)
def test_check_constraint_rejects_violation(
    conn: psycopg.Connection, case: str, values: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(errors.CheckViolation) as exc:
        insert_action(conn, **values)
    assert exc.value.diag.constraint_name == constraint, case


def test_check_constraints_also_guard_updates(conn: psycopg.Connection) -> None:
    insert_action(conn)
    with pytest.raises(errors.CheckViolation):
        conn.execute("UPDATE actions SET status = 'SENDING'")


def test_receipt_id_is_unique_across_actions(conn: psycopg.Connection) -> None:
    insert_action(conn, action_id="act-1", status="SENT", receipt_id="r-1")
    with pytest.raises(errors.UniqueViolation):
        insert_action(conn, action_id="act-2", status="SENT", receipt_id="r-1")


def test_provider_state_accepts_only_one_row(conn: psycopg.Connection) -> None:
    conn.execute("INSERT INTO provider_state DEFAULT VALUES")
    row = conn.execute(
        "SELECT id, cooldown_until = '-infinity', sent_cursor, synced_through = '-infinity' "
        "FROM provider_state"
    ).fetchone()
    assert row == (True, True, None, True)
    conn.commit()
    with pytest.raises(errors.UniqueViolation):
        conn.execute("INSERT INTO provider_state DEFAULT VALUES")


def test_provider_state_rejects_id_false(conn: psycopg.Connection) -> None:
    with pytest.raises(errors.CheckViolation):
        conn.execute("INSERT INTO provider_state (id) VALUES (FALSE)")


def test_action_history_requires_an_existing_action(conn: psycopg.Connection) -> None:
    with pytest.raises(errors.ForeignKeyViolation):
        conn.execute(
            "INSERT INTO action_history (action_id, attempt_number, to_status, transition) "
            "VALUES ('nope', 0, 'PENDING', 'SEED')"
        )


def state(conn: psycopg.Connection) -> dict[str, Any]:
    cur = conn.execute(
        "SELECT status, attempt_count, lease_owner, lease_token, lease_until, reconcile_after, "
        "receipt_id, failure_reason FROM actions WHERE action_id = 'act-1'"
    )
    row = cur.fetchone()
    assert row is not None
    return dict(zip([c.name for c in cur.description or []], row, strict=True))


def test_valid_lifecycle_sets_and_clears_the_right_columns(conn: psycopg.Connection) -> None:
    insert_action(conn)
    s = state(conn)
    assert s["status"] == "PENDING" and s["attempt_count"] == 0

    # T1: PENDING -> SENDING
    conn.execute(
        "UPDATE actions SET status = 'SENDING', attempt_count = attempt_count + 1, "
        "lease_owner = 'w-1', lease_token = %s, lease_until = now() + interval '15 seconds' "
        "WHERE action_id = 'act-1' AND status = 'PENDING'",
        [uuid.uuid4()],
    )
    s = state(conn)
    assert (s["status"], s["attempt_count"], s["lease_owner"]) == ("SENDING", 1, "w-1")
    assert s["lease_token"] is not None and s["lease_until"] is not None

    # T6: SENDING -> RECONCILING
    conn.execute(
        "UPDATE actions SET status = 'RECONCILING', lease_owner = NULL, lease_token = NULL, "
        "lease_until = NULL, reconcile_after = now() WHERE action_id = 'act-1'"
    )
    s = state(conn)
    assert s["status"] == "RECONCILING" and s["reconcile_after"] is not None
    assert s["lease_token"] is None and s["lease_owner"] is None and s["lease_until"] is None

    # T9: RECONCILING -> PENDING
    conn.execute(
        "UPDATE actions SET status = 'PENDING', reconcile_after = NULL, next_attempt_at = now() "
        "WHERE action_id = 'act-1'"
    )
    s = state(conn)
    assert s["status"] == "PENDING" and s["reconcile_after"] is None and s["attempt_count"] == 1

    # T1 again
    conn.execute(
        "UPDATE actions SET status = 'SENDING', attempt_count = attempt_count + 1, "
        "lease_owner = 'w-2', lease_token = %s, lease_until = now() + interval '15 seconds' "
        "WHERE action_id = 'act-1'",
        [uuid.uuid4()],
    )
    assert state(conn)["attempt_count"] == 2

    # T2: SENDING -> SENT
    conn.execute(
        "UPDATE actions SET status = 'SENT', lease_owner = NULL, lease_token = NULL, "
        "lease_until = NULL, receipt_id = 'r-1' WHERE action_id = 'act-1'"
    )
    s = state(conn)
    assert (s["status"], s["receipt_id"], s["attempt_count"]) == ("SENT", "r-1", 2)
    assert s["lease_token"] is None and s["lease_until"] is None
    conn.commit()


def test_valid_failure_path(conn: psycopg.Connection) -> None:
    insert_action(conn, status="FAILED", failure_reason="max attempts exceeded")
    assert state(conn)["failure_reason"] == "max attempts exceeded"
