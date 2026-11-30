"""State transitions T1-T7 (architecture section 3).

Every transition is one guarded `UPDATE` plus one `action_history` insert, in one transaction.
A transition returns whether its guard matched; when it did not, nothing was
written for that action (the caller logs `stale_result`). Transitions out of `SENDING` made by the
sending worker are guarded by its `lease_token`.

Connections are used in autocommit mode: each function opens its own explicit transaction block
(`conn.transaction()`), except `t1_claim`, which the cooldown gate calls inside its own block.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

import psycopg

_HISTORY_COLUMNS = (
    "action_id, attempt_number, from_status, to_status, transition, outcome, worker_id, "
    "http_status, receipt_id, detail"
)
_CLEAR_LEASE = "lease_owner = NULL, lease_token = NULL, lease_until = NULL, updated_at = now()"
_GUARD = "action_id = %(action_id)s AND status = 'SENDING' AND lease_token = %(lease_token)s"
MAX_ATTEMPTS_REASON = "max attempts exceeded"


@dataclass(frozen=True)
class Claim:
    action_id: str
    recipient: str
    body: str
    attempt_count: int
    lease_token: uuid.UUID


def backoff_s(attempt: int, base_s: float, max_s: float) -> float:
    """Delay after a 500 on the given claim number: min(base * 2^(attempt-1), max)."""
    exponent = min(max(attempt, 1) - 1, 60)
    return float(min(base_s * 2.0**exponent, max_s))


# --- T1 ----------------------------------------------------------------------------------------

_CLAIM_SQL = (
    """
WITH candidate AS (
    SELECT a.action_id
    FROM actions a
    WHERE a.status = 'PENDING'
      AND a.next_attempt_at <= now()
      AND NOT EXISTS (SELECT 1 FROM provider_receipts r WHERE r.action_id = a.action_id)
    ORDER BY a.next_attempt_at, a.action_id
    LIMIT 1
    FOR UPDATE OF a SKIP LOCKED
),
claimed AS (
    UPDATE actions
    SET status = 'SENDING',
        attempt_count = attempt_count + 1,
        lease_owner = %(worker_id)s,
        lease_token = %(lease_token)s,
        lease_until = now() + make_interval(secs => %(lease_s)s),
        updated_at = now()
    FROM candidate
    WHERE actions.action_id = candidate.action_id
    RETURNING actions.action_id, actions.recipient, actions.body, actions.attempt_count
),
logged AS (
    INSERT INTO action_history ("""
    + _HISTORY_COLUMNS
    + """)
    SELECT action_id, attempt_count, 'PENDING', 'SENDING', 'T1', 'CLAIMED', %(worker_id)s,
           NULL, NULL, NULL
    FROM claimed
)
SELECT action_id, recipient, body, attempt_count FROM claimed
"""
)


def t1_claim(conn: psycopg.Connection, *, worker_id: str, lease_s: float) -> Claim | None:
    """PENDING -> SENDING for the next claimable action, or None if there is none.

    Claimable: `next_attempt_at <= now()`, no mirrored receipt, and not locked by another
    transaction (SKIP LOCKED). The cooldown check belongs to the gate, which calls this inside the
    transaction that holds the `provider_state` lock.
    """
    token = uuid.uuid4()
    with conn.transaction():
        row = conn.execute(
            _CLAIM_SQL, {"worker_id": worker_id, "lease_token": token, "lease_s": lease_s}
        ).fetchone()
    if row is None:
        return None
    return Claim(row[0], row[1], row[2], row[3], token)


# --- transitions out of SENDING, guarded by the lease token ------------------------------------


def _leased(
    conn: psycopg.Connection,
    *,
    action_id: str,
    lease_token: uuid.UUID,
    worker_id: str,
    to_status: str,
    transition: str,
    outcome: str,
    set_clause: str,
    http_status: int | None = None,
    receipt_id: str | None = None,
    detail: str | None = None,
    extra_guard: str = "",
    params: dict[str, Any] | None = None,
) -> bool:
    """A guarded UPDATE out of SENDING plus its history row, as one statement."""
    sql = f"""
    WITH moved AS (
        UPDATE actions
        SET status = %(to_status)s, {set_clause}, {_CLEAR_LEASE}
        WHERE {_GUARD} {extra_guard}
        RETURNING action_id, attempt_count
    )
    INSERT INTO action_history ({_HISTORY_COLUMNS})
    SELECT action_id, attempt_count, 'SENDING', %(to_status)s, %(transition)s, %(outcome)s,
           %(worker_id)s, %(http_status)s, %(receipt_id)s, %(detail)s
    FROM moved
    """
    values = {
        "action_id": action_id,
        "lease_token": lease_token,
        "worker_id": worker_id,
        "to_status": to_status,
        "transition": transition,
        "outcome": outcome,
        "http_status": http_status,
        "receipt_id": receipt_id,
        "detail": detail,
        **(params or {}),
    }
    return conn.execute(sql, values).rowcount == 1


def t2_complete(
    conn: psycopg.Connection,
    *,
    action_id: str,
    lease_token: uuid.UUID,
    worker_id: str,
    receipt_id: str,
    http_status: int = 200,
) -> bool:
    """T2, SENDING -> SENT: the provider answered `200` with a valid receipt_id."""
    with conn.transaction():
        return _leased(
            conn,
            action_id=action_id,
            lease_token=lease_token,
            worker_id=worker_id,
            to_status="SENT",
            transition="T2",
            outcome="OK",
            set_clause="receipt_id = %(receipt_id)s",
            http_status=http_status,
            receipt_id=receipt_id,
        )


def extend_cooldown(conn: psycopg.Connection, retry_after_s: float) -> None:
    """A `429`: the shared window now lasts at least `retry_after_s` more; it is never shortened.

    Locks `provider_state`, which comes first in any transaction that also
    touches `actions`.
    """
    with conn.transaction():
        conn.execute(
            "UPDATE provider_state SET updated_at = now(), "
            "cooldown_until = greatest(cooldown_until, now() + make_interval(secs => %s))",
            [retry_after_s],
        )


def t3_rate_limited(
    conn: psycopg.Connection,
    *,
    action_id: str,
    lease_token: uuid.UUID,
    worker_id: str,
    retry_after_s: float,
    max_attempts: int,
) -> str | None:
    """A `429`: extend the shared cooldown, then T3 (back to PENDING) or T5 at MAX_ATTEMPTS.

    Locks `provider_state` first. The cooldown is extended with `greatest()`
    even when the lease guard fails: the `429` is a fact about the provider, not about our lease.
    Returns "T3", "T5", or None when the guard matched nothing (a stale result).
    """
    common: dict[str, Any] = {
        "action_id": action_id,
        "lease_token": lease_token,
        "worker_id": worker_id,
        "http_status": 429,
        "params": {"max_attempts": max_attempts},
    }
    with conn.transaction():
        extend_cooldown(conn, retry_after_s)
        if _leased(
            conn,
            to_status="PENDING",
            transition="T3",
            outcome="RATE_LIMITED",
            set_clause="next_attempt_at = (SELECT cooldown_until FROM provider_state)",
            detail=f"retry_after={retry_after_s:g}s",
            extra_guard="AND attempt_count < %(max_attempts)s",
            **common,
        ):
            return "T3"
        if _exhausted(conn, outcome_detail="last response: 429", **common):
            return "T5"
        return None


def t4_server_error(
    conn: psycopg.Connection,
    *,
    action_id: str,
    lease_token: uuid.UUID,
    worker_id: str,
    backoff_s: float,
    max_attempts: int,
) -> str | None:
    """A `500`: T4 (back to PENDING after `backoff_s`) or T5 at MAX_ATTEMPTS. None if stale."""
    common: dict[str, Any] = {
        "action_id": action_id,
        "lease_token": lease_token,
        "worker_id": worker_id,
        "http_status": 500,
        "params": {"max_attempts": max_attempts, "backoff_s": backoff_s},
    }
    with conn.transaction():
        if _leased(
            conn,
            to_status="PENDING",
            transition="T4",
            outcome="SERVER_ERROR",
            set_clause="next_attempt_at = now() + make_interval(secs => %(backoff_s)s)",
            detail=f"backoff={backoff_s:g}s",
            extra_guard="AND attempt_count < %(max_attempts)s",
            **common,
        ):
            return "T4"
        if _exhausted(conn, outcome_detail="last response: 500", **common):
            return "T5"
        return None


def _exhausted(
    conn: psycopg.Connection,
    *,
    action_id: str,
    lease_token: uuid.UUID,
    worker_id: str,
    http_status: int,
    params: dict[str, Any],
    outcome_detail: str,
) -> bool:
    """T5 for a retryable outcome once `attempt_count >= MAX_ATTEMPTS`."""
    return _leased(
        conn,
        action_id=action_id,
        lease_token=lease_token,
        worker_id=worker_id,
        to_status="FAILED",
        transition="T5",
        outcome="MAX_ATTEMPTS",
        set_clause="failure_reason = %(failure_reason)s",
        http_status=http_status,
        detail=outcome_detail,
        extra_guard="AND attempt_count >= %(max_attempts)s",
        params={**params, "failure_reason": MAX_ATTEMPTS_REASON},
    )


def t5_reject(
    conn: psycopg.Connection,
    *,
    action_id: str,
    lease_token: uuid.UUID,
    worker_id: str,
    http_status: int,
    detail: str | None,
) -> bool:
    """T5, SENDING -> FAILED: a `4xx` other than `429`."""
    with conn.transaction():
        return _leased(
            conn,
            action_id=action_id,
            lease_token=lease_token,
            worker_id=worker_id,
            to_status="FAILED",
            transition="T5",
            outcome="REJECTED",
            set_clause="failure_reason = %(failure_reason)s",
            http_status=http_status,
            detail=detail,
            params={"failure_reason": f"rejected by the provider (HTTP {http_status})"},
        )


def t6_unknown(
    conn: psycopg.Connection,
    *,
    action_id: str,
    lease_token: uuid.UUID,
    worker_id: str,
    outcome: str,
    http_status: int | None,
    detail: str | None,
) -> bool:
    """T6, SENDING -> RECONCILING: the outcome is unknown, the provider may have sent."""
    with conn.transaction():
        return _leased(
            conn,
            action_id=action_id,
            lease_token=lease_token,
            worker_id=worker_id,
            to_status="RECONCILING",
            transition="T6",
            outcome=outcome,
            set_clause="reconcile_after = now()",
            http_status=http_status,
            detail=detail,
        )


# --- T7 ----------------------------------------------------------------------------------------

_EXPIRE_SQL = (
    """
WITH due AS (
    SELECT action_id FROM actions
    WHERE status = 'SENDING' AND lease_until < now()
    ORDER BY action_id
    FOR UPDATE SKIP LOCKED
),
expired AS (
    UPDATE actions a
    SET status = 'RECONCILING', reconcile_after = now(), """
    + _CLEAR_LEASE
    + """
    FROM due
    WHERE a.action_id = due.action_id
    RETURNING a.action_id, a.attempt_count
)
INSERT INTO action_history ("""
    + _HISTORY_COLUMNS
    + """)
SELECT action_id, attempt_count, 'SENDING', 'RECONCILING', 'T7', 'LEASE_EXPIRED', %(worker_id)s,
       NULL, NULL, NULL
FROM expired
RETURNING action_id
"""
)


def t7_expire_leases(conn: psycopg.Connection, *, worker_id: str) -> list[str]:
    """T7, SENDING -> RECONCILING for every action whose lease has expired (any worker).

    Clearing the token makes a late result from the old owner a stale no-op. Rows another
    transaction is already moving are skipped: whoever holds them is expiring them.
    """
    with conn.transaction():
        rows = conn.execute(_EXPIRE_SQL, {"worker_id": worker_id}).fetchall()
    return sorted(row[0] for row in rows)


# --- T8-T10: resolving RECONCILING actions from the mirror (architecture section 5) ------------

_T8_SQL = (
    """
WITH hit AS (
    SELECT a.action_id,
           (SELECT r.receipt_id FROM provider_receipts r
             WHERE r.action_id = a.action_id ORDER BY r.seq LIMIT 1) AS receipt_id
    FROM actions a
    WHERE a.status = 'RECONCILING'
    ORDER BY a.action_id
    FOR UPDATE OF a SKIP LOCKED
),
moved AS (
    UPDATE actions a
    SET status = 'SENT', receipt_id = hit.receipt_id, reconcile_after = NULL, updated_at = now()
    FROM hit
    WHERE a.action_id = hit.action_id AND hit.receipt_id IS NOT NULL
    RETURNING a.action_id, a.attempt_count, a.receipt_id
)
INSERT INTO action_history ("""
    + _HISTORY_COLUMNS
    + """)
SELECT action_id, attempt_count, 'RECONCILING', 'SENT', 'T8', 'RECEIPT_FOUND', %(worker_id)s,
       NULL, receipt_id, NULL
FROM moved
RETURNING action_id
"""
)

_ABSENT_CANDIDATES = """
    SELECT a.action_id
    FROM actions a, provider_state s
    WHERE a.status = 'RECONCILING'
      AND a.attempt_count {attempts_op} %(max_attempts)s
      AND a.reconcile_after < s.synced_through
      AND NOT EXISTS (SELECT 1 FROM provider_receipts r WHERE r.action_id = a.action_id)
    ORDER BY a.action_id
    FOR UPDATE OF a SKIP LOCKED
"""

_T9_SQL = (
    "WITH due AS ("
    + _ABSENT_CANDIDATES.format(attempts_op="<")
    + """),
moved AS (
    UPDATE actions a
    SET status = 'PENDING', reconcile_after = NULL, next_attempt_at = now(), updated_at = now()
    FROM due
    WHERE a.action_id = due.action_id
    RETURNING a.action_id, a.attempt_count
)
INSERT INTO action_history ("""
    + _HISTORY_COLUMNS
    + """)
SELECT action_id, attempt_count, 'RECONCILING', 'PENDING', 'T9', 'PROVEN_ABSENT', %(worker_id)s,
       NULL, NULL, NULL
FROM moved
RETURNING action_id
"""
)

_T10_SQL = (
    "WITH due AS ("
    + _ABSENT_CANDIDATES.format(attempts_op=">=")
    + """),
moved AS (
    UPDATE actions a
    SET status = 'FAILED', reconcile_after = NULL, failure_reason = %(reason)s, updated_at = now()
    FROM due
    WHERE a.action_id = due.action_id
    RETURNING a.action_id, a.attempt_count
)
INSERT INTO action_history ("""
    + _HISTORY_COLUMNS
    + """)
SELECT action_id, attempt_count, 'RECONCILING', 'FAILED', 'T10', 'MAX_ATTEMPTS', %(worker_id)s,
       NULL, NULL, 'proven absent'
FROM moved
RETURNING action_id
"""
)


def t8_receipt_found(conn: psycopg.Connection, *, worker_id: str) -> list[str]:
    """T8, RECONCILING -> SENT for every action that has a mirrored receipt (the lowest seq)."""
    with conn.transaction():
        rows = conn.execute(_T8_SQL, {"worker_id": worker_id}).fetchall()
    return sorted(row[0] for row in rows)


def t9_proven_absent(conn: psycopg.Connection, *, worker_id: str, max_attempts: int) -> list[str]:
    """T9, RECONCILING -> PENDING: no receipt, and a complete read of `/sent` began after the
    request ended (`reconcile_after < synced_through`). Attempts remain (`< MAX_ATTEMPTS`).
    """
    with conn.transaction():
        rows = conn.execute(
            _T9_SQL, {"worker_id": worker_id, "max_attempts": max_attempts}
        ).fetchall()
    return sorted(row[0] for row in rows)


def t10_exhausted(conn: psycopg.Connection, *, worker_id: str, max_attempts: int) -> list[str]:
    """T10, RECONCILING -> FAILED: proven absent as for T9, but attempts are exhausted."""
    with conn.transaction():
        rows = conn.execute(
            _T10_SQL,
            {
                "worker_id": worker_id,
                "max_attempts": max_attempts,
                "reason": MAX_ATTEMPTS_REASON,
            },
        ).fetchall()
    return sorted(row[0] for row in rows)
