"""Reconciliation (architecture section 5): resolve `RECONCILING` actions.

One pass, by whichever worker takes the advisory lock:
1. Read `pass_started_at` from the database.
2. Repeat: pass the cooldown gate, `GET /sent` from the stored cursor, and in one transaction
   mirror the page's receipts and advance the cursor. Stop at a page with no receipts.
3. Only then, in one transaction: `synced_through = pass_started_at`, then T8, T9 and T10.

Any provider error ends the pass early. Committed pages stay (the next pass resumes from the
cursor), `synced_through` does not move, and nothing is resolved: absence is only ever proven by a
read that reached the end of `/sent` after the request in question had ended.

Anomalies in newly mirrored receipts are logged and never acted on.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import psycopg

from dispatcher import gate, log
from dispatcher import transitions as tr
from dispatcher.provider import Provider, SentError, SentPage

RECONCILE_LOCK_KEY = 7_204_401_002  # arbitrary; one reconciler pass at a time, across workers

_INSERT_RECEIPTS = """
INSERT INTO provider_receipts (receipt_id, action_id, recipient, sent_at)
SELECT receipt_id, action_id, recipient, sent_at
FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[])
     WITH ORDINALITY AS page(receipt_id, action_id, recipient, sent_at, position)
ORDER BY position
ON CONFLICT (receipt_id) DO NOTHING
RETURNING seq
"""

_ANOMALY_SQL = """
SELECT r.receipt_id, r.action_id, r.recipient,
       a.action_id IS NULL, a.recipient, a.status, a.receipt_id,
       EXISTS (SELECT 1 FROM provider_receipts p WHERE p.action_id = r.action_id AND p.seq < r.seq)
FROM provider_receipts r
LEFT JOIN actions a ON a.action_id = r.action_id
WHERE r.seq = ANY(%s)
ORDER BY r.seq
"""


@dataclass
class PassResult:
    ran: bool  # False: nothing to reconcile, or another worker holds the lock
    locked_out: bool = False  # another worker is running a pass
    complete: bool = False  # the end of /sent was reached and T8-T10 were applied
    pages: int = 0
    new_receipts: int = 0
    t8: list[str] = field(default_factory=list)
    t9: list[str] = field(default_factory=list)
    t10: list[str] = field(default_factory=list)
    error: str | None = None  # why the pass ended early (an outcome name, or "STOPPING")


MIN_PASS_AGE_S = 3.0  # a pass starts once the oldest unresolved action is this old (batching)

_DUE_SQL = """
SELECT EXISTS (
           SELECT 1 FROM actions
           WHERE status = 'RECONCILING'
             AND reconcile_after <= now() - make_interval(secs => %s)
       )
       AND COALESCE((SELECT cooldown_until <= now() FROM provider_state), false)
"""


def pass_due(conn: psycopg.Connection, min_age_s: float) -> bool:
    """Should a worker start a pass now? Provider requests are the scarce resource (each one risks
    a `429` window that stalls every worker), so a pass is attempted only when it can help:

    - an action has been `RECONCILING` for at least `min_age_s`, so unknown outcomes that arrive
      close together share one pass (a pass resolves every action parked before it started, young
      ones too); and
    - no cooldown is open: a pass started inside one would only wait at the gate, holding the
      reconciler lock, and fire its request together with the sends at the window's end.
    """
    row = conn.execute(_DUE_SQL, [min_age_s]).fetchone()
    return bool(row and row[0])


class PassBackoff:
    """Back off before retrying an aborted pass: the T4 formula, per worker, bounded.

    Each retry is another provider request that can open a `429` window, so a pass that failed
    is not retried at once. A complete pass resets the delay.
    """

    def __init__(
        self, base_s: float, max_s: float, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._base_s = base_s
        self._max_s = max_s
        self._clock = clock
        self._failures = 0
        self._not_before = 0.0

    def ready(self) -> bool:
        return self._clock() >= self._not_before

    def record(self, result: PassResult) -> None:
        if not result.ran or result.error == "STOPPING":
            return
        if result.complete:
            self._failures = 0
            self._not_before = 0.0
            return
        self._failures += 1
        self._not_before = self._clock() + tr.backoff_s(self._failures, self._base_s, self._max_s)


def needs_pass(conn: psycopg.Connection) -> bool:
    """Is any action `RECONCILING`? Each one needs a complete read that began after it parked."""
    row = conn.execute(
        "SELECT EXISTS (SELECT 1 FROM actions WHERE status = 'RECONCILING')"
    ).fetchone()
    return bool(row and row[0])


def run_pass(
    conn: psycopg.Connection,
    provider: Provider,
    *,
    worker_id: str,
    max_attempts: int,
    wait: Callable[[float], None] = time.sleep,
    should_stop: Callable[[], bool] = lambda: False,
) -> PassResult:
    """Run one reconciliation pass if there is work and no other worker is running one."""
    if not needs_pass(conn):
        return PassResult(ran=False)
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", [RECONCILE_LOCK_KEY]).fetchone()
    if not (row and row[0]):
        return PassResult(ran=False, locked_out=True)
    try:
        if not needs_pass(conn):  # another worker finished a pass while we were taking the lock
            return PassResult(ran=False)
        return _pass(conn, provider, worker_id, max_attempts, wait, should_stop)
    finally:
        try:
            conn.execute("SELECT pg_advisory_unlock(%s)", [RECONCILE_LOCK_KEY])
        except psycopg.Error:
            pass  # a dead session has already lost the lock


def _pass(
    conn: psycopg.Connection,
    provider: Provider,
    worker_id: str,
    max_attempts: int,
    wait: Callable[[float], None],
    should_stop: Callable[[], bool],
) -> PassResult:
    result = PassResult(ran=True)
    started = _one(conn.execute("SELECT now()"))
    cursor: str | None = _one(conn.execute("SELECT sent_cursor FROM provider_state"))

    while True:
        if should_stop():
            return _ended_early(result, worker_id, "STOPPING", None)
        gate.run(conn, lambda: None, wait=wait)  # every /sent request passes the gate
        try:
            page = provider.get_sent(cursor)
        except SentError as exc:
            if exc.outcome == "RATE_LIMITED":
                tr.extend_cooldown(conn, exc.retry_after_s or 0.0)
            return _ended_early(result, worker_id, exc.outcome, exc)
        result.pages += 1
        if page.receipts and page.next is not None and page.next == cursor:
            bad = SentError("INVALID_RESPONSE", "a page with receipts did not advance the cursor")
            return _ended_early(result, worker_id, bad.outcome, bad)
        new_seqs = _store_page(conn, page)
        result.new_receipts += len(new_seqs)
        _log_anomalies(conn, new_seqs, worker_id)
        if page.next is not None:
            cursor = page.next
        if not page.receipts or page.next is None:
            break  # the end of the list; a null `next` keeps the previous cursor

    with conn.transaction():  # lock order: provider_state first
        conn.execute(
            "UPDATE provider_state SET updated_at = now(), "
            "synced_through = greatest(synced_through, %s)",
            [started],
        )
        result.t8 = tr.t8_receipt_found(conn, worker_id=worker_id)
        result.t9 = tr.t9_proven_absent(conn, worker_id=worker_id, max_attempts=max_attempts)
        result.t10 = tr.t10_exhausted(conn, worker_id=worker_id, max_attempts=max_attempts)
    result.complete = True
    for transition, action_ids in (("T8", result.t8), ("T9", result.t9), ("T10", result.t10)):
        for action_id in action_ids:
            log.event(
                "reconciled",
                logging.INFO if transition != "T10" else logging.WARNING,
                worker_id=worker_id,
                action_id=action_id,
                transition=transition,
            )
    log.event(
        "reconcile_pass",
        worker_id=worker_id,
        pages=result.pages,
        new_receipts=result.new_receipts,
        t8=len(result.t8),
        t9=len(result.t9),
        t10=len(result.t10),
    )
    return result


def _one(cursor: psycopg.Cursor[Any]) -> Any:
    row = cursor.fetchone()
    assert row is not None
    return row[0]


def _ended_early(
    result: PassResult, worker_id: str, error: str, exc: SentError | None
) -> PassResult:
    result.error = error
    log.event(
        "reconcile_aborted",
        logging.WARNING if error != "STOPPING" else logging.INFO,
        worker_id=worker_id,
        outcome=error,
        http_status=exc.http_status if exc else None,
        detail=exc.detail if exc else None,
        pages=result.pages,
    )
    return result


def _store_page(conn: psycopg.Connection, page: SentPage) -> list[int]:
    """Mirror a page's receipts and advance the cursor in one transaction.

    Returns the `seq` of the receipts that were new (a page read twice inserts nothing twice).
    """
    receipts = page.receipts
    with conn.transaction():
        rows = conn.execute(
            _INSERT_RECEIPTS,
            [
                [r.receipt_id for r in receipts],
                [r.action_id for r in receipts],
                [r.recipient for r in receipts],
                [r.sent_at for r in receipts],
            ],
        ).fetchall()
        if page.next is not None:
            conn.execute(
                "UPDATE provider_state SET sent_cursor = %s, updated_at = now()", [page.next]
            )
    return [row[0] for row in rows]


def _log_anomalies(conn: psycopg.Connection, seqs: list[int], worker_id: str) -> None:
    """Log each anomaly among the newly mirrored receipts, once. Nothing is changed."""
    if not seqs:
        return
    rows = conn.execute(_ANOMALY_SQL, [seqs]).fetchall()
    for receipt_id, action_id, recipient, unknown, expected, status, recorded, earlier in rows:
        base = {"worker_id": worker_id, "action_id": action_id, "receipt_id": receipt_id}
        if unknown:
            log.event("unknown_action", logging.WARNING, **base)
            continue
        if earlier:
            log.event("duplicate_send", logging.WARNING, **base)
        if recipient != expected:
            log.event(
                "recipient_mismatch",
                logging.WARNING,
                recipient=recipient,
                expected_recipient=expected,
                **base,
            )
        if status == "SENT" and recorded != receipt_id:
            log.event("receipt_conflict", logging.WARNING, recorded_receipt_id=recorded, **base)
