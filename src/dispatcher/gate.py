"""The cooldown gate (architecture section 6).

Before every provider request a worker locks the `provider_state` row, waits out any open
cooldown (with no transaction and no lock held), and then runs a callback (for `/send`, the claim
T1) inside the same transaction. When `run` returns, the transaction is committed and nothing is
open, so the HTTP request that follows holds no database transaction.
"""

from __future__ import annotations

import time
from collections.abc import Callable

import psycopg
from psycopg.pq import TransactionStatus

_CHECK_SQL = """
SELECT cooldown_until > now(),
       CASE WHEN cooldown_until > now()
            THEN extract(epoch FROM cooldown_until - now()) ELSE 0 END
FROM provider_state
FOR UPDATE
"""


def run[T](
    conn: psycopg.Connection,
    callback: Callable[[], T],
    *,
    wait: Callable[[float], None] = time.sleep,
) -> T:
    """Pass the gate, then run `callback` inside the locked transaction and commit.

    `wait(seconds)` is called, with no transaction open, while a cooldown is open; the cooldown is
    measured against database time, and re-read after every wait because another worker may have
    extended it. An exception from `wait` or `callback` propagates (the transaction rolls back).
    """
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError("the cooldown gate must start with no transaction open")
    while True:
        remaining = 0.0
        with conn.transaction():
            row = conn.execute(_CHECK_SQL).fetchone()
            if row is None:
                raise RuntimeError("provider_state has no row: run `make seed` first")
            closed, seconds = row
            if closed:
                remaining = float(seconds)
            else:
                return callback()
        wait(remaining)
