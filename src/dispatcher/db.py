"""Database access: one synchronous connection per process."""

from __future__ import annotations

from importlib import resources

import psycopg


def connect(url: str, *, autocommit: bool = False) -> psycopg.Connection:
    """Open a connection. Transactions are explicit unless `autocommit` is set."""
    return psycopg.connect(url, autocommit=autocommit)


def schema_sql() -> str:
    return resources.files("dispatcher").joinpath("schema.sql").read_text(encoding="utf-8")


SCHEMA_LOCK_KEY = 7_204_401_001  # arbitrary; serialises concurrent schema creation


def apply_schema(conn: psycopg.Connection) -> None:
    """Create the tables and indexes if they do not exist, inside the caller's transaction.

    A transaction-level advisory lock serialises concurrent callers: CREATE TABLE IF NOT EXISTS
    alone races on an empty database. The lock is released when the caller's transaction ends.
    """
    conn.execute("SELECT pg_advisory_xact_lock(%s)", [SCHEMA_LOCK_KEY])
    conn.execute(schema_sql())
