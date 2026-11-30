"""Concurrent schema creation (QA-P1-1): two first seeds must not race in CREATE TABLE."""

from __future__ import annotations

import threading
import time

import psycopg

from dispatcher import db


def apply_in_own_connection(
    url: str, barrier: threading.Barrier, errors: list[BaseException]
) -> None:
    try:
        with psycopg.connect(url) as conn:
            barrier.wait()
            db.apply_schema(conn)
            conn.commit()
    except BaseException as exc:
        errors.append(exc)


def test_concurrent_apply_schema_on_an_empty_database_all_succeed(empty_db_url: str) -> None:
    for _ in range(3):
        with psycopg.connect(empty_db_url, autocommit=True) as conn:
            conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
        errors: list[BaseException] = []
        barrier = threading.Barrier(6)
        threads = [
            threading.Thread(target=apply_in_own_connection, args=(empty_db_url, barrier, errors))
            for _ in range(6)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert errors == []


def test_apply_schema_waits_for_the_schema_lock(empty_db_url: str) -> None:
    done = threading.Event()

    def apply() -> None:
        with psycopg.connect(empty_db_url) as conn:
            db.apply_schema(conn)
            conn.commit()
        done.set()

    with psycopg.connect(empty_db_url) as holder:
        holder.execute("SELECT pg_advisory_xact_lock(%s)", [db.SCHEMA_LOCK_KEY])
        thread = threading.Thread(target=apply)
        thread.start()
        time.sleep(0.5)
        assert not done.is_set()
        holder.commit()
    thread.join(timeout=10)
    assert done.is_set()
