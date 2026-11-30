"""Shared fixtures.

Integration tests use a real PostgreSQL (the dev database from `make db-up`). Each test gets its
own database: `CREATE DATABASE test_<uuid>`, dropped afterwards. Tests that need the schema clone
it from a template database that already has the schema applied.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from dispatcher import db

DEV_DATABASE_URL = "postgresql://dispatch:dispatch@127.0.0.1:5432/dispatch"


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    here = Path(__file__).parent
    for item in items:
        parents = Path(str(item.path)).parents
        if here / "integration" in parents:
            item.add_marker(pytest.mark.integration)
        elif here / "contract" in parents:
            item.add_marker(pytest.mark.contract)


@pytest.fixture(scope="session")
def admin_url() -> str:
    """Connection string of the server's maintenance database (used to create/drop databases)."""
    return os.environ.get("DATABASE_URL", DEV_DATABASE_URL)


def _create_database(admin: str, name: str, template: str | None = None) -> None:
    with psycopg.connect(admin, autocommit=True) as conn:
        stmt = sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name))
        if template is not None:
            stmt += sql.SQL(" TEMPLATE {}").format(sql.Identifier(template))
        conn.execute(stmt)


def _drop_database(admin: str, name: str) -> None:
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
        )


@pytest.fixture(scope="session")
def template_db(admin_url: str) -> Iterator[str]:
    """A database with the schema applied, never used directly by tests."""
    name = f"tmpl_{uuid.uuid4().hex}"
    _create_database(admin_url, name)
    try:
        with psycopg.connect(make_conninfo(admin_url, dbname=name)) as conn:
            db.apply_schema(conn)
        yield name
    finally:
        _drop_database(admin_url, name)


@pytest.fixture
def make_database(admin_url: str) -> Iterator[Callable[[str | None], str]]:
    """Factory: create a throwaway database (optionally from a template); dropped at teardown."""
    created: list[str] = []

    def make(template: str | None = None) -> str:
        name = f"test_{uuid.uuid4().hex}"
        _create_database(admin_url, name, template)
        created.append(name)
        return make_conninfo(admin_url, dbname=name)

    try:
        yield make
    finally:
        for name in created:
            _drop_database(admin_url, name)


@pytest.fixture
def db_url(template_db: str, make_database: Callable[[str | None], str]) -> str:
    """A fresh database that already has the schema."""
    return make_database(template_db)


@pytest.fixture
def empty_db_url(make_database: Callable[[str | None], str]) -> str:
    """A fresh database with nothing in it."""
    return make_database(None)


@pytest.fixture
def conn(db_url: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(db_url) as connection:
        yield connection


@pytest.fixture
def ac(db_url: str) -> Iterator[psycopg.Connection]:
    """An autocommit connection, as the worker uses: transactions only inside explicit blocks."""
    with psycopg.connect(db_url, autocommit=True) as connection:
        yield connection
