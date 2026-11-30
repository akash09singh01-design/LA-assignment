"""When a reconciliation pass is due: aged enough, and no cooldown open."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from dispatcher import reconcile
from tests.support import park, seed_actions


@pytest.fixture
def ids(db_url: str, tmp_path: Path) -> list[str]:
    return seed_actions(db_url, 4, tmp_path)


def age(ac: psycopg.Connection, seconds: float) -> None:
    """Make every RECONCILING action look `seconds` old."""
    ac.execute(
        "UPDATE actions SET reconcile_after = now() - make_interval(secs => %s) "
        "WHERE status = 'RECONCILING'",
        [seconds],
    )


def test_not_due_when_nothing_is_reconciling(ac: psycopg.Connection, ids: list[str]) -> None:
    assert reconcile.pass_due(ac, min_age_s=0) is False


def test_due_when_an_action_is_reconciling_and_no_minimum_age_is_asked(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    assert reconcile.pass_due(ac, min_age_s=0) is True


def test_not_due_until_the_oldest_unresolved_action_is_old_enough(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    assert reconcile.pass_due(ac, min_age_s=1.0) is False  # parked a moment ago
    age(ac, 0.5)
    assert reconcile.pass_due(ac, min_age_s=1.0) is False
    age(ac, 1.5)
    assert reconcile.pass_due(ac, min_age_s=1.0) is True


def test_one_old_action_makes_a_pass_due_and_the_pass_covers_the_young_ones_too(
    ac: psycopg.Connection, ids: list[str]
) -> None:
    park(ac)
    age(ac, 2.0)
    park(ac)  # a young one, parked just now
    assert reconcile.pass_due(ac, min_age_s=1.0) is True


def test_not_due_while_a_cooldown_is_open(ac: psycopg.Connection, ids: list[str]) -> None:
    park(ac)
    age(ac, 5.0)
    ac.execute("UPDATE provider_state SET cooldown_until = now() + interval '2 seconds'")
    assert reconcile.pass_due(ac, min_age_s=1.0) is False
    ac.execute("UPDATE provider_state SET cooldown_until = now() - interval '1 second'")
    assert reconcile.pass_due(ac, min_age_s=1.0) is True


def test_due_with_the_initial_no_cooldown_state(ac: psycopg.Connection, ids: list[str]) -> None:
    park(ac)
    assert ac.execute("SELECT cooldown_until = '-infinity' FROM provider_state").fetchone() == (
        True,
    )
    assert reconcile.pass_due(ac, min_age_s=0) is True
