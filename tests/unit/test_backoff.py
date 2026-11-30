"""Retry backoff after a 500: min(BASE * 2^(attempt-1), MAX)."""

from __future__ import annotations

import pytest

from dispatcher.transitions import backoff_s


@pytest.mark.parametrize(
    ("attempt", "expected"),
    [(1, 0.5), (2, 1.0), (3, 2.0), (4, 4.0), (5, 8.0), (6, 10.0), (7, 10.0), (50, 10.0)],
)
def test_backoff_doubles_and_is_capped(attempt: int, expected: float) -> None:
    assert backoff_s(attempt, base_s=0.5, max_s=10) == expected


def test_a_very_large_attempt_does_not_overflow() -> None:
    assert backoff_s(100_000, base_s=0.5, max_s=10) == 10


def test_attempt_zero_or_less_is_treated_as_the_first() -> None:
    assert backoff_s(0, base_s=0.5, max_s=10) == 0.5
