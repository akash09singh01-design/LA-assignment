"""Retry-After parsing."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from dispatcher.retry_after import parse_retry_after

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
DEFAULT = 1.0


@pytest.mark.parametrize(
    ("value", "expected"),
    [("2", 2.0), ("0.5", 0.5), (" 3 ", 3.0), ("1.25", 1.25), ("0", 0.0), ("1e1", 10.0)],
)
def test_delta_seconds_including_fractions(value: str, expected: float) -> None:
    assert parse_retry_after(value, DEFAULT, NOW) == expected


def test_http_date_is_the_time_until_that_date() -> None:
    assert parse_retry_after("Thu, 01 Jan 2026 12:00:05 GMT", DEFAULT, NOW) == 5.0


def test_http_date_in_the_past_means_no_wait() -> None:
    assert parse_retry_after("Thu, 01 Jan 2026 11:00:00 GMT", DEFAULT, NOW) == 0.0


@pytest.mark.parametrize(
    "value",
    [None, "", "   ", "soon", "-5", "nan", "inf", "-inf", "1,5", "Thu, 99 Foo 2026 12:00:05 GMT"],
)
def test_missing_or_unparseable_uses_the_default(value: str | None) -> None:
    assert parse_retry_after(value, 7.5, NOW) == 7.5


def test_now_defaults_to_the_current_time() -> None:
    future = datetime.now(UTC).replace(microsecond=0)
    value = future.strftime("%a, %d %b %Y %H:%M:%S GMT")
    assert 0.0 <= parse_retry_after(value, DEFAULT) <= 1.0
