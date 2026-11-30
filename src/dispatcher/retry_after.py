"""Parse a `Retry-After` header: delta-seconds (fractions) or an HTTP-date."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime


def parse_retry_after(value: str | None, default_s: float, now: datetime | None = None) -> float:
    """Seconds to wait. A missing, negative or unparseable value gives `default_s`.

    An HTTP-date is compared with `now` (the worker's clock; it is the only clock that can be
    compared with a date the provider wrote). A date in the past means no wait.
    """
    if value is None or value.strip() == "":
        return default_s
    text = value.strip()
    try:
        seconds = float(text)
    except ValueError:
        pass
    else:
        return seconds if math.isfinite(seconds) and seconds >= 0 else default_s
    try:
        when = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return default_s
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - (now or datetime.now(UTC))).total_seconds())
