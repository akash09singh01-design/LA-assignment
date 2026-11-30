"""JSON-lines logging to stdout (architecture section 9)."""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any, TextIO

_LOGGER_NAME = "dispatcher"


class _JsonFormatter(logging.Formatter):
    def __init__(self, worker_id: str | None) -> None:
        super().__init__()
        self._worker_id = worker_id

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "event": record.getMessage(),
        }
        if self._worker_id is not None:
            payload["worker_id"] = self._worker_id
        payload.update(getattr(record, "fields", {}))
        return json.dumps(payload, default=str)


def configure(worker_id: str | None = None, stream: TextIO | None = None) -> None:
    """Send the dispatcher's events to `stream` (default stdout), one JSON object per line."""
    logger = logging.getLogger(_LOGGER_NAME)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
    handler = logging.StreamHandler(stream if stream is not None else sys.stdout)
    handler.setFormatter(_JsonFormatter(worker_id))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False


def event(name: str, level: int = logging.INFO, **fields: Any) -> None:
    """Log one event with structured fields."""
    logging.getLogger(_LOGGER_NAME).log(level, name, extra={"fields": fields})
