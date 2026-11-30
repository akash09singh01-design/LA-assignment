"""JSON-lines logger (architecture section 9)."""

from __future__ import annotations

import io
import json
import logging

from dispatcher import log


def test_event_is_one_json_line_with_fields() -> None:
    stream = io.StringIO()
    log.configure(worker_id="w-1", stream=stream)
    log.event("claimed", action_id="act-0001", attempt=1)
    lines = stream.getvalue().splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["event"] == "claimed"
    assert record["worker_id"] == "w-1"
    assert record["level"] == "INFO"
    assert record["action_id"] == "act-0001"
    assert record["attempt"] == 1
    assert "ts" in record


def test_level_can_be_raised() -> None:
    stream = io.StringIO()
    log.configure(worker_id="w-1", stream=stream)
    log.event("stale_result", level=logging.WARNING, receipt_id="r-1")
    assert json.loads(stream.getvalue())["level"] == "WARNING"


def test_configure_twice_does_not_duplicate_lines() -> None:
    stream = io.StringIO()
    log.configure(worker_id="w-1", stream=stream)
    log.configure(worker_id="w-1", stream=stream)
    log.event("tick")
    assert len(stream.getvalue().splitlines()) == 1


def test_non_json_values_are_stringified() -> None:
    stream = io.StringIO()
    log.configure(worker_id="w-1", stream=stream)
    log.event("odd", value=object())
    assert isinstance(json.loads(stream.getvalue())["value"], str)
