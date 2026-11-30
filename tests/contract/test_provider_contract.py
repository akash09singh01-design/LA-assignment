"""Provider behaviour the design relies on.

Runs against any provider at PROVIDER_URL: `make test-contract`. A failure against the real
provider means an assumption in the design is wrong: update the design before changing code.
"""

from __future__ import annotations

import email.utils
import uuid
from collections.abc import Callable
from typing import Any

import httpx
import pytest

ForceFaults = Callable[..., None]


def new_id() -> str:
    return f"contract-{uuid.uuid4().hex[:12]}"


def payload(action_id: str | None = None) -> dict[str, str]:
    action_id = action_id or new_id()
    return {"action_id": action_id, "recipient": f"{action_id}@example.test", "body": "hello"}


def read_all(client: httpx.Client, since: str | None = None) -> tuple[list[dict[str, Any]], Any]:
    """Page through /sent until a page with no receipts. Returns receipts and the last cursor."""
    receipts: list[dict[str, Any]] = []
    cursor = since
    while True:
        response = client.get("/sent", params={"since": cursor} if cursor else {})
        assert response.status_code == 200, response.text
        body = response.json()
        if not body["receipts"]:
            return receipts, body["next"] if body["next"] is not None else cursor
        receipts += body["receipts"]
        cursor = body["next"] if body["next"] is not None else cursor


def test_send_returns_receipt_id(provider: httpx.Client) -> None:
    """vendor.md, POST /send: 200 {receipt_id}."""
    body = payload()
    response = provider.post("/send", json=body)
    assert response.status_code == 200
    receipt_id = response.json()["receipt_id"]
    assert isinstance(receipt_id, str) and receipt_id
    receipts, _ = read_all(provider)
    mine = [r for r in receipts if r["action_id"] == body["action_id"]]
    assert [r["receipt_id"] for r in mine] == [receipt_id]
    assert mine[0]["recipient"] == body["recipient"]
    assert {"receipt_id", "action_id", "recipient", "sent_at"} <= set(mine[0])


def test_same_action_id_twice_gives_two_receipts(provider: httpx.Client) -> None:
    """vendor.md: no deduplication; every accepted call creates a new receipt."""
    body = payload()
    first = provider.post("/send", json=body)
    second = provider.post("/send", json=body)
    assert first.status_code == second.status_code == 200
    assert first.json()["receipt_id"] != second.json()["receipt_id"]
    receipts, _ = read_all(provider)
    assert len([r for r in receipts if r["action_id"] == body["action_id"]]) == 2


def test_sent_pages_in_send_order_and_resumes_from_cursor(provider: httpx.Client) -> None:
    """append-only in send order; a cursor stays valid and re-reading from it is stable."""
    ids = [new_id() for _ in range(4)]
    for action_id in ids[:3]:
        assert provider.post("/send", json=payload(action_id)).status_code == 200
    receipts, cursor = read_all(provider)
    assert [r["action_id"] for r in receipts if r["action_id"] in ids] == ids[:3]

    assert provider.post("/send", json=payload(ids[3])).status_code == 200
    after, _ = read_all(provider, since=cursor)
    assert [r["action_id"] for r in after] == [ids[3]]
    again, _ = read_all(provider, since=cursor)
    assert again == after  # re-reading from the same cursor returns the same records

    everything, _ = read_all(provider)
    assert [r["action_id"] for r in everything if r["action_id"] in ids] == ids


def test_sent_end_of_list_shape(provider: httpx.Client) -> None:
    """the end is a page with no receipts; the cursor we hold stays usable there."""
    provider.post("/send", json=payload())
    _, cursor = read_all(provider)
    assert cursor is not None
    end = provider.get("/sent", params={"since": cursor})
    assert end.status_code == 200
    body = end.json()
    assert body["receipts"] == []
    assert "next" in body
    assert body["next"] is None or isinstance(body["next"], str)


def test_sent_shows_send_immediately(provider: httpx.Client) -> None:
    """a send is visible in /sent as soon as the provider has answered."""
    body = payload()
    assert provider.post("/send", json=body).status_code == 200
    receipts, _ = read_all(provider)
    assert body["action_id"] in [r["action_id"] for r in receipts]


def test_retry_after_header_parses(provider: httpx.Client, force_faults: ForceFaults) -> None:
    """Retry-After is delta-seconds (possibly fractional) or an HTTP-date."""
    force_faults(rate_429=1.0)
    response = provider.post("/send", json=payload())
    assert response.status_code == 429
    value = response.headers["Retry-After"]
    try:
        assert float(value) > 0
    except ValueError:
        assert email.utils.parsedate_to_datetime(value) is not None


def test_429_records_nothing(provider: httpx.Client, force_faults: ForceFaults) -> None:
    """a 429 means the request was not processed."""
    body = payload()
    force_faults(rate_429=1.0, retry_after_min_s=0.2, retry_after_max_s=0.2)
    assert provider.post("/send", json=body).status_code == 429
    force_faults(faults=False)  # the window is still open: read /sent outside any rate limiting
    receipts, _ = read_all(provider)
    assert body["action_id"] not in [r["action_id"] for r in receipts]


def test_500_records_nothing(provider: httpx.Client, force_faults: ForceFaults) -> None:
    """vendor.md fault table: a 500 sent nothing."""
    body = payload()
    force_faults(rate_500=1.0)
    assert provider.post("/send", json=body).status_code == 500
    force_faults()
    receipts, _ = read_all(provider)
    assert body["action_id"] not in [r["action_id"] for r in receipts]


def test_hang_and_drop_are_recorded(provider: httpx.Client, force_faults: ForceFaults) -> None:
    """after a hang or a drop the provider has already recorded the send."""
    hung, dropped = payload(), payload()
    force_faults(rate_hang=1.0, hang_s=1.0)
    with pytest.raises(httpx.TimeoutException):
        provider.post("/send", json=hung, timeout=0.3)
    force_faults(rate_drop=1.0)
    with pytest.raises(httpx.TransportError):
        provider.post("/send", json=dropped)
    force_faults()
    receipts, _ = read_all(provider)
    recorded = [r["action_id"] for r in receipts]
    assert hung["action_id"] in recorded
    assert dropped["action_id"] in recorded


def test_get_sent_can_fault(provider: httpx.Client, force_faults: ForceFaults) -> None:
    """faults apply to GET /sent as well."""
    force_faults(rate_500=1.0, faults_on_sent=True)
    assert provider.get("/sent").status_code == 500
