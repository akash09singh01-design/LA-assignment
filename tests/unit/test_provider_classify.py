"""Provider client: outcome classification (architecture section 4), with httpx.MockTransport."""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest

from dispatcher.provider import Category, Provider, SentError, SentPage

Handler = Callable[[httpx.Request], httpx.Response]

TIMEOUT_S = 2.5


def make(handler: Handler, timeout_s: float = TIMEOUT_S) -> Provider:
    return Provider(
        "http://provider",
        timeout_s=timeout_s,
        default_retry_after_s=1.5,
        transport=httpx.MockTransport(handler),
    )


def send(handler: Handler, timeout_s: float = TIMEOUT_S) -> Any:
    return make(handler, timeout_s).send("act-1", "a@example.test", "hello")


def respond(status: int, body: Any = None, headers: dict[str, str] | None = None) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        if body is None:
            return httpx.Response(status, headers=headers)
        content = body if isinstance(body, bytes) else json.dumps(body).encode()
        return httpx.Response(status, content=content, headers=headers)

    return handler


def raising(exc_type: type[httpx.HTTPError]) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        raise exc_type("boom", request=request)

    return handler


# --- /send: the table in architecture section 4 ------------------------------------------------


def test_200_with_a_receipt_id_is_ok() -> None:
    result = send(respond(200, {"receipt_id": "r-1"}))
    assert result.category is Category.OK
    assert (result.outcome, result.http_status, result.receipt_id) == ("OK", 200, "r-1")


def test_200_with_extra_fields_is_still_ok() -> None:
    assert send(respond(200, {"receipt_id": "r-1", "queued": True})).category is Category.OK


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"receipt_id": ""},
        {"receipt_id": None},
        {"receipt_id": 17},
        {"receipt_id": ["r"]},
        {"id": "r-1"},
        [],
        ["receipt_id"],
        "r-1",
        17,
        None,
        b"not json",
        b"",
        b"{truncated",
    ],
)
def test_200_with_any_other_body_is_unknown(body: Any) -> None:
    handler = (
        (lambda request: httpx.Response(200, content=b"null"))
        if body is None
        else respond(200, body)
    )
    result = send(handler)
    assert result.category is Category.UNKNOWN
    assert result.outcome == "INVALID_RESPONSE"
    assert result.http_status == 200
    assert result.receipt_id is None


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("3", 3.0),
        ("0.75", 0.75),
        ("Thu, 01 Jan 2099 00:00:00 GMT", None),  # far in the future: just check it parsed
        (None, 1.5),
        ("garbage", 1.5),
    ],
)
def test_429_is_rate_limited_with_a_parsed_retry_after(
    header: str | None, expected: float | None
) -> None:
    headers = {"Retry-After": header} if header is not None else None
    result = send(respond(429, {"error": "slow down"}, headers))
    assert result.category is Category.RATE_LIMITED
    assert (result.outcome, result.http_status) == ("RATE_LIMITED", 429)
    if expected is None:
        assert result.retry_after_s is not None and result.retry_after_s > 1000
    else:
        assert result.retry_after_s == expected


def test_500_is_server_error() -> None:
    result = send(respond(500, {"error": "boom"}))
    assert result.category is Category.SERVER_ERROR
    assert (result.outcome, result.http_status) == ("SERVER_ERROR", 500)


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 422])
def test_other_4xx_is_rejected(status: int) -> None:
    result = send(respond(status, {"error": "no"}))
    assert result.category is Category.REJECTED
    assert (result.outcome, result.http_status) == ("REJECTED", status)


@pytest.mark.parametrize("status", [501, 502, 503, 504])
def test_other_5xx_is_unknown(status: int) -> None:
    result = send(respond(status, {"error": "no"}))
    assert result.category is Category.UNKNOWN
    assert (result.outcome, result.http_status) == ("INVALID_RESPONSE", status)
    assert str(status) in (result.detail or "")


@pytest.mark.parametrize("status", [201, 202, 204, 301, 302])
def test_a_success_or_redirect_status_other_than_200_is_unknown(status: int) -> None:
    result = send(respond(status, {"receipt_id": "r-1"}))
    assert result.category is Category.UNKNOWN
    assert result.receipt_id is None


@pytest.mark.parametrize("exc_type", [httpx.ReadTimeout, httpx.ConnectTimeout, httpx.WriteTimeout])
def test_a_timeout_is_unknown(exc_type: type[httpx.HTTPError]) -> None:
    result = send(raising(exc_type))
    assert result.category is Category.UNKNOWN
    assert (result.outcome, result.http_status) == ("TIMEOUT", None)


@pytest.mark.parametrize(
    "exc_type",
    [httpx.ConnectError, httpx.ReadError, httpx.RemoteProtocolError, httpx.WriteError],
)
def test_a_connection_error_is_unknown(exc_type: type[httpx.HTTPError]) -> None:
    result = send(raising(exc_type))
    assert result.category is Category.UNKNOWN
    assert (result.outcome, result.http_status) == ("CONNECTION_ERROR", None)


def test_the_request_uses_send_timeout_and_sends_the_seeded_fields() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"receipt_id": "r-1"})

    make(handler, timeout_s=2.5).send("act-7", "x@example.test", "the body\nwith lines")
    (request,) = seen
    assert request.method == "POST" and request.url.path == "/send"
    assert json.loads(request.content) == {
        "action_id": "act-7",
        "recipient": "x@example.test",
        "body": "the body\nwith lines",
    }
    assert request.extensions["timeout"] == {
        "connect": 2.5,
        "read": 2.5,
        "write": 2.5,
        "pool": 2.5,
    }


def test_the_total_time_is_bounded_even_when_the_body_trickles_in() -> None:
    class Trickle(httpx.SyncByteStream):
        def __iter__(self) -> Iterator[bytes]:
            for _ in range(40):
                time.sleep(0.05)
                yield b" "

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=Trickle())

    started = time.monotonic()
    result = send(handler, timeout_s=0.3)
    assert time.monotonic() - started < 1.0
    assert (result.category, result.outcome) == (Category.UNKNOWN, "TIMEOUT")


# --- /sent -------------------------------------------------------------------------------------

RECEIPT = {
    "receipt_id": "r-1",
    "action_id": "act-1",
    "recipient": "a@example.test",
    "sent_at": "2026-01-01T00:00:00+00:00",
}


def get_sent(handler: Handler, cursor: str | None = None) -> SentPage:
    return make(handler).get_sent(cursor)


def test_get_sent_returns_the_page() -> None:
    page = get_sent(respond(200, {"receipts": [RECEIPT], "next": "c1"}))
    assert page.next == "c1"
    assert [r.receipt_id for r in page.receipts] == ["r-1"]
    assert (page.receipts[0].action_id, page.receipts[0].recipient) == ("act-1", "a@example.test")
    assert page.receipts[0].sent_at == "2026-01-01T00:00:00+00:00"


def test_get_sent_allows_a_null_next_and_an_empty_page() -> None:
    page = get_sent(respond(200, {"receipts": [], "next": None}))
    assert page.receipts == [] and page.next is None


def test_get_sent_sends_since_only_when_there_is_a_cursor() -> None:
    queries: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        queries.append(str(request.url.query, "utf-8"))
        return httpx.Response(200, json={"receipts": [], "next": "c"})

    p = make(handler)
    p.get_sent(None)
    p.get_sent("abc 1")
    assert queries == ["", "since=abc+1"]


def test_get_sent_stores_a_numeric_sent_at_as_text() -> None:
    page = get_sent(respond(200, {"receipts": [{**RECEIPT, "sent_at": 1767225600}], "next": "c"}))
    assert page.receipts[0].sent_at == "1767225600"


@pytest.mark.parametrize(
    "body",
    [
        {"receipts": "nope", "next": "c"},
        {"receipts": None, "next": "c"},
        {"next": "c"},
        {"receipts": [], "next": 5},
        {"receipts": [], "next": ["c"]},
        {"receipts": [{k: v for k, v in RECEIPT.items() if k != "recipient"}], "next": "c"},
        {"receipts": [{k: v for k, v in RECEIPT.items() if k != "receipt_id"}], "next": "c"},
        {"receipts": [{**RECEIPT, "action_id": ""}], "next": "c"},
        {"receipts": [{**RECEIPT, "receipt_id": 3}], "next": "c"},
        {"receipts": [{**RECEIPT, "sent_at": None}], "next": "c"},
        {"receipts": [{**RECEIPT, "sent_at": True}], "next": "c"},
        {"receipts": ["r-1"], "next": "c"},
        {"receipts": [RECEIPT, {"receipt_id": "r-2"}], "next": "c"},
        ["receipts"],
        b"not json",
    ],
)
def test_get_sent_rejects_a_malformed_page_entirely(body: Any) -> None:
    with pytest.raises(SentError) as exc:
        get_sent(respond(200, body))
    assert exc.value.outcome == "INVALID_RESPONSE"


def test_get_sent_429_carries_retry_after() -> None:
    with pytest.raises(SentError) as exc:
        get_sent(respond(429, {"error": "x"}, {"Retry-After": "2"}))
    assert (exc.value.outcome, exc.value.http_status, exc.value.retry_after_s) == (
        "RATE_LIMITED",
        429,
        2.0,
    )


@pytest.mark.parametrize("status", [400, 404, 500, 502])
def test_get_sent_other_statuses_are_errors(status: int) -> None:
    with pytest.raises(SentError) as exc:
        get_sent(respond(status, {"error": "x"}))
    assert exc.value.http_status == status


def test_get_sent_timeout_and_connection_errors() -> None:
    with pytest.raises(SentError) as timeout:
        get_sent(raising(httpx.ReadTimeout))
    assert timeout.value.outcome == "TIMEOUT"
    with pytest.raises(SentError) as dropped:
        get_sent(raising(httpx.RemoteProtocolError))
    assert dropped.value.outcome == "CONNECTION_ERROR"
