"""The provider's HTTP client. Classifies every outcome (architecture section 4).

No database access here. A response is validated before it is believed: an unparseable `200`
from `/send` is an unknown outcome, never a success and never a failure.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any

import httpx

from dispatcher.retry_after import parse_retry_after

_MAX_BODY_BYTES = 1_048_576


class Category(Enum):
    OK = "OK"  # T2
    RATE_LIMITED = "RATE_LIMITED"  # T3 (or T5 when attempts are exhausted)
    SERVER_ERROR = "SERVER_ERROR"  # T4 (or T5 when attempts are exhausted)
    REJECTED = "REJECTED"  # T5
    UNKNOWN = "UNKNOWN"  # T6: the provider may have sent


@dataclass(frozen=True)
class SendResult:
    category: Category
    outcome: str  # the `action_history.outcome` value (schema.md section 3)
    http_status: int | None = None
    receipt_id: str | None = None
    retry_after_s: float | None = None
    detail: str | None = None


@dataclass(frozen=True)
class Receipt:
    receipt_id: str
    action_id: str
    recipient: str
    sent_at: str


@dataclass(frozen=True)
class SentPage:
    receipts: list[Receipt]
    next: str | None


class SentError(Exception):
    """A `/sent` request failed or returned something unusable. No partial data is returned."""

    def __init__(
        self,
        outcome: str,
        detail: str,
        http_status: int | None = None,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(f"{outcome}: {detail}")
        self.outcome = outcome
        self.detail = detail
        self.http_status = http_status
        self.retry_after_s = retry_after_s


class _Failure(Exception):
    """Internal: a transport failure, carrying its classification."""

    def __init__(self, outcome: str, detail: str) -> None:
        super().__init__(detail)
        self.outcome = outcome
        self.detail = detail


class Provider:
    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float,
        default_retry_after_s: float,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._timeout_s = timeout_s
        self._default_retry_after_s = default_retry_after_s
        self._client = httpx.Client(
            base_url=base_url, timeout=httpx.Timeout(timeout_s), transport=transport
        )

    def close(self) -> None:
        self._client.close()

    # -- transport ----------------------------------------------------------------------------

    def _request(self, method: str, path: str, **kwargs: Any) -> tuple[int, dict[str, str], bytes]:
        """One request with `timeout_s` as its total time. Raises _Failure on a transport error."""
        deadline = time.monotonic() + self._timeout_s
        try:
            with self._client.stream(method, path, **kwargs) as response:
                body = bytearray()
                for chunk in response.iter_bytes():
                    body += chunk
                    if time.monotonic() > deadline:
                        raise httpx.ReadTimeout("total timeout exceeded")
                    if len(body) > _MAX_BODY_BYTES:
                        raise _Failure("INVALID_RESPONSE", "response body too large")
                return response.status_code, dict(response.headers), bytes(body)
        except httpx.TimeoutException as exc:
            raise _Failure("TIMEOUT", f"{type(exc).__name__}: {exc}") from exc
        except httpx.HTTPError as exc:
            raise _Failure("CONNECTION_ERROR", f"{type(exc).__name__}: {exc}") from exc

    def _retry_after(self, headers: dict[str, str]) -> float:
        value = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
        return parse_retry_after(value, self._default_retry_after_s)

    # -- POST /send ---------------------------------------------------------------------------

    def send(self, action_id: str, recipient: str, body: str) -> SendResult:
        payload = {"action_id": action_id, "recipient": recipient, "body": body}
        try:
            status, headers, content = self._request("POST", "/send", json=payload)
        except _Failure as failure:
            return SendResult(Category.UNKNOWN, failure.outcome, detail=failure.detail)

        if status == 200:
            receipt_id = _receipt_id(content)
            if receipt_id is None:
                return SendResult(
                    Category.UNKNOWN,
                    "INVALID_RESPONSE",
                    200,
                    detail="200 without a valid receipt_id: " + _excerpt(content),
                )
            return SendResult(Category.OK, "OK", 200, receipt_id=receipt_id)
        if status == 429:
            retry_after = self._retry_after(headers)
            return SendResult(
                Category.RATE_LIMITED,
                "RATE_LIMITED",
                429,
                retry_after_s=retry_after,
                detail=f"retry_after={retry_after:g}s",
            )
        if status == 500:
            return SendResult(Category.SERVER_ERROR, "SERVER_ERROR", 500)
        if 400 <= status < 500:
            return SendResult(Category.REJECTED, "REJECTED", status, detail=_excerpt(content))
        return SendResult(
            Category.UNKNOWN, "INVALID_RESPONSE", status, detail=f"unexpected status {status}"
        )

    # -- GET /sent ----------------------------------------------------------------------------

    def get_sent(self, cursor: str | None) -> SentPage:
        params = {"since": cursor} if cursor is not None else None
        try:
            status, headers, content = self._request("GET", "/sent", params=params)
        except _Failure as failure:
            raise SentError(failure.outcome, failure.detail) from failure
        if status == 429:
            raise SentError(
                "RATE_LIMITED", "429 from /sent", status, retry_after_s=self._retry_after(headers)
            )
        if status != 200:
            raise SentError(
                "SERVER_ERROR" if status == 500 else "INVALID_RESPONSE",
                f"unexpected status {status}",
                status,
            )
        return _parse_page(content)


def _excerpt(content: bytes, limit: int = 200) -> str:
    return content[:limit].decode("utf-8", errors="replace")


def _receipt_id(content: bytes) -> str | None:
    try:
        data = json.loads(content)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    receipt_id = data.get("receipt_id")
    return receipt_id if isinstance(receipt_id, str) and receipt_id != "" else None


def _text(value: Any, *, allow_number: bool = False) -> str | None:
    if isinstance(value, str) and value != "":
        return value
    if allow_number and isinstance(value, int | float) and not isinstance(value, bool):
        return str(value)
    return None


def _parse_page(content: bytes) -> SentPage:
    def bad(why: str) -> SentError:
        return SentError("INVALID_RESPONSE", f"malformed /sent page: {why}", 200)

    try:
        data = json.loads(content)
    except ValueError:
        raise bad("not JSON") from None
    if not isinstance(data, dict):
        raise bad("not an object")
    raw_receipts = data.get("receipts")
    if not isinstance(raw_receipts, list):
        raise bad("receipts is not a list")
    next_cursor = data.get("next")
    if next_cursor is not None and not isinstance(next_cursor, str):
        raise bad("next is not a string")

    receipts: list[Receipt] = []
    for index, raw in enumerate(raw_receipts):
        if not isinstance(raw, dict):
            raise bad(f"receipts[{index}] is not an object")
        receipt_id = _text(raw.get("receipt_id"))
        action_id = _text(raw.get("action_id"))
        recipient = _text(raw.get("recipient"))
        sent_at = _text(raw.get("sent_at"), allow_number=True)
        if receipt_id is None or action_id is None or recipient is None or sent_at is None:
            raise bad(f"receipts[{index}] is missing or has an invalid field")
        receipts.append(Receipt(receipt_id, action_id, recipient, sent_at))
    return SentPage(receipts, next_cursor)
