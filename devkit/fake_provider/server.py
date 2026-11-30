"""A fake of the mock provider, built from the brief before the kit arrived.

A development tool only: nothing in src/dispatcher imports it. State is in memory and is lost on
restart. Standard library only.
"""

from __future__ import annotations

import base64
import binascii
import dataclasses
import json
import random
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

LATE_AFTER_S = 0.1  # a request this long after a window opened counts as late (requirements 4)

RATE_FIELDS = ("rate_429", "rate_500", "rate_hang", "rate_drop")
DEFAULT_RATES = {"rate_429": 0.10, "rate_500": 0.10, "rate_hang": 0.03, "rate_drop": 0.03}


@dataclass
class Settings:
    rate_429: float = 0.0
    rate_500: float = 0.0
    rate_hang: float = 0.0
    rate_drop: float = 0.0
    seed: int = 0
    retry_after_min_s: float = 1.0
    retry_after_max_s: float = 2.0
    hang_s: float = 60.0
    page_size: int = 50
    faults_on_sent: bool = True
    faults: bool = True  # False: FAULTS=off, no faults and no windows

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        for name in RATE_FIELDS:
            value = getattr(self, name)
            if not isinstance(value, int | float) or isinstance(value, bool):
                raise ValueError(f"{name} must be a number")
            if not 0 <= value <= 1:
                raise ValueError(f"{name} must be between 0 and 1, got {value}")
        if sum(getattr(self, name) for name in RATE_FIELDS) > 1 + 1e-9:
            raise ValueError("the fault rates must add up to at most 1")
        if not 0 < self.retry_after_min_s <= self.retry_after_max_s:
            raise ValueError("need 0 < retry_after_min_s <= retry_after_max_s")
        if self.hang_s <= 0:
            raise ValueError("hang_s must be positive")
        if not isinstance(self.page_size, int) or self.page_size < 1:
            raise ValueError("page_size must be a positive integer")
        if not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")

    @classmethod
    def from_env(cls, environ: dict[str, str] | Any) -> Settings:
        def get(name: str) -> str | None:
            value = environ.get(name, "")
            return value if value != "" else None

        def number(name: str, default: float, kind: type = float) -> Any:
            raw = get(name)
            if raw is None:
                return default
            try:
                return kind(raw)
            except ValueError:
                raise ValueError(f"{name} must be a number, got {raw!r}") from None

        def flag(name: str, default: bool) -> bool:
            raw = get(name)
            return default if raw is None else raw.lower() not in ("0", "false", "off", "no")

        return cls(
            rate_429=number("FAULT_RATE_429", DEFAULT_RATES["rate_429"]),
            rate_500=number("FAULT_RATE_500", DEFAULT_RATES["rate_500"]),
            rate_hang=number("FAULT_RATE_HANG", DEFAULT_RATES["rate_hang"]),
            rate_drop=number("FAULT_RATE_DROP", DEFAULT_RATES["rate_drop"]),
            seed=number("FAULT_SEED", 0, int),
            retry_after_min_s=number("RETRY_AFTER_MIN_S", 1.0),
            retry_after_max_s=number("RETRY_AFTER_MAX_S", 2.0),
            hang_s=number("HANG_S", 60.0),
            page_size=number("PAGE_SIZE", 50, int),
            faults_on_sent=flag("FAULTS_ON_SENT", True),
            faults=(get("FAULTS") or "on").lower() != "off",
        )


@dataclass
class Window:
    opened_at: str
    opened_mono: float
    retry_after_s: float
    requests_inside: int = 0
    late_requests: int = 0

    @property
    def ends_mono(self) -> float:
        return self.opened_mono + self.retry_after_s


@dataclass
class Outcome:
    """What the handler must do with a request: ok, 429, 500, hang or drop."""

    kind: str
    retry_after_s: float = 0.0


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def encode_cursor(offset: int) -> str:
    return base64.urlsafe_b64encode(f"off:{offset}".encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> int:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        prefix, _, number = raw.partition(":")
        offset = int(number)
    except (binascii.Error, UnicodeDecodeError, ValueError):
        raise ValueError("invalid cursor") from None
    if prefix != "off" or offset < 0:
        raise ValueError("invalid cursor")
    return offset


@dataclass
class Provider:
    """The provider's state and fault logic. Thread-safe."""

    initial: Settings
    settings: Settings = field(init=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False)
    _rng: random.Random = field(init=False)
    _sends: list[dict[str, str]] = field(default_factory=list, init=False)
    _windows: list[Window] = field(default_factory=list, init=False)
    _by_endpoint: dict[str, int] = field(default_factory=lambda: {"send": 0, "sent": 0}, init=False)

    def __post_init__(self) -> None:
        self.settings = dataclasses.replace(self.initial)
        self._rng = random.Random(self.settings.seed)

    def reset(self) -> None:
        """Clear all state and restore the settings the server started with."""
        with self._lock:
            self.settings = dataclasses.replace(self.initial)
            self._rng = random.Random(self.settings.seed)
            self._sends = []
            self._windows = []
            self._by_endpoint = {"send": 0, "sent": 0}

    def configure(self, changes: dict[str, Any]) -> Settings:
        """Change settings at runtime (devkit only). Reseeds the fault sequence."""
        known = {f.name for f in dataclasses.fields(Settings)}
        unknown = set(changes) - known
        if unknown:
            raise ValueError(f"unknown settings: {sorted(unknown)}")
        with self._lock:
            new = dataclasses.replace(self.settings, **changes)
            self.settings = new
            self._rng = random.Random(new.seed)
            return dataclasses.replace(new)

    def count_request(self) -> None:
        """Count a request that is rejected before any fault logic (an invalid /send)."""
        with self._lock:
            self._by_endpoint["send"] += 1

    def admit(self, endpoint: str) -> Outcome:
        """Count a /send or /sent request and decide its fault. One random draw per request."""
        with self._lock:
            self._by_endpoint[endpoint] += 1
            s = self.settings
            if not s.faults or (endpoint == "sent" and not s.faults_on_sent):
                return Outcome("ok")
            now = time.monotonic()
            draw = self._rng.random()
            open_window = self._windows[-1] if self._windows else None
            if open_window is not None and now < open_window.ends_mono:
                open_window.requests_inside += 1
                if now - open_window.opened_mono > LATE_AFTER_S:
                    open_window.late_requests += 1
                return Outcome("429", open_window.ends_mono - now)
            edge = s.rate_429
            if draw < edge:
                retry_after = round(self._rng.uniform(s.retry_after_min_s, s.retry_after_max_s), 2)
                self._windows.append(Window(_now_iso(), now, retry_after))
                return Outcome("429", retry_after)
            for kind, rate in (("500", s.rate_500), ("hang", s.rate_hang), ("drop", s.rate_drop)):
                edge += rate
                if draw < edge:
                    return Outcome(kind)
            return Outcome("ok")

    def record_send(self, action_id: str, recipient: str, body: str) -> str:
        with self._lock:
            receipt_id = str(uuid.uuid4())
            self._sends.append(
                {
                    "receipt_id": receipt_id,
                    "action_id": action_id,
                    "recipient": recipient,
                    "body": body,
                    "sent_at": _now_iso(),
                }
            )
            return receipt_id

    def page(self, since: str | None) -> dict[str, Any]:
        offset = decode_cursor(since) if since is not None else 0
        with self._lock:
            chunk = self._sends[offset : offset + self.settings.page_size]
            receipts = [
                {k: send[k] for k in ("receipt_id", "action_id", "recipient", "sent_at")}
                for send in chunk
            ]
            return {"receipts": receipts, "next": encode_cursor(offset + len(chunk))}

    def sends(self) -> list[dict[str, str]]:
        with self._lock:
            return list(self._sends)

    def stats(self) -> dict[str, Any]:
        with self._lock:
            windows = [
                {
                    "opened_at": w.opened_at,
                    "retry_after_s": w.retry_after_s,
                    "requests_inside": w.requests_inside,
                    "late_requests": w.late_requests,
                }
                for w in self._windows
            ]
            return {
                "total_requests": sum(self._by_endpoint.values()),
                "requests_by_endpoint": dict(self._by_endpoint),
                "total_violations": sum(w.requests_inside for w in self._windows),
                "late_violations": sum(w.late_requests for w in self._windows),
                "windows": windows,
            }


class FakeServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], settings: Settings) -> None:
        super().__init__(address, Handler)
        self.provider = Provider(settings)
        self.stopping = threading.Event()
        self.thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        host, port = self.server_address[:2]
        return f"http://{host!s}:{port}"

    def stop(self) -> None:
        self.stopping.set()  # releases handlers that are hanging
        self.shutdown()
        self.server_close()
        if self.thread is not None:
            self.thread.join(timeout=5)


def serve_in_thread(settings: Settings, host: str = "127.0.0.1", port: int = 0) -> FakeServer:
    """Start a server on a background thread (port 0 picks a free port)."""
    server = FakeServer((host, port), settings)
    server.thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
    )
    server.thread.start()
    return server


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    wbufsize = 65536  # headers and body leave in one write (no Nagle/delayed-ACK stall)
    disable_nagle_algorithm = True
    server: FakeServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass

    # -- plumbing -----------------------------------------------------------------------------

    def _reply(self, status: int, body: Any, headers: dict[str, str] | None = None) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def _read_json(self) -> Any:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        try:
            return json.loads(raw)
        except ValueError:
            return None

    def _apply_fault(self, outcome: Outcome) -> bool:
        """Act on a fault outcome. Returns True if the request has been dealt with."""
        if outcome.kind == "429":
            retry_after = f"{max(outcome.retry_after_s, 0.01):.2f}"
            self._reply(429, {"error": "rate limited"}, {"Retry-After": retry_after})
        elif outcome.kind == "500":
            self._reply(500, {"error": "internal error"})
        elif outcome.kind == "hang":
            self.server.stopping.wait(self.server.provider.settings.hang_s)
            self.close_connection = True
        elif outcome.kind == "drop":
            self.close_connection = True
        else:
            return False
        return True

    # -- routes -------------------------------------------------------------------------------

    def do_POST(self) -> None:
        path = urlsplit(self.path).path
        payload = self._read_json()  # always consume the body so the connection stays in sync
        if path == "/send":
            self._send(payload)
        elif path == "/__reset":
            self.server.provider.reset()
            self._reply(200, {"ok": True})
        elif path == "/__config":
            self._config(payload)
        else:
            self._reply(404, {"error": "not found"})

    def do_GET(self) -> None:
        url = urlsplit(self.path)
        provider = self.server.provider
        if url.path == "/sent":
            self._sent(parse_qs(url.query))
        elif url.path == "/stats":
            self._reply(200, provider.stats())
        elif url.path == "/__sends":
            self._reply(200, provider.sends())
        else:
            self._reply(404, {"error": "not found"})

    def _send(self, payload: Any) -> None:
        provider = self.server.provider
        fields = ("action_id", "recipient", "body")
        valid = isinstance(payload, dict) and all(
            isinstance(payload.get(f), str) and payload[f] != "" for f in fields
        )
        if not valid:
            provider.count_request()
            self._reply(400, {"error": "action_id, recipient and body must be non-empty strings"})
            return
        outcome = provider.admit("send")
        if outcome.kind in ("429", "500"):
            self._apply_fault(outcome)
            return
        receipt_id = provider.record_send(
            payload["action_id"], payload["recipient"], payload["body"]
        )
        if not self._apply_fault(outcome):  # hang or drop: recorded, then no response
            self._reply(200, {"receipt_id": receipt_id})

    def _sent(self, query: dict[str, list[str]]) -> None:
        provider = self.server.provider
        outcome = provider.admit("sent")
        if self._apply_fault(outcome):
            return
        since = query.get("since", [None])[0]
        try:
            page = provider.page(since)
        except ValueError:
            self._reply(400, {"error": "invalid cursor"})
            return
        self._reply(200, page)

    def _config(self, changes: Any) -> None:
        if not isinstance(changes, dict):
            self._reply(400, {"error": "expected a JSON object"})
            return
        try:
            settings = self.server.provider.configure(changes)
        except (ValueError, TypeError) as exc:
            self._reply(400, {"error": str(exc)})
            return
        self._reply(200, dataclasses.asdict(settings))
