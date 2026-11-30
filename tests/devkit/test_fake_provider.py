"""The fake provider itself."""

from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

import httpx
import pytest

from devkit.fake_provider.server import FakeServer, Settings, serve_in_thread

PAYLOAD = {"action_id": "act-1", "recipient": "a@example.test", "body": "hello"}


def start(**overrides: Any) -> FakeServer:
    settings = Settings(**{"seed": 1, "hang_s": 0.4, **overrides})
    return serve_in_thread(settings)


@pytest.fixture
def server() -> Iterator[FakeServer]:
    srv = start(faults=False)
    yield srv
    srv.stop()


def client_for(srv: FakeServer, timeout: float = 5) -> httpx.Client:
    return httpx.Client(base_url=srv.url, timeout=timeout)


def send(c: httpx.Client, n: int = 1, **overrides: Any) -> httpx.Response:
    payload = {**PAYLOAD, "action_id": f"act-{n}", "recipient": f"c{n}@example.test"}
    return c.post("/send", json={**payload, **overrides})


def read_sent(c: httpx.Client, since: str | None = None) -> tuple[list[dict[str, Any]], str]:
    """Read pages until an empty one. Returns all receipts and the last cursor."""
    receipts: list[dict[str, Any]] = []
    cursor = since
    while True:
        r = c.get("/sent", params={"since": cursor} if cursor else {})
        assert r.status_code == 200
        body = r.json()
        if not body["receipts"]:
            return receipts, body["next"]
        receipts += body["receipts"]
        cursor = body["next"]


# --- /send and /sent ---------------------------------------------------------------------------


def test_send_returns_a_receipt_and_records_it(server: FakeServer) -> None:
    with client_for(server) as c:
        r = send(c)
        assert r.status_code == 200
        receipt_id = r.json()["receipt_id"]
        assert isinstance(receipt_id, str) and receipt_id
        receipts, _ = read_sent(c)
    assert len(receipts) == 1
    receipt = receipts[0]
    assert set(receipt) == {"receipt_id", "action_id", "recipient", "sent_at"}
    assert receipt["receipt_id"] == receipt_id
    assert (receipt["action_id"], receipt["recipient"]) == ("act-1", "c1@example.test")
    assert receipt["sent_at"].endswith("+00:00")


def test_the_same_action_id_twice_gives_two_receipts(server: FakeServer) -> None:
    with client_for(server) as c:
        first, second = send(c).json(), send(c).json()
        receipts, _ = read_sent(c)
    assert first["receipt_id"] != second["receipt_id"]
    assert [r["action_id"] for r in receipts] == ["act-1", "act-1"]


@pytest.mark.parametrize(
    "bad",
    [
        {"action_id": ""},
        {"recipient": ""},
        {"body": ""},
        {"action_id": 5},
        {"body": None},
        {"recipient": ["x"]},
    ],
)
def test_send_rejects_invalid_fields_with_400_and_records_nothing(
    server: FakeServer, bad: dict[str, Any]
) -> None:
    with client_for(server) as c:
        assert c.post("/send", json={**PAYLOAD, **bad}).status_code == 400
        receipts, _ = read_sent(c)
    assert receipts == []


def test_send_rejects_missing_field_and_non_json(server: FakeServer) -> None:
    with client_for(server) as c:
        missing = {k: v for k, v in PAYLOAD.items() if k != "body"}
        assert c.post("/send", json=missing).status_code == 400
        assert c.post("/send", content=b"not json").status_code == 400
        assert c.post("/send", json=["a"]).status_code == 400


def test_unknown_paths_are_404(server: FakeServer) -> None:
    with client_for(server) as c:
        assert c.get("/nope").status_code == 404
        assert c.post("/nope", json={}).status_code == 404


def test_sent_pages_in_send_order_and_resumes_from_a_cursor() -> None:
    srv = start(faults=False, page_size=3)
    try:
        with client_for(srv) as c:
            ids = []
            for n in range(1, 8):
                send(c, n)
                ids.append(f"act-{n}")
            page1 = c.get("/sent").json()
            assert [r["action_id"] for r in page1["receipts"]] == ids[:3]
            page2 = c.get("/sent", params={"since": page1["next"]}).json()
            assert [r["action_id"] for r in page2["receipts"]] == ids[3:6]
            everything, end = read_sent(c)
            assert [r["action_id"] for r in everything] == ids
            # Resume after the first page: the rest, in order.
            rest, _ = read_sent(c, since=page1["next"])
            assert [r["action_id"] for r in rest] == ids[3:]
            # A cursor taken at the end stays valid and finds later sends.
            send(c, 8)
            later, _ = read_sent(c, since=end)
            assert [r["action_id"] for r in later] == ["act-8"]
    finally:
        srv.stop()


def test_sent_with_nothing_new_returns_no_receipts_and_the_same_cursor(
    server: FakeServer,
) -> None:
    with client_for(server) as c:
        send(c)
        _, end = read_sent(c)
        again = c.get("/sent", params={"since": end}).json()
    assert again == {"receipts": [], "next": end}


def test_sent_on_an_empty_provider_has_no_receipts(server: FakeServer) -> None:
    with client_for(server) as c:
        body = c.get("/sent").json()
    assert body["receipts"] == []
    assert isinstance(body["next"], str)


def test_sent_rejects_a_garbage_cursor(server: FakeServer) -> None:
    with client_for(server) as c:
        assert c.get("/sent", params={"since": "%%%"}).status_code == 400


# --- faults ------------------------------------------------------------------------------------


def test_429_returns_retry_after_and_records_nothing() -> None:
    srv = start(rate_429=1.0, retry_after_min_s=2, retry_after_max_s=2)
    try:
        with client_for(srv) as c:
            r = send(c)
            assert r.status_code == 429
            assert float(r.headers["Retry-After"]) == pytest.approx(2, abs=0.01)
            sends = c.get("/__sends").json()
        assert sends == []
    finally:
        srv.stop()


def test_500_returns_500_and_records_nothing() -> None:
    srv = start(rate_500=1.0)
    try:
        with client_for(srv) as c:
            assert send(c).status_code == 500
            assert c.get("/__sends").json() == []
    finally:
        srv.stop()


def test_hang_records_the_send_then_never_answers() -> None:
    srv = start(rate_hang=1.0, hang_s=0.6)
    try:
        with client_for(srv, timeout=0.2) as c:
            started = time.monotonic()
            with pytest.raises(httpx.TimeoutException):
                send(c)
            assert time.monotonic() - started < 0.55
        with httpx.Client(base_url=srv.url) as c2:
            sends = c2.get("/__sends").json()
        assert [s["action_id"] for s in sends] == ["act-1"]
    finally:
        srv.stop()


def test_hang_closes_the_connection_without_a_response_after_hang_s() -> None:
    srv = start(rate_hang=1.0, hang_s=0.3)
    try:
        with client_for(srv, timeout=3) as c:
            started = time.monotonic()
            with pytest.raises(httpx.TransportError):
                send(c)
            assert time.monotonic() - started >= 0.25
    finally:
        srv.stop()


def test_drop_records_the_send_and_closes_the_socket() -> None:
    srv = start(rate_drop=1.0)
    try:
        with client_for(srv) as c:
            with pytest.raises(httpx.TransportError):
                send(c)
            assert [s["action_id"] for s in c.get("/__sends").json()] == ["act-1"]
    finally:
        srv.stop()


def run_sequence(seed: int, n: int = 40) -> list[str]:
    srv = start(seed=seed, rate_500=0.3, rate_drop=0.3)
    outcomes = []
    try:
        with client_for(srv) as c:
            for i in range(n):
                try:
                    outcomes.append(str(send(c, i).status_code))
                except httpx.TransportError:
                    outcomes.append("drop")
    finally:
        srv.stop()
    return outcomes


def test_the_same_seed_replays_the_same_fault_sequence() -> None:
    a, b = run_sequence(5), run_sequence(5)
    assert a == b
    assert set(a) == {"200", "500", "drop"}
    assert run_sequence(6) != a


def test_faults_can_be_switched_off() -> None:
    srv = start(faults=False, rate_500=1.0)
    try:
        with client_for(srv) as c:
            assert all(send(c, n).status_code == 200 for n in range(5))
    finally:
        srv.stop()


def test_faults_apply_to_sent_by_default_and_can_be_limited_to_send() -> None:
    srv = start(rate_500=1.0)
    try:
        with client_for(srv) as c:
            assert c.get("/sent").status_code == 500
    finally:
        srv.stop()
    srv = start(rate_500=1.0, faults_on_sent=False)
    try:
        with client_for(srv) as c:
            assert c.get("/sent").status_code == 200
            assert send(c).status_code == 500
    finally:
        srv.stop()


def test_a_hang_or_drop_on_sent_records_nothing() -> None:
    srv = start(rate_drop=1.0)
    try:
        with client_for(srv) as c:
            with pytest.raises(httpx.TransportError):
                c.get("/sent")
            assert c.get("/__sends").json() == []
    finally:
        srv.stop()


# --- rate-limit windows and /stats -------------------------------------------------------------


def test_requests_inside_a_window_are_counted_and_late_ones_flagged() -> None:
    srv = start(rate_429=1.0, retry_after_min_s=0.8, retry_after_max_s=0.8)
    try:
        with client_for(srv) as c:
            opener = send(c, 1)
            assert opener.status_code == 429
            inside = send(c, 2)  # immediately: inside, not late
            assert inside.status_code == 429
            assert 0 < float(inside.headers["Retry-After"]) <= 0.8
            time.sleep(0.25)
            assert send(c, 3).status_code == 429  # more than 100 ms in: late
            stats = c.get("/stats").json()
        assert stats["total_requests"] == 3
        assert stats["total_violations"] == 2
        assert stats["late_violations"] == 1
        assert len(stats["windows"]) == 1
        window = stats["windows"][0]
        assert window["retry_after_s"] == pytest.approx(0.8)
        assert (window["requests_inside"], window["late_requests"]) == (2, 1)
        assert "opened_at" in window
    finally:
        srv.stop()


def test_stats_count_requests_per_endpoint_and_reset_clears_them(server: FakeServer) -> None:
    with client_for(server) as c:
        send(c, 1)
        send(c, 2)
        c.post("/send", json={"action_id": ""})  # invalid: still a /send request
        read_sent(c)  # two pages: one with receipts, one empty
        stats = c.get("/stats").json()
        assert stats["requests_by_endpoint"] == {"send": 3, "sent": 2}
        assert stats["total_requests"] == 5
        c.post("/__reset")
        assert c.get("/stats").json()["requests_by_endpoint"] == {"send": 0, "sent": 0}


def test_a_request_after_the_window_closes_opens_a_new_one() -> None:
    srv = start(rate_429=1.0, retry_after_min_s=0.3, retry_after_max_s=0.3)
    try:
        with client_for(srv) as c:
            send(c, 1)
            time.sleep(0.4)
            send(c, 2)
            stats = c.get("/stats").json()
        assert len(stats["windows"]) == 2
        assert [w["requests_inside"] for w in stats["windows"]] == [0, 0]
        assert stats["total_violations"] == 0
    finally:
        srv.stop()


def test_a_429_window_does_not_record_the_request_made_inside_it() -> None:
    srv = start(rate_429=1.0, retry_after_min_s=2, retry_after_max_s=2)
    try:
        with client_for(srv) as c:
            send(c, 1)
            send(c, 2)
            assert c.get("/__sends").json() == []
    finally:
        srv.stop()


def test_stats_and_devkit_endpoints_are_not_counted(server: FakeServer) -> None:
    with client_for(server) as c:
        c.get("/stats")
        c.get("/__sends")
        send(c)
        read_sent(c)
        stats = c.get("/stats").json()
    assert stats["total_requests"] == 1 + 2  # one send, two /sent pages (receipts + empty)
    assert stats["windows"] == []


# --- devkit endpoints --------------------------------------------------------------------------


def test_sends_endpoint_includes_the_body(server: FakeServer) -> None:
    with client_for(server) as c:
        send(c, 1, body="the text")
        sends = c.get("/__sends").json()
    assert sends[0]["body"] == "the text"
    assert {"receipt_id", "action_id", "recipient", "body", "sent_at"} <= set(sends[0])


def test_reset_clears_receipts_windows_and_counters_and_replays_the_seed() -> None:
    srv = start(rate_500=0.5, rate_429=0.0)
    try:
        with client_for(srv) as c:

            def outcomes() -> list[int]:
                return [send(c, n).status_code for n in range(20)]

            first = outcomes()
            assert c.post("/__reset").status_code == 200
            assert c.get("/__sends").json() == []
            assert c.get("/stats").json()["total_requests"] == 0
            assert outcomes() == first
    finally:
        srv.stop()


def test_config_changes_settings_at_runtime_and_reset_restores_the_start_settings(
    server: FakeServer,
) -> None:
    with client_for(server) as c:
        assert send(c).status_code == 200
        r = c.post("/__config", json={"faults": True, "rate_500": 1.0})
        assert r.status_code == 200
        assert r.json()["rate_500"] == 1.0
        assert send(c, 2).status_code == 500
        c.post("/__reset")
        assert send(c, 3).status_code == 200


@pytest.mark.parametrize(
    "bad",
    [{"nope": 1}, {"rate_500": 2}, {"rate_500": "x"}, {"rate_429": 0.7, "rate_500": 0.7}],
)
def test_config_rejects_bad_values(server: FakeServer, bad: dict[str, Any]) -> None:
    with client_for(server) as c:
        assert c.post("/__config", json=bad).status_code == 400


# --- settings from the environment -------------------------------------------------------------


def test_settings_from_env_reads_the_documented_variables() -> None:
    s = Settings.from_env(
        {
            "FAULT_RATE_429": "0.1",
            "FAULT_RATE_500": "0.2",
            "FAULT_RATE_HANG": "0.05",
            "FAULT_RATE_DROP": "0.05",
            "FAULT_SEED": "9",
            "RETRY_AFTER_MIN_S": "1",
            "RETRY_AFTER_MAX_S": "3",
            "HANG_S": "7",
            "PAGE_SIZE": "10",
            "FAULTS_ON_SENT": "false",
        }
    )
    assert (s.rate_429, s.rate_500, s.rate_hang, s.rate_drop) == (0.1, 0.2, 0.05, 0.05)
    assert (s.seed, s.retry_after_min_s, s.retry_after_max_s) == (9, 1, 3)
    assert (s.hang_s, s.page_size, s.faults_on_sent, s.faults) == (7, 10, False, True)


def test_settings_defaults_and_faults_off() -> None:
    s = Settings.from_env({})
    assert s.hang_s == 60 and s.faults_on_sent is True and s.faults is True
    assert Settings.from_env({"FAULTS": "off"}).faults is False


@pytest.mark.parametrize(
    "env",
    [
        {"FAULT_RATE_429": "1.5"},
        {"FAULT_RATE_500": "-0.1"},
        {"FAULT_RATE_429": "0.6", "FAULT_RATE_DROP": "0.6"},
        {"RETRY_AFTER_MIN_S": "3", "RETRY_AFTER_MAX_S": "1"},
        {"PAGE_SIZE": "0"},
        {"FAULT_SEED": "x"},
    ],
)
def test_settings_from_env_rejects_bad_values(env: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        Settings.from_env(env)
