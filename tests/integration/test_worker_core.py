"""The worker loop (architecture section 2, steps 1, 3 and 4; step 2 arrives in Phase 4)."""

from __future__ import annotations

import io
import json
import signal
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
from psycopg.pq import TransactionStatus

from devkit import verify_local
from devkit.fake_provider.server import FakeServer, Settings, serve_in_thread
from dispatcher import db, log
from dispatcher import transitions as tr
from dispatcher.config import Config
from dispatcher.provider import Provider
from dispatcher.worker import StopFlag, Worker
from scripts import generate_actions as gen
from tests.support import (
    fetch_action,
    history,
    make_config,
    seed_actions,
    spawn_worker,
    status_counts,
    wait_until,
)

Handler = Callable[[httpx.Request], httpx.Response]


# --- harness -----------------------------------------------------------------------------------


def provider_for(cfg: Config, transport: httpx.BaseTransport | None = None) -> Provider:
    return Provider(
        cfg.provider_url,
        timeout_s=cfg.send_timeout_s,
        default_retry_after_s=cfg.default_retry_after_s,
        transport=transport,
    )


@contextmanager
def worker_with(
    db_url: str, handler: Handler, worker_id: str = "w-1", **overrides: str
) -> Iterator[Worker]:
    """One worker whose provider is an in-process fake of the HTTP boundary (MockTransport)."""
    cfg = make_config(db_url, WORKER_ID=worker_id, **overrides)
    with db.connect(db_url, autocommit=True) as conn:
        provider = provider_for(cfg, httpx.MockTransport(handler))
        yield Worker(cfg, conn, provider, pass_min_age_s=0.0)


def ok_handler(counter: list[int] | None = None) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        n = len(counter) + 1 if counter is not None else 1
        if counter is not None:
            counter.append(n)
        return httpx.Response(200, json={"receipt_id": f"r-{n}"})

    return handler


def step_until(worker: Worker, done: Callable[[], bool], max_steps: int = 300) -> None:
    for _ in range(max_steps):
        if done():
            return
        worker.step()
    raise AssertionError("condition not reached")


@pytest.fixture
def captured_log() -> io.StringIO:
    stream = io.StringIO()
    log.configure(stream=stream)
    return stream


def events(stream: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in stream.getvalue().splitlines()]


def last_history(conn: psycopg.Connection, action_id: str) -> dict[str, Any]:
    return history(conn, action_id)[-1]


# --- one worker, injected HTTP -----------------------------------------------------------------


def test_step_claims_sends_and_records_the_receipt(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    requests: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        return httpx.Response(200, json={"receipt_id": "r-abc"})

    with worker_with(db_url, handler) as worker:
        assert worker.step() is True
        row = fetch_action(ac, action_id)
        assert (row["status"], row["receipt_id"], row["attempt_count"]) == ("SENT", "r-abc", 1)
        assert requests == [
            {"action_id": action_id, "recipient": row["recipient"], "body": row["body"]}
        ]
        assert [h["transition"] for h in history(ac, action_id)] == ["SEED", "T1", "T2"]
        assert last_history(ac, action_id)["worker_id"] == "w-1"
        assert worker.step() is False  # nothing left


def test_no_database_transaction_is_open_during_the_provider_call(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    seed_actions(db_url, 1, tmp_path)
    seen: list[Any] = []

    with db.connect(db_url, autocommit=True) as observer:

        def handler(request: httpx.Request) -> httpx.Response:
            pid = worker_pid[0]
            state = observer.execute(
                "SELECT state FROM pg_stat_activity WHERE pid = %s", [pid]
            ).fetchone()
            seen.append((worker_conn[0].info.transaction_status, state))
            return httpx.Response(200, json={"receipt_id": "r-1"})

        worker_conn: list[psycopg.Connection] = []
        worker_pid: list[int] = []
        with worker_with(db_url, handler) as worker:
            worker_conn.append(worker.conn)
            worker_pid.append(worker.conn.info.backend_pid)
            worker.step()
    assert seen == [(TransactionStatus.IDLE, ("idle",))]


@pytest.mark.parametrize(
    ("handler_factory", "outcome"),
    [
        (lambda: lambda r: httpx.Response(200, content=b"<html>"), "INVALID_RESPONSE"),
        (lambda: lambda r: httpx.Response(200, json={"receipt_id": ""}), "INVALID_RESPONSE"),
        (lambda: lambda r: httpx.Response(502), "INVALID_RESPONSE"),
        (lambda: lambda r: httpx.Response(503), "INVALID_RESPONSE"),
        (lambda: _raise(httpx.ReadTimeout("slow")), "TIMEOUT"),
        (lambda: _raise(httpx.ConnectError("refused")), "CONNECTION_ERROR"),
        (lambda: _raise(httpx.RemoteProtocolError("dropped")), "CONNECTION_ERROR"),
    ],
)
def test_an_unknown_outcome_parks_the_action_in_reconciling_and_is_never_resent(
    db_url: str,
    ac: psycopg.Connection,
    tmp_path: Path,
    handler_factory: Callable[[], Handler],
    outcome: str,
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    calls: list[int] = []
    inner = handler_factory()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/send":
            calls.append(1)
        return inner(request)  # the same fault for /sent: reconciliation cannot prove absence

    with worker_with(db_url, handler) as worker:
        worker.step()
        for _ in range(5):
            worker.step()
    row = fetch_action(ac, action_id)
    assert row["status"] == "RECONCILING" and row["reconcile_after"] is not None
    assert row["attempt_count"] == 1 and len(calls) == 1
    t = last_history(ac, action_id)
    assert (t["transition"], t["outcome"]) == ("T6", outcome)


def _raise(exc: Exception) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        raise exc

    return handler


@pytest.mark.parametrize("status", [400, 404, 422])
def test_a_4xx_fails_the_action(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, status: int
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    with worker_with(db_url, lambda r: httpx.Response(status, json={"error": "no"})) as worker:
        worker.step()
    row = fetch_action(ac, action_id)
    assert row["status"] == "FAILED" and str(status) in row["failure_reason"]
    assert (last_history(ac, action_id)["transition"], last_history(ac, action_id)["outcome"]) == (
        "T5",
        "REJECTED",
    )


def test_a_500_goes_back_to_pending_with_backoff_then_succeeds(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    attempts: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(1)
        if len(attempts) < 3:
            return httpx.Response(500)
        return httpx.Response(200, json={"receipt_id": "r-3"})

    with worker_with(db_url, handler, RETRY_BACKOFF_BASE_S="0.1", RETRY_BACKOFF_MAX_S="1") as w:
        w.step()
        row = fetch_action(ac, action_id)
        assert row["status"] == "PENDING" and row["attempt_count"] == 1
        started = time.monotonic()
        step_until(w, lambda: fetch_action(ac, action_id)["status"] == "SENT")
        assert time.monotonic() - started >= 0.25  # backed off 0.1 s, then 0.2 s
    assert fetch_action(ac, action_id)["attempt_count"] == 3
    transitions = [h["transition"] for h in history(ac, action_id)]
    assert transitions == ["SEED", "T1", "T4", "T1", "T4", "T1", "T2"]


def test_a_429_sets_the_shared_cooldown_and_the_next_claim_waits_for_it(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, captured_log: io.StringIO
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    sent_at: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent_at.append(time.monotonic())
        if len(sent_at) == 1:
            return httpx.Response(429, headers={"Retry-After": "0.6"})
        return httpx.Response(200, json={"receipt_id": "r-1"})

    with worker_with(db_url, handler) as worker:
        worker.step()
        row = fetch_action(ac, action_id)
        assert row["status"] == "PENDING"
        cooldown = ac.execute("SELECT cooldown_until > now() FROM provider_state").fetchone()
        assert cooldown == (True,)
        step_until(worker, lambda: fetch_action(ac, action_id)["status"] == "SENT")
    assert sent_at[1] - sent_at[0] >= 0.55
    names = [e["event"] for e in events(captured_log)]
    assert "rate_limited" in names and "cooldown_wait" in names


@pytest.mark.parametrize("status", [429, 500])
def test_a_retryable_outcome_at_max_attempts_fails_the_action(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, status: int
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    handler = lambda r: httpx.Response(status, headers={"Retry-After": "0.05"})  # noqa: E731
    with worker_with(
        db_url, handler, MAX_ATTEMPTS="2", RETRY_BACKOFF_BASE_S="0.01", RETRY_BACKOFF_MAX_S="0.02"
    ) as worker:
        step_until(worker, lambda: fetch_action(ac, action_id)["status"] == "FAILED")
    row = fetch_action(ac, action_id)
    assert (row["attempt_count"], row["failure_reason"]) == (2, "max attempts exceeded")
    assert last_history(ac, action_id)["outcome"] == "MAX_ATTEMPTS"


def test_a_late_result_after_the_lease_was_recovered_is_stale_and_logged(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, captured_log: io.StringIO
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        # While the worker waits for the provider, its lease expires and another worker recovers it.
        ac.execute("UPDATE actions SET lease_until = now() - interval '1 second'")
        assert tr.t7_expire_leases(ac, worker_id="w-other") == [action_id]
        return httpx.Response(200, json={"receipt_id": "r-late"})

    with worker_with(db_url, handler) as worker:
        worker.step()
    row = fetch_action(ac, action_id)
    assert row["status"] == "RECONCILING" and row["receipt_id"] is None
    assert [h["transition"] for h in history(ac, action_id)] == ["SEED", "T1", "T7"]
    stale = [e for e in events(captured_log) if e["event"] == "stale_result"]
    assert len(stale) == 1
    assert (stale[0]["action_id"], stale[0]["receipt_id"]) == (action_id, "r-late")


@pytest.mark.parametrize(
    ("respond", "outcome"),
    [
        (lambda: httpx.Response(200, json={"receipt_id": "r-late"}), "OK"),
        (lambda: httpx.Response(200, content=b"<html>"), "INVALID_RESPONSE"),
        (lambda: httpx.Response(429, headers={"Retry-After": "0.05"}), "RATE_LIMITED"),
        (lambda: httpx.Response(500), "SERVER_ERROR"),
        (lambda: httpx.Response(404), "REJECTED"),
        (lambda: httpx.Response(503), "INVALID_RESPONSE"),
        (lambda: _raise_now(httpx.ReadTimeout("slow")), "TIMEOUT"),
        (lambda: _raise_now(httpx.RemoteProtocolError("dropped")), "CONNECTION_ERROR"),
    ],
)
def test_a_stale_result_of_any_kind_is_logged_and_never_crashes_the_worker(
    db_url: str,
    ac: psycopg.Connection,
    tmp_path: Path,
    captured_log: io.StringIO,
    respond: Callable[[], httpx.Response],
    outcome: str,
) -> None:
    """QA-P3-2: a worker paused past its lease gets its result back after T7 recovered the lease."""
    (action_id,) = seed_actions(db_url, 1, tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/sent":
            return httpx.Response(500)  # reconciliation cannot read: the action stays parked
        ac.execute("UPDATE actions SET lease_until = now() - interval '1 second'")
        assert tr.t7_expire_leases(ac, worker_id="w-other") == [action_id]
        return respond()

    with worker_with(db_url, handler) as worker:
        assert worker.step() is True  # no exception
        assert worker.step() is False  # and the loop carries on
    row = fetch_action(ac, action_id)
    assert row["status"] == "RECONCILING" and row["receipt_id"] is None
    assert [h["transition"] for h in history(ac, action_id)] == ["SEED", "T1", "T7"]
    stale = [e for e in events(captured_log) if e["event"] == "stale_result"]
    assert [(e["action_id"], e["outcome"]) for e in stale] == [(action_id, outcome)]


def _raise_now(exc: Exception) -> httpx.Response:
    raise exc


def test_a_claim_older_than_the_lease_margin_is_not_sent(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, captured_log: io.StringIO
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(200, json={"receipt_id": "r-1"})

    with worker_with(db_url, handler, LEASE_S="2", LEASE_MARGIN_S="1") as worker:
        claim = tr.t1_claim(worker.conn, worker_id="w-1", lease_s=2)
        assert claim is not None
        worker.send_claimed(claim, claimed_at=time.monotonic() - 1.5)  # older than the margin
        assert calls == []
        assert fetch_action(ac, action_id)["status"] == "SENDING"  # left to expire
        assert "claim_too_old" in [e["event"] for e in events(captured_log)]
        assert wait_until(
            lambda: bool(tr.t7_expire_leases(ac, worker_id="w-2")) or False, timeout_s=5
        )
    assert fetch_action(ac, action_id)["status"] == "RECONCILING"
    assert calls == []


def test_a_claim_younger_than_the_margin_is_sent(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    with worker_with(db_url, ok_handler(), LEASE_S="2", LEASE_MARGIN_S="1") as worker:
        claim = tr.t1_claim(worker.conn, worker_id="w-1", lease_s=2)
        assert claim is not None
        worker.send_claimed(claim, claimed_at=time.monotonic() - 0.5)
    assert fetch_action(ac, action_id)["status"] == "SENT"


def test_run_stops_when_asked_and_between_actions(db_url: str, tmp_path: Path) -> None:
    seed_actions(db_url, 3, tmp_path)
    stop = StopFlag()
    cfg = make_config(db_url)
    with db.connect(db_url, autocommit=True) as conn:
        worker = Worker(
            cfg, conn, provider_for(cfg, httpx.MockTransport(ok_handler([]))), stop=stop
        )
        thread = threading.Thread(target=worker.run)
        thread.start()
        assert wait_until(lambda: status_counts(db_url).get("SENT") == 3)
        stop.set()
        thread.join(timeout=5)
        assert not thread.is_alive()


# --- workers against the fake provider ---------------------------------------------------------


@contextmanager
def fake_provider(**settings: Any) -> Iterator[FakeServer]:
    server = serve_in_thread(Settings(**{"seed": 11, "hang_s": 2.0, **settings}))
    try:
        yield server
    finally:
        server.stop()


@contextmanager
def worker_threads(db_url: str, provider_url: str, count: int, **overrides: str) -> Iterator[None]:
    stop = StopFlag()
    failures: list[BaseException] = []

    def run(n: int) -> None:
        try:
            cfg = make_config(db_url, provider_url, WORKER_ID=f"w-{n}", **overrides)
            with db.connect(db_url, autocommit=True) as conn:
                provider = provider_for(cfg)
                Worker(cfg, conn, provider, stop=stop, pass_min_age_s=0.0).run()
        except BaseException as exc:
            failures.append(exc)

    threads = [threading.Thread(target=run, args=(n,)) for n in range(count)]
    for t in threads:
        t.start()
    try:
        yield
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=15)
    assert failures == []


def sends(provider_url: str) -> list[dict[str, Any]]:
    with httpx.Client(base_url=provider_url) as c:
        return list(c.get("/__sends").json())


def test_one_worker_drains_20_actions_and_the_receipts_match_the_providers(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    ids = seed_actions(db_url, 20, tmp_path)
    with fake_provider(faults=False) as server:
        with worker_threads(db_url, server.url, 1):
            assert wait_until(lambda: status_counts(db_url).get("SENT") == 20)
        recorded = sends(server.url)
    assert sorted(s["action_id"] for s in recorded) == sorted(ids)
    mine = {
        r[0]: (r[1], r[2], r[3])
        for r in ac.execute("SELECT action_id, receipt_id, recipient, body FROM actions").fetchall()
    }
    for s in recorded:
        assert mine[s["action_id"]] == (s["receipt_id"], s["recipient"], s["body"])


def test_three_make_worker_processes_send_100_actions_exactly_once(
    db_url: str, tmp_path: Path
) -> None:
    seed_actions(db_url, 100, tmp_path)
    seed_entries = gen.generate(100, 42)  # the same entries seed_actions loaded
    with fake_provider(faults=False) as server:
        procs = [spawn_worker(db_url, server.url, f"w-{n}", tmp_path) for n in range(3)]
        try:
            assert wait_until(lambda: status_counts(db_url).get("SENT") == 100, timeout_s=60)
        finally:
            for p in procs:
                p.stop()
        # `make` itself exits on SIGTERM; the worker's last line shows it stopped cleanly.
        assert all('"worker_stopped"' in p.stdout for p in procs), [p.stderr for p in procs]
        receipts, stats = verify_local.fetch(server.url)
    report = verify_local.check(seed_entries, receipts, stats)
    assert report.warnings == [] and (report.sent, report.duplicates) == (100, 0)
    assert len(receipts) == 100
    with psycopg.connect(db_url, autocommit=True) as c:
        claimers = c.execute(
            "SELECT DISTINCT worker_id FROM action_history WHERE transition = 'T1'"
        ).fetchall()
    assert len(claimers) >= 2  # the work was shared


def test_429s_pause_every_worker_and_none_starts_a_request_inside_a_window(
    db_url: str, tmp_path: Path
) -> None:
    seed_actions(db_url, 30, tmp_path)
    seed_entries = gen.generate(30, 42)
    with fake_provider(rate_429=1.0, retry_after_min_s=0.5, retry_after_max_s=0.5) as server:
        with worker_threads(db_url, server.url, 3, DEFAULT_RETRY_AFTER_S="0.5"):
            time.sleep(2.2)  # several windows pass with every request answered 429
            assert status_counts(db_url).get("SENT", 0) == 0
            with httpx.Client(base_url=server.url) as c:
                c.post("/__config", json={"rate_429": 0.0})
            assert wait_until(lambda: status_counts(db_url).get("SENT") == 30, timeout_s=30)
        receipts, stats = verify_local.fetch(server.url)
    # Each window may see the requests that were already on their way (at most one per worker),
    # and never more; that is what verify.py's check 3 allows.
    report = verify_local.check(seed_entries, receipts, stats)
    assert len(stats["windows"]) >= 3
    assert report.violating_windows == 0 and report.late <= 3, stats
    assert report.warnings == []


def test_500s_are_retried_with_backoff_until_every_action_is_sent(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    ids = seed_actions(db_url, 20, tmp_path)
    with fake_provider(rate_500=0.5) as server:
        with worker_threads(db_url, server.url, 2, MAX_ATTEMPTS="50"):
            assert wait_until(lambda: status_counts(db_url).get("SENT") == 20, timeout_s=30)
        recorded = sends(server.url)
    assert sorted(s["action_id"] for s in recorded) == sorted(ids)  # exactly one send each
    retried = ac.execute("SELECT count(*) FROM action_history WHERE transition = 'T4'").fetchone()
    assert retried is not None and retried[0] > 0


@pytest.mark.parametrize("fault", ["rate_hang", "rate_drop"])
def test_a_hang_or_drop_parks_the_action_in_reconciling_and_it_is_not_resent(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, fault: str
) -> None:
    ids = seed_actions(db_url, 4, tmp_path)
    with fake_provider(**{fault: 1.0}) as server:
        with worker_threads(db_url, server.url, 2):
            assert wait_until(lambda: status_counts(db_url).get("RECONCILING") == 4, timeout_s=30)
            time.sleep(1.0)  # a resend would show up now
        recorded = sends(server.url)
    assert sorted(s["action_id"] for s in recorded) == sorted(ids)
    rows = ac.execute("SELECT DISTINCT attempt_count FROM actions").fetchall()
    assert rows == [(1,)]
    outcomes = {
        r[0] for r in ac.execute("SELECT outcome FROM action_history WHERE transition = 'T6'")
    }
    assert outcomes <= {"TIMEOUT", "CONNECTION_ERROR"} and outcomes


def test_kill_9_mid_send_another_worker_moves_the_action_to_reconciling_within_the_lease(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    env = {"SEND_TIMEOUT_S": "3", "LEASE_MARGIN_S": "1", "LEASE_S": "4"}
    with fake_provider(rate_hang=1.0, hang_s=10.0) as server:
        victim = spawn_worker(db_url, server.url, "w-victim", tmp_path, **env)
        survivor = None
        try:
            assert wait_until(
                lambda: fetch_action(ac, action_id)["status"] == "SENDING", timeout_s=20
            ), victim.stderr
            assert fetch_action(ac, action_id)["lease_owner"] == "w-victim"
            survivor = spawn_worker(db_url, server.url, "w-survivor", tmp_path, **env)
            victim.kill9()
            killed_at = time.monotonic()
            assert wait_until(
                lambda: fetch_action(ac, action_id)["status"] == "RECONCILING", timeout_s=15
            ), survivor.stderr
            assert time.monotonic() - killed_at < 4 + 3  # within LEASE_S plus polling slack
            time.sleep(1.0)  # and nothing resends it
        finally:
            if survivor is not None:
                survivor.stop()
        assert len(sends(server.url)) == 1
    t7 = last_history(ac, action_id)
    assert (t7["transition"], t7["outcome"], t7["worker_id"]) == (
        "T7",
        "LEASE_EXPIRED",
        "w-survivor",
    )


def test_sigterm_to_every_process_group_stops_every_worker_even_though_make_forwards_it_twice(
    db_url: str, tmp_path: Path
) -> None:
    """QA-P3-1: the graders signal the whole group; the worker receives SIGTERM twice."""
    seed_actions(db_url, 1, tmp_path)
    with fake_provider(faults=False) as server:
        procs = [spawn_worker(db_url, server.url, f"w-{n}", tmp_path) for n in range(6)]
        assert wait_until(lambda: status_counts(db_url).get("SENT") == 1, timeout_s=30)
        time.sleep(0.5)  # every worker is now idling in its poll loop
        for p in procs:
            p.signal_group(signal.SIGTERM)
        stopped = wait_until(lambda: all(p.proc.poll() is not None for p in procs), timeout_s=10)
        survivors = [p for p in procs if p.proc.poll() is None]
        for p in survivors:  # never leave a hung worker behind
            p.kill9()
    assert stopped, f"{len(survivors)} workers ignored SIGTERM"
    assert all('"worker_stopped"' in p.stdout for p in procs)


def test_worker_log_lines_are_json_with_worker_id_and_event(db_url: str, tmp_path: Path) -> None:
    seed_actions(db_url, 5, tmp_path)
    with fake_provider(faults=False) as server:
        worker = spawn_worker(db_url, server.url, "w-log", tmp_path)
        assert wait_until(lambda: status_counts(db_url).get("SENT") == 5, timeout_s=30), (
            worker.stderr
        )
        worker.stop()
    assert worker.stderr == ""
    lines = worker.stdout.splitlines()
    assert lines
    records = [json.loads(line) for line in lines]  # every line is valid JSON
    assert all(r["worker_id"] == "w-log" and r["event"] and r["level"] and r["ts"] for r in records)
    names = [r["event"] for r in records]
    assert names[0] == "worker_started" and names[-1] == "worker_stopped"
    for event in ("claimed", "sent"):
        per_action = [r for r in records if r["event"] == event]
        assert len(per_action) == 5 and all(r["action_id"].startswith("act-") for r in per_action)
