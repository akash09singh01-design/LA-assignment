"""The worker's reconciliation step, stale results, the duplicate-receipt gap, and shutdown."""

from __future__ import annotations

import io
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from devkit.fake_provider.server import Settings, serve_in_thread
from dispatcher import db, log
from dispatcher import transitions as tr
from dispatcher.provider import Provider
from dispatcher.worker import Worker
from tests.support import (
    ROOT,
    fetch_action,
    history,
    make_config,
    receipt_json,
    seed_actions,
    status_counts,
    wait_until,
)

Handler = Callable[[httpx.Request], httpx.Response]


@contextmanager
def worker_with(
    db_url: str, handler: Handler, *, pass_min_age_s: float = 0.0, **overrides: str
) -> Iterator[Worker]:
    cfg = make_config(db_url, WORKER_ID="w-1", **overrides)
    provider = Provider(
        cfg.provider_url,
        timeout_s=cfg.send_timeout_s,
        default_retry_after_s=cfg.default_retry_after_s,
        transport=httpx.MockTransport(handler),
    )
    with db.connect(db_url, autocommit=True) as conn:
        yield Worker(cfg, conn, provider, pass_min_age_s=pass_min_age_s)


@pytest.fixture
def captured_log() -> io.StringIO:
    stream = io.StringIO()
    log.configure(stream=stream)
    return stream


def events(stream: io.StringIO, name: str) -> list[dict[str, Any]]:
    return [r for r in map(json.loads, stream.getvalue().splitlines()) if r["event"] == name]


EMPTY_PAGE = {"receipts": [], "next": "c0"}


def test_step_reconciles_only_when_something_is_reconciling_then_resends_proven_absent(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/send":
            raise httpx.ConnectError("provider down")
        return httpx.Response(200, json=EMPTY_PAGE)

    with worker_with(db_url, handler) as worker:
        worker.step()
        assert calls == ["/send"]  # nothing was RECONCILING before this step: no /sent request
        assert fetch_action(ac, action_id)["status"] == "RECONCILING"
        worker.step()
    assert calls == ["/send", "/sent", "/send"]  # a pass proved absence (T9), then the resend
    assert [h["transition"] for h in history(ac, action_id)] == [
        "SEED",
        "T1",
        "T6",
        "T9",
        "T1",
        "T6",
    ]


def test_a_failing_pass_does_not_stop_the_worker_or_resend_the_unknown_action(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, captured_log: io.StringIO
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    sends: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/send":
            sends.append(1)
            raise httpx.ReadTimeout("slow")
        return httpx.Response(500)

    with worker_with(
        db_url, handler, RETRY_BACKOFF_BASE_S="30", RETRY_BACKOFF_MAX_S="60"
    ) as worker:
        for _ in range(4):
            worker.step()
    assert len(sends) == 1  # never resent without proof of absence
    assert fetch_action(ac, action_id)["status"] == "RECONCILING"
    # One pass was attempted and aborted; the next waits out its backoff, not retried at once.
    assert len(events(captured_log, "reconcile_aborted")) == 1


def test_a_late_200_after_the_lease_was_recovered_is_stale_and_the_action_resolves_by_t8(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, captured_log: io.StringIO
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    sends: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/send":
            sends.append(1)
            # The response is held past the lease: another worker recovers it before it arrives.
            ac.execute("UPDATE actions SET lease_until = now() - interval '1 second'")
            assert tr.t7_expire_leases(ac, worker_id="w-other") == [action_id]
            return httpx.Response(200, json={"receipt_id": "r-late"})
        return httpx.Response(
            200,
            json={"receipts": [receipt_json(1, receipt_id="r-late")], "next": "c1"}
            if request.url.params.get("since") is None
            else {"receipts": [], "next": "c1"},
        )

    with worker_with(db_url, handler) as worker:
        worker.step()
        stale = events(captured_log, "stale_result")
        assert [(e["action_id"], e["receipt_id"]) for e in stale] == [(action_id, "r-late")]
        assert fetch_action(ac, action_id)["status"] == "RECONCILING"
        worker.step()
    row = fetch_action(ac, action_id)
    assert (row["status"], row["receipt_id"]) == ("SENT", "r-late")
    assert [h["transition"] for h in history(ac, action_id)] == ["SEED", "T1", "T7", "T8"]
    assert len(sends) == 1  # and it was never resent


def test_a_receipt_id_already_held_by_another_action_is_logged_and_changes_nothing(
    db_url: str, ac: psycopg.Connection, tmp_path: Path, captured_log: io.StringIO
) -> None:
    first, second = seed_actions(db_url, 2, tmp_path)
    with worker_with(db_url, lambda r: httpx.Response(200, json={"receipt_id": "r-same"})) as w:
        assert w.step() is True
        assert w.step() is True  # does not crash
        assert w.step() is False  # and carries on
    assert fetch_action(ac, first)["receipt_id"] == "r-same"
    row = fetch_action(ac, second)
    assert (row["status"], row["receipt_id"], row["attempt_count"]) == ("SENDING", None, 1)
    assert [h["transition"] for h in history(ac, second)] == ["SEED", "T1"]  # no state change
    (conflict,) = events(captured_log, "receipt_conflict")
    assert (conflict["action_id"], conflict["receipt_id"]) == (second, "r-same")
    assert conflict["worker_id"] == "w-1"


def test_the_conflicted_action_is_recovered_through_its_lease_like_any_other(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    first, second = seed_actions(db_url, 2, tmp_path)
    with worker_with(db_url, lambda r: httpx.Response(200, json={"receipt_id": "r-same"})) as w:
        w.step()
        w.step()
        ac.execute(
            "UPDATE actions SET lease_until = now() - interval '1 second' WHERE action_id = %s",
            [second],
        )
        assert tr.t7_expire_leases(ac, worker_id="w-other") == [second]
    assert fetch_action(ac, second)["status"] == "RECONCILING"


# --- fewer provider requests -------------------------------------------------------------------


def sent_counter(page_status: int = 500) -> tuple[Handler, list[float]]:
    """A provider whose /send times out and whose /sent answers `page_status`; /sent times."""
    sent_at: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/send":
            raise httpx.ReadTimeout("slow")
        sent_at.append(time.monotonic())
        if page_status == 200:
            return httpx.Response(200, json=EMPTY_PAGE)
        return httpx.Response(page_status)

    return handler, sent_at


def test_after_an_aborted_pass_the_worker_backs_off_before_the_next_one(
    db_url: str, tmp_path: Path
) -> None:
    seed_actions(db_url, 1, tmp_path)
    handler, sent_at = sent_counter(500)
    with worker_with(db_url, handler, RETRY_BACKOFF_BASE_S="0.3", RETRY_BACKOFF_MAX_S="5") as w:
        w.step()  # the send times out: T6
        w.step()  # pass 1 aborts on the 500
        assert len(sent_at) == 1
        for _ in range(5):
            w.step()  # steps keep polling, but no pass is attempted inside the backoff
        assert len(sent_at) == 1
        time.sleep(0.3)
        w.step()  # backoff over: pass 2 (aborts again, so the next delay doubles to 0.6 s)
        assert len(sent_at) == 2
        time.sleep(0.35)
        for _ in range(3):
            w.step()
        assert len(sent_at) == 2  # 0.35 s later is still inside the doubled delay
        time.sleep(0.3)
        w.step()
        assert len(sent_at) == 3


def test_a_complete_pass_resets_the_backoff(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    mode = {"page": 500}
    times: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/send":
            raise httpx.ReadTimeout("slow")
        times.append(time.monotonic())
        if mode["page"] == 500:
            return httpx.Response(500)
        return httpx.Response(200, json=EMPTY_PAGE)

    with worker_with(db_url, handler, RETRY_BACKOFF_BASE_S="0.2", RETRY_BACKOFF_MAX_S="5") as w:
        w.step()  # T6
        w.step()  # abort: wait 0.2 s
        time.sleep(0.25)
        mode["page"] = 200
        w.step()  # the pass completes: T9, then the action is claimed and sent again (T6)
        assert "T9" in [h["transition"] for h in history(ac, action_id)]
        mode["page"] = 500
        w.step()  # the second T6's pass aborts again...
        n = len(times)
        time.sleep(0.25)  # ...and only the base delay applies (not 0.4 s): the reset worked
        w.step()
        assert len(times) == n + 1


def test_no_pass_starts_while_a_cooldown_is_open(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    seed_actions(db_url, 1, tmp_path)
    handler, sent_at = sent_counter(200)
    with worker_with(db_url, handler) as w:
        w.step()  # T6
        ac.execute("UPDATE provider_state SET cooldown_until = now() + interval '0.5 seconds'")
        started = time.monotonic()
        w.step()  # the cooldown is open: no pass, and the claim gate waits it out
        assert sent_at == []
        assert time.monotonic() - started >= 0.45
        w.step()  # closed: now the pass runs
        assert len(sent_at) >= 1


def test_a_pass_waits_until_the_oldest_unresolved_action_is_old_enough(
    db_url: str, tmp_path: Path
) -> None:
    seed_actions(db_url, 1, tmp_path)
    handler, sent_at = sent_counter(200)
    with worker_with(db_url, handler, pass_min_age_s=0.6) as w:
        w.step()  # T6
        w.step()
        w.step()
        assert sent_at == []  # too young: unknown outcomes are batched into one later pass
        time.sleep(0.65)
        w.step()
        assert len(sent_at) == 1


# --- shutdown ----------------------------------------------------------------------------------


@contextmanager
def fake(**settings: Any) -> Iterator[Any]:
    server = serve_in_thread(Settings(**{"seed": 3, **settings}))
    try:
        yield server
    finally:
        server.stop()


def spawn_python_worker(
    db_url: str, provider_url: str, tmp_path: Path, **env: str
) -> subprocess.Popen[bytes]:
    """The worker itself (no `make` in between), so its own exit status can be checked."""
    environ = {
        **{k: v for k, v in os.environ.items() if k not in ("MAKELEVEL", "MAKEFLAGS")},
        "DATABASE_URL": db_url,
        "PROVIDER_URL": provider_url,
        "WORKER_ID": "w-solo",
        "POLL_INTERVAL_S": "0.05",
        "SEND_TIMEOUT_S": "0.5",
        "LEASE_S": "2",
        "LEASE_MARGIN_S": "1",
        **env,
    }
    with (tmp_path / "solo.out").open("wb") as out, (tmp_path / "solo.err").open("wb") as err:
        return subprocess.Popen(
            [sys.executable, "-m", "dispatcher.worker"],
            cwd=ROOT,
            env=environ,
            stdout=out,
            stderr=err,
            start_new_session=True,
        )


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_an_idle_worker_exits_0_on_sigterm_or_sigint(
    db_url: str, tmp_path: Path, sig: signal.Signals
) -> None:
    seed_actions(db_url, 1, tmp_path)
    with fake(faults=False) as server:
        proc = spawn_python_worker(db_url, server.url, tmp_path)
        assert wait_until(lambda: status_counts(db_url).get("SENT") == 1, timeout_s=20)
        time.sleep(0.3)
        started = time.monotonic()
        os.killpg(proc.pid, sig)
        assert proc.wait(timeout=10) == 0
        assert time.monotonic() - started < 2
    last = (tmp_path / "solo.out").read_text().splitlines()[-1]
    assert json.loads(last)["event"] == "worker_stopped"


def test_sigterm_mid_send_records_the_outcome_then_exits_0_and_leaves_no_open_transaction(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    (action_id,) = seed_actions(db_url, 1, tmp_path)
    with fake(rate_hang=1.0, hang_s=5.0) as server:
        proc = spawn_python_worker(db_url, server.url, tmp_path)
        assert wait_until(lambda: fetch_action(ac, action_id)["status"] == "SENDING", timeout_s=20)
        os.killpg(proc.pid, signal.SIGTERM)  # the request is in flight (the fake holds it)
        assert proc.wait(timeout=10) == 0
    row = fetch_action(ac, action_id)
    assert row["status"] == "RECONCILING"  # the send's outcome (a timeout) was recorded: T6
    assert [h["transition"] for h in history(ac, action_id)] == ["SEED", "T1", "T6"]
    open_sessions = ac.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() AND state <> 'idle'"
    ).fetchone()
    assert open_sessions == (0,)  # nothing left half-written, nobody still connected and busy


def test_sigterm_during_a_reconciliation_pass_releases_the_lock_and_exits_0(
    db_url: str, ac: psycopg.Connection, tmp_path: Path
) -> None:
    from tests.support import park

    seed_actions(db_url, 2, tmp_path)
    park(ac)
    park(ac)
    with fake(rate_hang=1.0, hang_s=5.0) as server:  # /sent hangs: the pass blocks in a request
        proc = spawn_python_worker(db_url, server.url, tmp_path)
        assert wait_until(
            lambda: (
                ac.execute(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted "
                    "AND database = "
                    "(SELECT oid FROM pg_database WHERE datname = current_database())"
                ).fetchone()
                == (1,)
            ),
            timeout_s=20,
        )
        os.killpg(proc.pid, signal.SIGTERM)
        assert proc.wait(timeout=10) == 0
    assert ac.execute(
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted "
        "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
    ).fetchone() == (0,)
    assert status_counts(db_url) == {"RECONCILING": 2}  # nothing was resolved on a partial read
