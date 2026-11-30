"""The worker loop (architecture section 2) and the `python -m dispatcher.worker` entry point.

One step at a time, with at most one provider request in flight:
1. Recover: T7 for every `SENDING` action whose lease has expired.
2. Reconcile: if an action is `RECONCILING` and no other worker holds the reconciler lock, run
   one reconciliation pass (T8-T10, `dispatcher.reconcile`).
3. Claim: pass the cooldown gate and claim one action (T1), or wait `POLL_INTERVAL_S`.
4. Send: `POST /send` and record the outcome, unless the claim is older than `LEASE_MARGIN_S`.
"""

from __future__ import annotations

import logging
import signal
import sys
import time
from collections.abc import Mapping
from types import FrameType
from typing import Any

import psycopg
from psycopg import errors

from dispatcher import config, db, gate, log, reconcile
from dispatcher import transitions as tr
from dispatcher.provider import Category, Provider, SendResult


class Shutdown(Exception):
    """Raised while waiting when the worker has been asked to stop."""


class StopFlag:
    """A stop request that is safe to set from a signal handler.

    A handler runs on the main thread between two bytecodes of whatever it interrupted, so it must
    not take a lock: `threading.Event.set` does, and deadlocks if the signal lands while the main
    thread holds that lock or a second signal lands inside the first handler (`make` forwards
    SIGTERM, so a worker gets it twice). This flag is a plain bool; `wait` polls it.
    """

    _POLL_S = 0.05

    def __init__(self) -> None:
        self._set = False

    def set(self) -> None:
        self._set = True

    def is_set(self) -> bool:
        return self._set

    def wait(self, timeout: float) -> bool:
        """Sleep up to `timeout` seconds, waking within ~50 ms of the flag being set."""
        deadline = time.monotonic() + timeout
        while not self._set:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(remaining, self._POLL_S))
        return True


def install_stop_handlers(flag: StopFlag) -> None:
    """Make SIGINT and SIGTERM request a stop: finish the current action, then exit."""

    def request_stop(signum: int, frame: FrameType | None) -> None:
        flag.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)


class Worker:
    def __init__(
        self,
        cfg: config.Config,
        conn: psycopg.Connection,
        provider: Provider,
        stop: StopFlag | None = None,
        pass_min_age_s: float | None = None,
    ) -> None:
        self.cfg = cfg
        self.conn = conn
        self.provider = provider
        self.stop = stop if stop is not None else StopFlag()
        self.pass_min_age_s = reconcile.MIN_PASS_AGE_S if pass_min_age_s is None else pass_min_age_s
        self._pass_backoff = reconcile.PassBackoff(
            cfg.retry_backoff_base_s, cfg.retry_backoff_max_s
        )

    # -- helpers ------------------------------------------------------------------------------

    def _log(self, event: str, level: int = logging.INFO, **fields: Any) -> None:
        log.event(event, level, worker_id=self.cfg.worker_id, **fields)

    def _wait(self, seconds: float) -> None:
        """Sleep, waking early when asked to stop (then raise Shutdown)."""
        if self.stop.wait(seconds):
            raise Shutdown

    def _cooldown_wait(self, seconds: float) -> None:
        self._log("cooldown_wait", seconds=round(seconds, 3))
        self._wait(seconds)

    # -- the loop -----------------------------------------------------------------------------

    def run(self) -> None:
        self._log("worker_started", lease_s=self.cfg.lease_s, max_attempts=self.cfg.max_attempts)
        try:
            while not self.stop.is_set():
                self.step()
        except Shutdown:
            pass
        finally:
            self._log("worker_stopped")

    def step(self) -> bool:
        """One pass of the loop. Returns True if it claimed an action."""
        for action_id in tr.t7_expire_leases(self.conn, worker_id=self.cfg.worker_id):
            self._log("lease_expired", logging.WARNING, action_id=action_id, transition="T7")
        self.reconcile()
        claimed = self._claim()
        if claimed is None:
            self.stop.wait(self.cfg.poll_interval_s)
            return False
        claim, claimed_at = claimed
        self._log(
            "claimed", action_id=claim.action_id, attempt=claim.attempt_count, transition="T1"
        )
        self.send_claimed(claim, claimed_at)
        return True

    def reconcile(self) -> None:
        """Loop step 2: one reconciliation pass if one is due and the lock is free.

        A pass is attempted only when it can help (`reconcile.pass_due`: an action is old enough
        and no cooldown is open) and never right after an aborted one (`PassBackoff`): every
        provider request risks a `429` window that stalls all workers. The pass logs its own
        events, stops between pages when the worker is asked to stop, and waits out the shared
        cooldown (through the gate) before every `/sent` request.
        """
        if not self._pass_backoff.ready() or not reconcile.pass_due(self.conn, self.pass_min_age_s):
            return
        result = reconcile.run_pass(
            self.conn,
            self.provider,
            worker_id=self.cfg.worker_id,
            max_attempts=self.cfg.max_attempts,
            wait=self._cooldown_wait,
            should_stop=self.stop.is_set,
        )
        self._pass_backoff.record(result)

    def _claim(self) -> tuple[tr.Claim, float] | None:
        """Pass the cooldown gate and claim one action. Returns the claim and its start time."""

        def claim_inside_gate() -> tuple[tr.Claim, float] | None:
            started = time.monotonic()
            claim = tr.t1_claim(self.conn, worker_id=self.cfg.worker_id, lease_s=self.cfg.lease_s)
            return None if claim is None else (claim, started)

        return gate.run(self.conn, claim_inside_gate, wait=self._cooldown_wait)

    # -- sending ------------------------------------------------------------------------------

    def send_claimed(self, claim: tr.Claim, claimed_at: float) -> None:
        """Send a claimed action and record the outcome.

        `claimed_at` is the worker's monotonic time when the claim began. A claim older than
        `LEASE_MARGIN_S` is not sent: the lease is left to expire (T7) rather than risk a send
        that outlives it.
        """
        age = time.monotonic() - claimed_at
        if age > self.cfg.lease_margin_s:
            self._log(
                "claim_too_old",
                logging.WARNING,
                action_id=claim.action_id,
                age_s=round(age, 3),
            )
            return
        result = self.provider.send(claim.action_id, claim.recipient, claim.body)
        self._record(claim, result)

    def _record(self, claim: tr.Claim, result: SendResult) -> None:
        cfg, conn = self.cfg, self.conn
        action_id, token, worker_id = claim.action_id, claim.lease_token, cfg.worker_id
        fields: dict[str, Any] = {
            "action_id": claim.action_id,
            "attempt": claim.attempt_count,
            "http_status": result.http_status,
            "outcome": result.outcome,
        }
        applied: str | None

        if result.category is Category.OK:
            assert result.receipt_id is not None
            try:
                ok = tr.t2_complete(
                    conn,
                    action_id=action_id,
                    lease_token=token,
                    worker_id=worker_id,
                    receipt_id=result.receipt_id,
                    http_status=result.http_status or 200,
                )
            except errors.UniqueViolation as exc:
                if exc.diag.constraint_name != "actions_receipt_id_key":
                    raise
                # The provider returned a receipt_id that another action already holds. That
                # breaks the provider contract (architecture section 5, anomalies): log it, change
                # nothing. The lease is left to expire (T7); reconciliation decides from /sent.
                self._log(
                    "receipt_conflict", logging.WARNING, receipt_id=result.receipt_id, **fields
                )
                return
            applied = "T2" if ok else None
            fields["receipt_id"] = result.receipt_id
            event = "sent"
        elif result.category is Category.RATE_LIMITED:
            retry_after = (
                result.retry_after_s
                if result.retry_after_s is not None
                else cfg.default_retry_after_s
            )
            applied = tr.t3_rate_limited(
                conn,
                action_id=action_id,
                lease_token=token,
                worker_id=worker_id,
                retry_after_s=retry_after,
                max_attempts=cfg.max_attempts,
            )
            fields["retry_after_s"] = retry_after
            event = "rate_limited" if applied != "T5" else "failed"
        elif result.category is Category.SERVER_ERROR:
            delay = tr.backoff_s(
                claim.attempt_count, cfg.retry_backoff_base_s, cfg.retry_backoff_max_s
            )
            applied = tr.t4_server_error(
                conn,
                action_id=action_id,
                lease_token=token,
                worker_id=worker_id,
                backoff_s=delay,
                max_attempts=cfg.max_attempts,
            )
            fields["backoff_s"] = delay
            event = "retry_scheduled" if applied != "T5" else "failed"
        elif result.category is Category.REJECTED:
            ok = tr.t5_reject(
                conn,
                action_id=action_id,
                lease_token=token,
                worker_id=worker_id,
                http_status=result.http_status or 0,
                detail=result.detail,
            )
            applied = "T5" if ok else None
            event = "failed"
        else:  # UNKNOWN: the provider may have sent; reconciliation decides (Phase 4)
            ok = tr.t6_unknown(
                conn,
                action_id=action_id,
                lease_token=token,
                worker_id=worker_id,
                outcome=result.outcome,
                http_status=result.http_status,
                detail=result.detail,
            )
            applied = "T6" if ok else None
            fields["detail"] = result.detail
            event = "outcome_unknown"

        if applied is None:
            self._log("stale_result", logging.WARNING, **fields)
            return
        level = (
            logging.INFO
            if event in ("sent", "rate_limited", "retry_scheduled")
            else logging.WARNING
        )
        self._log(event, level, transition=applied, **fields)


def main(environ: Mapping[str, str] | None = None) -> int:
    try:
        cfg = config.load(environ)
    except config.ConfigError as exc:
        print(f"worker: {exc}", file=sys.stderr)
        return 1
    log.configure(cfg.worker_id)
    stop = StopFlag()
    install_stop_handlers(stop)

    provider = Provider(
        cfg.provider_url,
        timeout_s=cfg.send_timeout_s,
        default_retry_after_s=cfg.default_retry_after_s,
    )
    try:
        with db.connect(cfg.database_url, autocommit=True) as conn:
            Worker(cfg, conn, provider, stop).run()
    finally:
        provider.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
