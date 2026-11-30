"""Back off before retrying an aborted reconciliation pass (bounded, the T4 formula)."""

from __future__ import annotations

from dispatcher.reconcile import PassBackoff, PassResult


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def make(clock: Clock, base_s: float = 0.5, max_s: float = 10.0) -> PassBackoff:
    return PassBackoff(base_s, max_s, clock=clock)


def aborted(error: str = "TIMEOUT") -> PassResult:
    return PassResult(ran=True, error=error)


def complete() -> PassResult:
    return PassResult(ran=True, complete=True)


def test_a_new_backoff_is_ready() -> None:
    assert make(Clock()).ready() is True


def test_after_an_aborted_pass_the_next_one_waits_the_base_delay() -> None:
    clock = Clock()
    backoff = make(clock)
    backoff.record(aborted())
    assert backoff.ready() is False
    clock.now += 0.49
    assert backoff.ready() is False
    clock.now += 0.02
    assert backoff.ready() is True


def test_consecutive_aborts_double_the_delay_up_to_the_cap() -> None:
    clock = Clock()
    backoff = make(clock, base_s=0.5, max_s=3.0)
    delays = []
    for _ in range(6):
        backoff.record(aborted())
        before = clock.now
        while not backoff.ready():
            clock.now += 0.01
        delays.append(round(clock.now - before, 1))
    assert delays == [0.5, 1.0, 2.0, 3.0, 3.0, 3.0]


def test_a_complete_pass_resets_the_delay() -> None:
    clock = Clock()
    backoff = make(clock)
    for _ in range(4):
        backoff.record(aborted())
    clock.now += 100
    backoff.record(complete())
    assert backoff.ready() is True
    backoff.record(aborted())
    clock.now += 0.51
    assert backoff.ready() is True  # back to the base delay, not 8 s


def test_a_pass_that_did_not_run_changes_nothing() -> None:
    clock = Clock()
    backoff = make(clock)
    backoff.record(aborted())
    backoff.record(PassResult(ran=False, locked_out=True))
    backoff.record(PassResult(ran=False))
    assert backoff.ready() is False  # still waiting out the earlier abort
    clock.now += 0.51
    assert backoff.ready() is True


def test_a_pass_stopped_by_shutdown_is_not_a_provider_failure() -> None:
    backoff = make(Clock())
    backoff.record(aborted("STOPPING"))
    assert backoff.ready() is True


def test_a_rate_limited_pass_also_backs_off() -> None:
    backoff = make(Clock())
    backoff.record(aborted("RATE_LIMITED"))
    assert backoff.ready() is False
