"""The worker's stop request must be safe to set from a signal handler (QA-P3-1).

A signal handler runs on the main thread, between two bytecodes of whatever it interrupted. If
the stop request took a lock (as `threading.Event.set` does), a signal arriving while the main
thread held that lock, or a second signal arriving while the first handler held it, would
deadlock the worker forever. `make worker` delivers SIGTERM twice (make forwards it).
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
import threading
import time

from dispatcher.worker import StopFlag


def test_a_new_flag_is_not_set_and_wait_times_out() -> None:
    flag = StopFlag()
    assert flag.is_set() is False
    started = time.monotonic()
    assert flag.wait(0.15) is False
    assert 0.1 < time.monotonic() - started < 0.5


def test_set_makes_is_set_true_and_wait_return_at_once() -> None:
    flag = StopFlag()
    flag.set()
    assert flag.is_set() is True
    started = time.monotonic()
    assert flag.wait(5) is True
    assert time.monotonic() - started < 0.1


def test_wait_wakes_promptly_when_another_thread_sets_the_flag() -> None:
    flag = StopFlag()
    threading.Timer(0.1, flag.set).start()
    started = time.monotonic()
    assert flag.wait(5) is True
    assert time.monotonic() - started < 0.5


def test_a_storm_of_signals_during_waits_never_deadlocks() -> None:
    """Hammer a process that is in `wait()` with SIGTERM and SIGINT; it must always finish."""
    script = textwrap.dedent(
        """
        import os, signal, threading, time
        from dispatcher.worker import StopFlag, install_stop_handlers

        flag = StopFlag()
        install_stop_handlers(flag)
        done = threading.Event()

        def storm() -> None:
            for i in range(3000):
                os.kill(os.getpid(), signal.SIGTERM if i % 2 else signal.SIGINT)
            done.set()

        threading.Thread(target=storm).start()
        while not done.is_set():
            flag.wait(0.0005)
        assert flag.is_set()
        print("survived")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60, check=False
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "survived"
