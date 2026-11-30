"""The worker entry point's startup behaviour."""

from __future__ import annotations

import pytest

from dispatcher import worker


def test_main_fails_with_a_message_when_configuration_is_invalid(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert worker.main({"PROVIDER_URL": "http://unused"}) == 1
    assert "DATABASE_URL" in capsys.readouterr().err


def test_main_fails_when_the_lease_is_shorter_than_timeout_plus_margin(
    capsys: pytest.CaptureFixture[str],
) -> None:
    env = {
        "DATABASE_URL": "postgresql://x/y",
        "PROVIDER_URL": "http://unused",
        "LEASE_S": "2",
        "SEND_TIMEOUT_S": "5",
    }
    assert worker.main(env) == 1
    assert "LEASE_S" in capsys.readouterr().err
