"""Configuration: architecture section 8."""

from __future__ import annotations

import dataclasses
import os
import socket

import pytest

from dispatcher.config import Config, ConfigError, load

BASE = {"DATABASE_URL": "postgresql://u:p@db/x", "PROVIDER_URL": "http://provider"}

DURATIONS = [
    "SEND_TIMEOUT_S",
    "LEASE_S",
    "LEASE_MARGIN_S",
    "RETRY_BACKOFF_BASE_S",
    "RETRY_BACKOFF_MAX_S",
    "DEFAULT_RETRY_AFTER_S",
    "POLL_INTERVAL_S",
]


def env(**extra: str) -> dict[str, str]:
    return {**BASE, **extra}


@pytest.mark.parametrize("name", ["DATABASE_URL", "PROVIDER_URL"])
def test_missing_required_variable_names_it(name: str) -> None:
    environ = dict(BASE)
    del environ[name]
    with pytest.raises(ConfigError, match=name):
        load(environ)


@pytest.mark.parametrize("name", ["DATABASE_URL", "PROVIDER_URL"])
def test_empty_required_variable_counts_as_missing(name: str) -> None:
    with pytest.raises(ConfigError, match=name):
        load(env(**{name: ""}))


def test_defaults_match_architecture_section_8() -> None:
    cfg = load(env())
    assert cfg.database_url == BASE["DATABASE_URL"]
    assert cfg.provider_url == BASE["PROVIDER_URL"]
    assert cfg.seed_file == "seed/actions.json"
    assert cfg.send_timeout_s == 2
    assert cfg.lease_s == 10
    assert cfg.lease_margin_s == 5
    assert cfg.max_attempts == 20
    assert cfg.retry_backoff_base_s == 0.5
    assert cfg.retry_backoff_max_s == 10
    assert cfg.default_retry_after_s == 1
    assert cfg.poll_interval_s == 0.2


def test_values_are_read_from_the_environment() -> None:
    cfg = load(
        env(
            WORKER_ID="w-1",
            SEED_FILE="/tmp/x.json",
            SEND_TIMEOUT_S="0.5",
            LEASE_S="2",
            LEASE_MARGIN_S="1",
            MAX_ATTEMPTS="3",
            RETRY_BACKOFF_BASE_S="0.1",
            RETRY_BACKOFF_MAX_S="1",
            DEFAULT_RETRY_AFTER_S="2",
            POLL_INTERVAL_S="0.05",
        )
    )
    assert cfg == Config(
        database_url=BASE["DATABASE_URL"],
        provider_url=BASE["PROVIDER_URL"],
        worker_id="w-1",
        seed_file="/tmp/x.json",
        send_timeout_s=0.5,
        lease_s=2,
        lease_margin_s=1,
        max_attempts=3,
        retry_backoff_base_s=0.1,
        retry_backoff_max_s=1,
        default_retry_after_s=2,
        poll_interval_s=0.05,
    )


def test_worker_id_defaults_to_hostname_and_pid() -> None:
    assert load(env()).worker_id == f"{socket.gethostname()}-{os.getpid()}"


def test_empty_optional_variable_uses_the_default() -> None:
    assert load(env(LEASE_S="")).lease_s == 10


def test_lease_shorter_than_timeout_plus_margin_fails_at_startup() -> None:
    with pytest.raises(ConfigError, match="LEASE_S"):
        load(env(LEASE_S="9", SEND_TIMEOUT_S="5", LEASE_MARGIN_S="5"))


def test_lease_equal_to_timeout_plus_margin_is_accepted() -> None:
    assert load(env(LEASE_S="10", SEND_TIMEOUT_S="5", LEASE_MARGIN_S="5")).lease_s == 10


@pytest.mark.parametrize("name", DURATIONS)
@pytest.mark.parametrize("value", ["abc", "0", "-1", "nan", "inf"])
def test_bad_duration_fails_naming_the_variable(name: str, value: str) -> None:
    with pytest.raises(ConfigError, match=name):
        load(env(**{name: value}))


@pytest.mark.parametrize("value", ["abc", "0", "-3", "1.5"])
def test_bad_max_attempts_fails(value: str) -> None:
    with pytest.raises(ConfigError, match="MAX_ATTEMPTS"):
        load(env(MAX_ATTEMPTS=value))


def test_config_is_frozen() -> None:
    cfg = load(env())
    with pytest.raises(dataclasses.FrozenInstanceError):
        cfg.lease_s = 1  # type: ignore[misc]


def test_load_reads_the_process_environment_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://from-env/x")
    monkeypatch.setenv("PROVIDER_URL", "http://from-env")
    assert load().database_url == "postgresql://from-env/x"
