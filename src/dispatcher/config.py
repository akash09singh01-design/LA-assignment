"""Configuration from environment variables (architecture section 8)."""

from __future__ import annotations

import math
import os
import socket
from collections.abc import Mapping
from dataclasses import dataclass


class ConfigError(ValueError):
    """The environment does not describe a valid configuration."""


@dataclass(frozen=True)
class Config:
    database_url: str
    provider_url: str
    worker_id: str
    seed_file: str
    send_timeout_s: float
    lease_s: float
    lease_margin_s: float
    max_attempts: int
    retry_backoff_base_s: float
    retry_backoff_max_s: float
    default_retry_after_s: float
    poll_interval_s: float


def _get(environ: Mapping[str, str], name: str) -> str | None:
    """The variable's value; an empty value counts as unset."""
    value = environ.get(name, "")
    return value if value != "" else None


def _required(environ: Mapping[str, str], name: str) -> str:
    value = _get(environ, name)
    if value is None:
        raise ConfigError(f"{name} is required")
    return value


def _duration(environ: Mapping[str, str], name: str, default: float) -> float:
    raw = _get(environ, name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number of seconds, got {raw!r}") from None
    if not math.isfinite(value) or value <= 0:
        raise ConfigError(f"{name} must be a positive number of seconds, got {raw!r}")
    return value


def _positive_int(environ: Mapping[str, str], name: str, default: int) -> int:
    raw = _get(environ, name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a positive integer, got {raw!r}") from None
    if value <= 0:
        raise ConfigError(f"{name} must be a positive integer, got {raw!r}")
    return value


def load(environ: Mapping[str, str] | None = None) -> Config:
    """Build the configuration, failing with a message that names the offending variable."""
    environ = os.environ if environ is None else environ
    database_url = _required(environ, "DATABASE_URL")
    provider_url = _required(environ, "PROVIDER_URL")
    worker_id = _get(environ, "WORKER_ID") or f"{socket.gethostname()}-{os.getpid()}"
    send_timeout_s = _duration(environ, "SEND_TIMEOUT_S", 2)
    lease_s = _duration(environ, "LEASE_S", 10)
    lease_margin_s = _duration(environ, "LEASE_MARGIN_S", 5)
    if lease_s < send_timeout_s + lease_margin_s:
        raise ConfigError(
            f"LEASE_S ({lease_s:g}) must be at least SEND_TIMEOUT_S + LEASE_MARGIN_S "
            f"({send_timeout_s:g} + {lease_margin_s:g})"
        )
    return Config(
        database_url=database_url,
        provider_url=provider_url,
        worker_id=worker_id,
        seed_file=_get(environ, "SEED_FILE") or "seed/actions.json",
        send_timeout_s=send_timeout_s,
        lease_s=lease_s,
        lease_margin_s=lease_margin_s,
        max_attempts=_positive_int(environ, "MAX_ATTEMPTS", 20),
        retry_backoff_base_s=_duration(environ, "RETRY_BACKOFF_BASE_S", 0.5),
        retry_backoff_max_s=_duration(environ, "RETRY_BACKOFF_MAX_S", 10),
        default_retry_after_s=_duration(environ, "DEFAULT_RETRY_AFTER_S", 1),
        poll_interval_s=_duration(environ, "POLL_INTERVAL_S", 0.2),
    )
