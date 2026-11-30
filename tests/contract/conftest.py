"""Provider conformance suite fixtures.

The suite runs against whatever provider `PROVIDER_URL` points to. If nothing is listening there
and the URL is local, it starts the devkit fake provider on that address for the session.

Tests that need to force a fault use the devkit control endpoints (`POST /__config`,
`POST /__reset`). A provider without them (the real one) skips those tests.
"""

from __future__ import annotations

import os
import urllib.parse
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest

from devkit.fake_provider.server import Settings, serve_in_thread

DEFAULT_PROVIDER_URL = "http://127.0.0.1:8080"
QUIET: dict[str, Any] = {
    "faults": True,
    "rate_429": 0.0,
    "rate_500": 0.0,
    "rate_hang": 0.0,
    "rate_drop": 0.0,
}


def _reachable(url: str) -> bool:
    try:
        httpx.get(f"{url}/stats", timeout=2)
    except httpx.TransportError:
        return False
    return True


@pytest.fixture(scope="session")
def provider_url() -> Iterator[str]:
    url = os.environ.get("PROVIDER_URL", DEFAULT_PROVIDER_URL).rstrip("/")
    if _reachable(url):
        yield url
        return
    parts = urllib.parse.urlsplit(url)
    if parts.hostname not in ("localhost", "127.0.0.1"):
        pytest.fail(f"no provider is listening at {url}")
    host = "127.0.0.1" if parts.hostname == "localhost" else parts.hostname
    server = serve_in_thread(Settings(faults=False, hang_s=1.0), host, parts.port or 80)
    try:
        yield url
    finally:
        server.stop()


@pytest.fixture(scope="session")
def can_force_faults(provider_url: str) -> bool:
    return httpx.post(f"{provider_url}/__config", json={}, timeout=5).status_code == 200


@pytest.fixture
def provider(provider_url: str, can_force_faults: bool) -> Iterator[httpx.Client]:
    """A client for the provider, with fault injection switched off where that is possible."""
    with httpx.Client(base_url=provider_url, timeout=5) as client:
        if can_force_faults:
            client.post("/__reset")
            client.post("/__config", json=QUIET)
        yield client
        if can_force_faults:
            client.post("/__reset")


@pytest.fixture
def force_faults(provider: httpx.Client, can_force_faults: bool) -> Callable[..., None]:
    """Set fault rates, e.g. `force_faults(rate_429=1.0)`. Skips the test when not possible."""
    if not can_force_faults:
        pytest.skip("this provider's fault settings cannot be forced")

    def force(**settings: Any) -> None:
        response = provider.post("/__config", json={**QUIET, **settings})
        assert response.status_code == 200, response.text

    return force
