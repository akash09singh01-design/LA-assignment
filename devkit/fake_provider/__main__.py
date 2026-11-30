"""`python -m devkit.fake_provider [--host H] [--port P]`: the fake provider, env-configured."""

from __future__ import annotations

import argparse
import os
import signal
import sys

from devkit.fake_provider.server import FakeServer, Settings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8080")))
    args = parser.parse_args(argv)
    try:
        settings = Settings.from_env(os.environ)
    except ValueError as exc:
        print(f"fake provider: {exc}", file=sys.stderr)
        return 2
    server = FakeServer((args.host, args.port), settings)
    signal.signal(signal.SIGTERM, lambda *_: server.stopping.set() or sys.exit(0))
    print(f"fake provider listening on {server.url} with {settings}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.stopping.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
