"""`make seed`: create the schema and load the seed file (architecture section 7). Idempotent."""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import psycopg

from dispatcher import config, db

_FIELDS = ("id", "recipient", "body")

_INSERT_ACTIONS = """
WITH inserted AS (
    INSERT INTO actions (action_id, recipient, body)
    SELECT * FROM unnest(%s::text[], %s::text[], %s::text[])
    ON CONFLICT (action_id) DO NOTHING
    RETURNING action_id
)
INSERT INTO action_history (action_id, attempt_number, from_status, to_status, transition)
SELECT action_id, 0, NULL, 'PENDING', 'SEED' FROM inserted
"""


class SeedError(ValueError):
    """The seed file is unreadable or invalid; nothing was inserted."""


@dataclass(frozen=True)
class SeedResult:
    inserted: int
    total: int


def load_entries(path: Path) -> list[dict[str, str]]:
    """Read and validate the seed file. Any invalid entry raises SeedError naming it."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise SeedError(f"cannot read seed file {path}: {exc.strerror or exc}") from exc
    except json.JSONDecodeError as exc:
        raise SeedError(f"seed file {path} is not valid JSON: {exc}") from exc
    if not isinstance(data, list):
        raise SeedError(f"seed file {path} must contain a JSON list, got {type(data).__name__}")

    seen: dict[str, int] = {}
    for index, item in enumerate(data):
        if not isinstance(item, dict):
            raise SeedError(f"entries[{index}] must be an object, got {type(item).__name__}")
        for field in _FIELDS:
            if field not in item:
                raise SeedError(f"entries[{index}] is missing field {field!r}")
            value = item[field]
            if not isinstance(value, str) or value == "":
                raise SeedError(f"entries[{index}] field {field!r} must be a non-empty string")
        action_id = item["id"]
        if action_id in seen:
            raise SeedError(
                f"entries[{index}] has duplicate id {action_id!r} "
                f"(first at entries[{seen[action_id]}])"
            )
        seen[action_id] = index
    return data


def seed(conn: psycopg.Connection, path: Path) -> SeedResult:
    """Apply the schema, ensure the provider_state row, insert new actions. One transaction."""
    try:
        db.apply_schema(conn)
        conn.execute("INSERT INTO provider_state DEFAULT VALUES ON CONFLICT DO NOTHING")
        entries = load_entries(path)
        cur = conn.execute(
            _INSERT_ACTIONS,
            [
                [e["id"] for e in entries],
                [e["recipient"] for e in entries],
                [e["body"] for e in entries],
            ],
        )
        inserted = cur.rowcount
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return SeedResult(inserted=inserted, total=len(entries))


def main(environ: Mapping[str, str] | None = None) -> int:
    try:
        cfg = config.load(environ)
        with db.connect(cfg.database_url) as conn:
            result = seed(conn, Path(cfg.seed_file))
    except (config.ConfigError, SeedError) as exc:
        print(f"seed failed: {exc}", file=sys.stderr)
        return 1
    if result.inserted == 0:
        print(f"nothing changed: all {result.total} actions are already seeded")
    else:
        print(f"seeded {result.inserted} new actions ({result.total} in the seed file)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
