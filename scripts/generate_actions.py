"""Write a deterministic test seed file (`seed/actions.json`).

Never replaces an existing file unless `--force` is given, so the starter kit's seed is safe.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from pathlib import Path

WORDS = (
    "hello welcome thanks following meeting proposal quarter update invoice schedule review "
    "partnership renewal discount trial demo feedback survey invitation webinar launch product "
    "team account support release roadmap pricing contract onboarding"
).split()


def generate(count: int, seed: int) -> list[dict[str, str]]:
    rng = random.Random(seed)
    actions = []
    for n in range(1, count + 1):
        words = [rng.choice(WORDS) for _ in range(rng.randint(4, 60))]
        body = " ".join(words).capitalize() + "."
        actions.append(
            {"id": f"act-{n:04d}", "recipient": f"contact-{n:04d}@example.test", "body": body}
        )
    return actions


def render(actions: list[dict[str, str]]) -> str:
    return json.dumps(actions, indent=2) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=Path("seed/actions.json"))
    parser.add_argument("--force", action="store_true", help="overwrite an existing file")
    args = parser.parse_args(argv)

    if args.count < 1:
        print("--count must be at least 1", file=sys.stderr)
        return 2
    if args.out.exists() and not args.force:
        print(f"{args.out} exists; pass --force to overwrite it", file=sys.stderr)
        return 1
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(render(generate(args.count, args.seed)), encoding="utf-8")
    print(f"wrote {args.count} actions to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
