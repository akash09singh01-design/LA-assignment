"""Test-data generator: scripts/generate_actions.py."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from scripts import generate_actions as gen


def test_same_seed_gives_identical_actions() -> None:
    assert gen.generate(50, 42) == gen.generate(50, 42)


def test_different_seed_gives_different_bodies() -> None:
    assert gen.generate(50, 1) != gen.generate(50, 2)


def test_same_seed_gives_byte_identical_files(tmp_path: Path) -> None:
    a, b = tmp_path / "a.json", tmp_path / "b.json"
    assert gen.main(["--out", str(a), "--seed", "7"]) == 0
    assert gen.main(["--out", str(b), "--seed", "7"]) == 0
    assert a.read_bytes() == b.read_bytes()


def test_default_count_is_500(tmp_path: Path) -> None:
    out = tmp_path / "actions.json"
    assert gen.main(["--out", str(out)]) == 0
    assert len(json.loads(out.read_text())) == 500


def test_count_option(tmp_path: Path) -> None:
    out = tmp_path / "actions.json"
    assert gen.main(["--out", str(out), "--count", "12"]) == 0
    assert len(json.loads(out.read_text())) == 12


def test_ids_and_recipients_are_unique_and_well_formed() -> None:
    actions = gen.generate(500, 42)
    assert [a["id"] for a in actions][:2] == ["act-0001", "act-0002"]
    assert actions[-1]["id"] == "act-0500"
    assert len({a["id"] for a in actions}) == 500
    assert len({a["recipient"] for a in actions}) == 500
    assert actions[0]["recipient"] == "contact-0001@example.test"
    assert all(re.fullmatch(r"[a-z0-9.-]+@example\.test", a["recipient"]) for a in actions)


def test_shape_is_id_recipient_body_with_non_empty_strings() -> None:
    for action in gen.generate(100, 42):
        assert list(action) == ["id", "recipient", "body"]
        assert all(isinstance(v, str) and v.strip() for v in action.values())


def test_body_lengths_vary() -> None:
    assert len({len(a["body"]) for a in gen.generate(100, 42)}) > 10


def test_refuses_to_overwrite_without_force(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "actions.json"
    out.write_text("starter kit seed")
    assert gen.main(["--out", str(out)]) != 0
    assert out.read_text() == "starter kit seed"
    assert "--force" in capsys.readouterr().err


def test_force_overwrites(tmp_path: Path) -> None:
    out = tmp_path / "actions.json"
    out.write_text("old")
    assert gen.main(["--out", str(out), "--count", "3", "--force"]) == 0
    assert len(json.loads(out.read_text())) == 3


def test_non_positive_count_is_rejected(tmp_path: Path) -> None:
    out = tmp_path / "actions.json"
    assert gen.main(["--out", str(out), "--count", "0"]) != 0
    assert not out.exists()
