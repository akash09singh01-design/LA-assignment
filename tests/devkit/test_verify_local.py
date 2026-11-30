"""devkit/verify_local.py: the three checks of requirements.md section 4."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from devkit import verify_local as vl
from devkit.fake_provider.server import Settings, serve_in_thread

SEED = [{"id": f"act-{n}", "recipient": f"c{n}@example.test", "body": "hi"} for n in range(1, 6)]


def receipts(actions: list[dict[str, str]] = SEED) -> list[dict[str, str]]:
    return [
        {
            "receipt_id": f"r-{a['id']}",
            "action_id": a["id"],
            "recipient": a["recipient"],
            "sent_at": "2026-01-01T00:00:00+00:00",
        }
        for a in actions
    ]


def window(inside: int = 0, late: int = 0) -> dict[str, Any]:
    return {"opened_at": "t", "retry_after_s": 1, "requests_inside": inside, "late_requests": late}


CLEAN_STATS: dict[str, Any] = {"total_requests": 5, "windows": [window(), window(2, 0)]}


def test_a_clean_state_has_no_warnings() -> None:
    report = vl.check(SEED, receipts(), CLEAN_STATS)
    assert report.warnings == []
    assert (report.sent, report.duplicates, report.missing, report.wrong_recipient) == (5, 0, 0, 0)
    assert report.windows == 2


def test_a_duplicate_action_id_warns() -> None:
    state = [*receipts(), {**receipts()[0], "receipt_id": "r-again"}]
    report = vl.check(SEED, state, CLEAN_STATS)
    assert report.duplicates == 1
    assert any("act-1" in w and "more than once" in w for w in report.warnings)


def test_a_missing_action_warns() -> None:
    report = vl.check(SEED, receipts()[:-1], CLEAN_STATS)
    assert report.missing == 1
    assert any("act-5" in w and "missing" in w for w in report.warnings)


def test_a_wrong_recipient_warns() -> None:
    state = receipts()
    state[2]["recipient"] = "someone-else@example.test"
    report = vl.check(SEED, state, CLEAN_STATS)
    assert report.wrong_recipient == 1
    assert any("act-3" in w and "recipient" in w for w in report.warnings)


def test_a_window_with_more_than_three_requests_inside_warns() -> None:
    stats = {"windows": [window(3, 0), window(4, 0)]}
    report = vl.check(SEED, receipts(), stats)
    assert report.violating_windows == 1
    assert len([w for w in report.warnings if "window" in w]) == 1


def test_three_requests_inside_a_window_is_allowed() -> None:
    assert vl.check(SEED, receipts(), {"windows": [window(3, 3)]}).warnings == []


def test_more_than_three_late_requests_over_the_run_warns() -> None:
    stats = {"windows": [window(2, 2), window(2, 2)]}
    report = vl.check(SEED, receipts(), stats)
    assert report.late == 4
    assert any("late" in w for w in report.warnings)


def test_three_late_requests_over_the_run_is_allowed() -> None:
    assert vl.check(SEED, receipts(), {"windows": [window(2, 2), window(1, 1)]}).warnings == []


def test_receipts_for_unseeded_actions_are_not_one_of_the_three_warnings() -> None:
    extra = {
        "receipt_id": "r-x",
        "action_id": "other",
        "recipient": "o@example.test",
        "sent_at": "t",
    }
    assert vl.check(SEED, [*receipts(), extra], CLEAN_STATS).warnings == []


def test_summary_lists_every_figure() -> None:
    text = vl.check(SEED, receipts()[:-1], {"windows": [window(4, 1)]}).summary()
    for word in ("sent", "duplicates", "missing", "windows", "violations"):
        assert word in text


# --- end to end against the fake provider ------------------------------------------------------


def seed_file(tmp_path: Path) -> Path:
    path = tmp_path / "actions.json"
    path.write_text(json.dumps(SEED))
    return path


def test_main_exits_0_on_a_clean_run_and_1_with_warnings(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    srv = serve_in_thread(Settings(faults=False))
    try:
        with httpx.Client(base_url=srv.url) as c:
            for a in SEED:
                assert c.post("/send", json={**a, "action_id": a["id"]}).status_code == 200
            argv = ["--seed-file", str(seed_file(tmp_path)), "--provider", srv.url]
            assert vl.main(argv) == 0
            assert "no warnings" in capsys.readouterr().out.lower()
            c.post("/send", json={**SEED[0], "action_id": "act-1"})  # a duplicate
            assert vl.main(argv) == 1
            assert "act-1" in capsys.readouterr().out
    finally:
        srv.stop()


def test_main_reads_sent_through_faults_by_retrying(tmp_path: Path) -> None:
    srv = serve_in_thread(Settings(seed=3, rate_500=0.4, rate_drop=0.2, page_size=2))
    try:
        with httpx.Client(base_url=srv.url) as c:
            c.post("/__config", json={"faults": False})
            for a in SEED:
                c.post("/send", json={**a, "action_id": a["id"]})
            c.post("/__config", json={"faults": True, "seed": 3, "rate_500": 0.4, "rate_drop": 0.2})
        argv = ["--seed-file", str(seed_file(tmp_path)), "--provider", srv.url]
        assert vl.main(argv) == 0
    finally:
        srv.stop()


def test_main_reports_a_bad_seed_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = tmp_path / "bad.json"
    path.write_text("not json")
    assert vl.main(["--seed-file", str(path), "--provider", "http://127.0.0.1:1"]) == 2
    assert "bad.json" in capsys.readouterr().err
