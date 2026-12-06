"""Tests for the proactive Needs-attention notifier (#1515).

``plan``/``settle`` are pure; ``run`` is exercised with the DB read, the push
and osascript stubbed. No database, no network.
"""

from __future__ import annotations

import typing
from pathlib import Path

import pytest

from app.services.processes import HealthVerdict
from scripts import process_attention_watch as paw
from scripts.process_attention_watch import AttentionRow, WatchState, plan, settle

_NOW = 1_000_000.0
_MIN_AGE = 900.0
_RENOTIFY = 21600.0


def _row(pid: str = "job_a", reason: str = "last run failed") -> AttentionRow:
    return AttentionRow(process_id=pid, display_name=pid.upper(), reason=reason)


def _plan(prior: WatchState, rows: list[AttentionRow], *, now: float = _NOW, partial: bool = False):
    return plan(prior, rows, partial=partial, now=now, min_age_s=_MIN_AGE, renotify_s=_RENOTIFY)


@pytest.mark.parametrize("verdict", [v for v in typing.get_args(HealthVerdict) if v != "attention"])
def test_only_attention_verdict_is_a_candidate(verdict: str) -> None:
    assert paw.is_needs_attention(typing.cast(HealthVerdict, verdict)) is False


def test_attention_verdict_is_a_candidate() -> None:
    assert paw.is_needs_attention("attention") is True


def test_first_sighting_only_records() -> None:
    state, notice = _plan(WatchState(), [_row()])
    assert notice is None
    assert state.first_seen == {"job_a": _NOW}


def test_notifies_once_after_min_age() -> None:
    state, _ = _plan(WatchState(), [_row()])
    state, notice = _plan(state, [_row()], now=_NOW + _MIN_AGE)
    assert notice is not None
    assert notice.process_ids == ("job_a",)
    assert "JOB_A" in notice.message and "last run failed" in notice.message
    state = settle(state, notice, delivered=True, now=_NOW + _MIN_AGE)
    _, again = _plan(state, [_row()], now=_NOW + _MIN_AGE + 300)
    assert again is None


def test_blip_shorter_than_min_age_never_notifies() -> None:
    state, _ = _plan(WatchState(), [_row()])
    state, notice = _plan(state, [_row()], now=_NOW + _MIN_AGE - 1)
    assert notice is None


def test_renotifies_after_renotify_window() -> None:
    state, _ = _plan(WatchState(), [_row()])
    t = _NOW + _MIN_AGE
    state, notice = _plan(state, [_row()], now=t)
    assert notice is not None
    state = settle(state, notice, delivered=True, now=t)
    state, notice = _plan(state, [_row()], now=t + _RENOTIFY)
    assert notice is not None


def test_recovery_resets_episode() -> None:
    state, _ = _plan(WatchState(), [_row()])
    t = _NOW + _MIN_AGE
    state, notice = _plan(state, [_row()], now=t)
    assert notice is not None
    state = settle(state, notice, delivered=True, now=t)
    state, notice = _plan(state, [], now=t + 300)
    assert notice is None and state.first_seen == {} and state.notified == {}
    # A fresh episode must re-debounce.
    state, notice = _plan(state, [_row()], now=t + 600)
    assert notice is None


def test_partial_snapshot_keeps_absent_rows() -> None:
    state, _ = _plan(WatchState(), [_row()])
    state, notice = _plan(state, [], now=_NOW + 300, partial=True)
    assert notice is None
    assert "job_a" in state.first_seen
    state, notice = _plan(state, [_row()], now=_NOW + _MIN_AGE)
    assert notice is not None


def test_undelivered_notice_is_retried_next_pass() -> None:
    state, _ = _plan(WatchState(), [_row()])
    t = _NOW + _MIN_AGE
    state, notice = _plan(state, [_row()], now=t)
    assert notice is not None
    state = settle(state, notice, delivered=False, now=t)
    assert state.notified == {}
    _, retry = _plan(state, [_row()], now=t + 300)
    assert retry is not None


def test_several_rows_are_one_batched_notice_with_capped_list() -> None:
    rows = [_row(f"job_{i:02d}") for i in range(12)]
    state, _ = _plan(WatchState(), rows)
    _, notice = _plan(state, rows, now=_NOW + _MIN_AGE)
    assert notice is not None
    assert len(notice.process_ids) == 12
    assert "12 processes" in notice.title
    assert "and 4 more" in notice.message
    assert notice.priority == 4


def test_newly_attention_row_joins_only_after_its_own_min_age() -> None:
    state, _ = _plan(WatchState(), [_row("a")])
    t = _NOW + _MIN_AGE
    state, notice = _plan(state, [_row("a"), _row("b")], now=t)
    assert notice is not None and notice.process_ids == ("a",)
    state = settle(state, notice, delivered=True, now=t)
    _, notice = _plan(state, [_row("a"), _row("b")], now=t + _MIN_AGE)
    assert notice is not None and notice.process_ids == ("b",)


def test_state_round_trips_and_tolerates_garbage(tmp_path: Path) -> None:
    f = tmp_path / "s.json"
    s = WatchState(first_seen={"a": 1.0}, notified={"a": 2.0})
    assert paw.save_state(f, s)
    assert paw.load_state(f) == s
    f.write_text("{not json")
    assert paw.load_state(f) == WatchState()
    f.write_text('{"first_seen": [1], "notified": "x"}')
    assert paw.load_state(f) == WatchState()


def _stub_io(monkeypatch: pytest.MonkeyPatch, rows: list[AttentionRow], *, partial: bool = False) -> list[str]:
    sent: list[str] = []
    monkeypatch.setattr(paw, "read_attention_rows", lambda: (rows, partial))
    monkeypatch.setattr(paw, "send_push", lambda **kw: sent.append(kw["message"]) or True)
    monkeypatch.setattr(paw, "local_notify", lambda title, message: True)
    return sent


def test_run_end_to_end_debounces_across_passes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    f = tmp_path / "s.json"
    sent = _stub_io(monkeypatch, [_row()])
    clock = [_NOW]
    monkeypatch.setattr(paw.time, "time", lambda: clock[0])
    assert paw.run(status_file=f, min_age_s=_MIN_AGE, renotify_s=_RENOTIFY) == 0
    assert sent == []
    clock[0] = _NOW + _MIN_AGE
    assert paw.run(status_file=f, min_age_s=_MIN_AGE, renotify_s=_RENOTIFY) == 0
    assert len(sent) == 1
    clock[0] += 300
    paw.run(status_file=f, min_age_s=_MIN_AGE, renotify_s=_RENOTIFY)
    assert len(sent) == 1


def test_run_dry_run_sends_and_saves_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    f = tmp_path / "s.json"
    f.write_text(paw.json.dumps({"first_seen": {"job_a": _NOW - _MIN_AGE}, "notified": {}}))
    sent = _stub_io(monkeypatch, [_row()])
    monkeypatch.setattr(paw.time, "time", lambda: _NOW)
    paw.run(status_file=f, dry_run=True)
    assert sent == []
    assert paw.load_state(f).notified == {}


def test_run_undelivered_returns_count_and_does_not_record(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    f = tmp_path / "s.json"
    _stub_io(monkeypatch, [_row()])
    monkeypatch.setattr(paw, "send_push", lambda **kw: False)
    monkeypatch.setattr(paw, "local_notify", lambda title, message: False)
    monkeypatch.setattr(paw.time, "time", lambda: _NOW)
    paw.run(status_file=f)
    monkeypatch.setattr(paw.time, "time", lambda: _NOW + _MIN_AGE)
    assert paw.run(status_file=f, min_age_s=_MIN_AGE) == 1
    assert paw.load_state(f).notified == {}


def test_run_unreadable_snapshot_leaves_state_alone(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    f = tmp_path / "s.json"
    paw.save_state(f, WatchState(first_seen={"job_a": 1.0}))

    def _boom() -> typing.NoReturn:
        raise RuntimeError("db down")

    monkeypatch.setattr(paw, "read_attention_rows", _boom)
    assert paw.run(status_file=f) == 0
    assert paw.load_state(f).first_seen == {"job_a": 1.0}
