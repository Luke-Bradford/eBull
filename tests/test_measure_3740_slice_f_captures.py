"""#3740 slice F v5: the pure parts of the capture measurement, on synthetic payloads only."""

from __future__ import annotations

import json
import math
from datetime import date

import pytest

from scripts.measure_3740_slice_f_captures import (
    TIMEOUT_SQL,
    CalendarSighting,
    ClosingRow,
    agreement,
    calendar_lifecycle,
    formation_status,
    max_return_count,
    missing_sessions,
    parse_closing_prices,
    ratio_steps,
    split_at_capture_gaps,
    split_steps,
    spy_instrument,
    unexplained_jumps,
)


def test_spy_is_the_one_tradable_row_or_none() -> None:
    assert spy_instrument([]) is None
    assert spy_instrument([(42,)]) == 42


def test_more_than_one_tradable_spy_refuses() -> None:
    with pytest.raises(RuntimeError, match="SPY"):
        spy_instrument([(42,), (43,)])


def _row(iid: int, official: float, daily: tuple[float, str], monthly: tuple[float, str]) -> dict[str, object]:
    return {
        "instrumentId": iid,
        "officialClosingPrice": official,
        "isMarketOpen": False,
        "closingPrices": {
            "daily": {"price": daily[0], "date": daily[1]},
            "weekly": {"price": daily[0], "date": daily[1]},
            "monthly": {"price": monthly[0], "date": monthly[1]},
        },
    }


# --------------------------------------------------------------------------- closing prices


def test_closing_prices_parse_each_instrument_and_drop_the_minus_one_sentinel() -> None:
    body = json.dumps(
        [
            _row(1, 10.5, (10.5, "2026-11-27 00:00:00Z"), (9.75, "2026-10-30 00:00:00Z")),
            _row(2, 20.0, (20.0, "2026-05-02 00:00:00Z"), (-1.0, "0001-01-01 00:00:00Z")),
        ]
    ).encode()
    rows = parse_closing_prices(body)
    assert rows[1] == ClosingRow(10.5, (date(2026, 11, 27), 10.5), (date(2026, 10, 30), 9.75))
    assert rows[2].monthly is None
    assert rows[2].daily == (date(2026, 5, 2), 20.0)


def test_closing_prices_refuse_a_body_that_is_not_an_array() -> None:
    with pytest.raises(ValueError, match="array"):
        parse_closing_prices(b'{"error": "x"}')


def test_closing_prices_skip_a_row_with_a_non_finite_or_non_positive_price() -> None:
    body = json.dumps([_row(3, 0.0, (0.0, "2026-11-27 00:00:00Z"), (5.0, "2026-10-30 00:00:00Z"))]).encode()
    assert parse_closing_prices(body)[3].daily is None


# --------------------------------------------------------------------------- agreement


def test_agreement_counts_exact_matches_and_reports_relative_gaps() -> None:
    pairs = [(10.0, 10.0), (10.0, 10.05), (10.0, 9.0), (5.0, 5.0)]
    out = agreement(pairs)
    assert out["pairs"] == 4
    assert out["exact"] == 2
    assert out["beyond_1pct"] == 1
    assert math.isclose(out["median_abs_rel"], 0.005 / 2, rel_tol=1e-6)


def test_agreement_of_no_pairs_is_empty_not_zero() -> None:
    assert agreement([]) == {"pairs": 0}


# --------------------------------------------------------------------------- split dating


def test_a_two_for_one_split_steps_the_captured_to_adjusted_ratio_on_its_session() -> None:
    sessions = [date(2026, 11, d) for d in (17, 18, 19, 20)]
    captured = {sessions[0]: 100.0, sessions[1]: 102.0, sessions[2]: 51.5, sessions[3]: 52.0}
    adjusted = {sessions[0]: 50.0, sessions[1]: 51.0, sessions[2]: 51.5, sessions[3]: 52.0}
    steps = ratio_steps(captured, adjusted)
    assert len(steps) == 1
    assert steps[0].session == sessions[2]
    assert steps[0].previous == sessions[1]
    assert math.isclose(steps[0].ratio, 0.5)


def test_a_bid_rounding_wobble_inside_the_tolerance_is_not_a_step() -> None:
    sessions = [date(2026, 11, d) for d in (17, 18)]
    captured = {sessions[0]: 100.0, sessions[1]: 101.0}
    adjusted = {sessions[0]: 100.02, sessions[1]: 100.99}
    assert ratio_steps(captured, adjusted) == []


def test_ratio_steps_skip_a_session_missing_from_either_side_and_bridge_the_gap() -> None:
    a, b, c = date(2026, 10, 28), date(2026, 11, 5), date(2026, 11, 6)
    captured = {a: 30.0, b: 10.0, c: 10.0}
    adjusted = {a: 10.0, c: 10.0}
    steps = ratio_steps(captured, adjusted)
    assert [(s.previous, s.session) for s in steps] == [(a, c)]


def test_a_step_reversed_on_the_next_session_is_one_revised_bar_not_a_split() -> None:
    a, b, c, d = (date(2026, 10, x) for x in (12, 13, 14, 15))
    captured = {a: 100.0, b: 100.0, c: 100.0, d: 50.0}
    adjusted = {a: 100.0, b: 97.0, c: 100.0, d: 100.0}
    steps = ratio_steps(captured, adjusted)
    assert len(steps) == 3
    splits, revised = split_steps(steps)
    assert [s.session for s in splits] == [d]
    assert revised == [b]


def test_an_unexplained_jump_is_a_large_move_with_no_ratio_step() -> None:
    sessions = [date(2026, 11, d) for d in (17, 18, 19)]
    captured = {sessions[0]: 10.0, sessions[1]: 25.0, sessions[2]: 25.0}
    assert unexplained_jumps(captured, steps=[]) == [(sessions[0], sessions[1])]
    covered = ratio_steps(captured, {sessions[0]: 25.0, sessions[1]: 25.0, sessions[2]: 25.0})
    assert unexplained_jumps(captured, steps=covered) == []


def test_a_jump_across_a_capture_gap_is_labelled_apart_from_an_adjacent_session_jump() -> None:
    # 10-29..11-04 are open sessions with no capture: a 10-28 -> 11-05 move spans five sessions, not one.
    jumps = [(date(2026, 10, 28), date(2026, 11, 5)), (date(2026, 11, 5), date(2026, 11, 6))]
    open_sessions = [date(2026, 10, 28), date(2026, 10, 29), date(2026, 11, 4), date(2026, 11, 5), date(2026, 11, 6)]
    adjacent, gap_spanning = split_at_capture_gaps(jumps, open_sessions)
    assert adjacent == [(date(2026, 11, 5), date(2026, 11, 6))]
    assert gap_spanning == [(date(2026, 10, 28), date(2026, 11, 5))]


def test_the_statement_timeout_is_set_through_a_bound_parameter() -> None:
    assert "%s" in TIMEOUT_SQL
    assert "{" not in TIMEOUT_SQL


# --------------------------------------------------------------------------- calendar


def test_calendar_lifecycle_measures_the_lead_and_counts_amount_revisions() -> None:
    ex = date(2026, 11, 10)
    sightings = [
        CalendarSighting(date(2026, 11, 10), "AAA", ex, 0.25),
        CalendarSighting(date(2026, 11, 11), "AAA", ex, 0.25),
        CalendarSighting(date(2026, 11, 12), "AAA", ex, 0.26),
        CalendarSighting(date(2026, 11, 12), "BBB", date(2026, 11, 10), 1.0),
        CalendarSighting(date(2026, 11, 12), "CCC", date(2026, 10, 1), 1.0),
    ]
    out = calendar_lifecycle(sightings)
    assert out["events"] == 3
    assert out["left_censored"] == 1
    assert out["first_seen_minus_ex_days"] == {"0": 1, "2": 1}
    assert out["amount_revised"] == 1


# --------------------------------------------------------------------------- dry run


def test_max_returns_count_only_adjacent_sessions_both_captured_from_the_boundary_bar() -> None:
    boundary = date(2026, 10, 30)
    month = [date(2026, 11, d) for d in (2, 3, 4, 5)]
    closes = {boundary: 1.0, month[0]: 1.0, month[2]: 1.0, month[3]: 1.0}
    # boundary->2 counts, 2->3 and 3->4 miss session 3, 4->5 counts.
    assert max_return_count(closes, month, boundary) == 2


def test_a_formation_is_missed_when_spy_has_no_own_session_close() -> None:
    assert formation_status(None) == "formation_missed:SESSION_MISSING"
    assert formation_status(0.0) == "formation_missed:SESSION_MISSING"
    assert formation_status(600.0) == "inputs_present"


# --------------------------------------------------------------------------- sessions


def test_missing_sessions_lists_open_sessions_with_no_capture() -> None:
    open_sessions = [date(2026, 10, d) for d in (28, 29, 30)]
    assert missing_sessions(open_sessions, {date(2026, 10, 28)}) == [date(2026, 10, 29), date(2026, 10, 30)]
