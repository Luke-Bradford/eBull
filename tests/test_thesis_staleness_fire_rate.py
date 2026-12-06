"""#2063 — pure-logic tests for the staleness-v2 fire-rate measurement script.

No database: the replay evaluates fabricated per-day rows through the same
helpers ``find_stale_instruments`` uses, so the script cannot drift from the
shipped rules.
"""

from __future__ import annotations

from datetime import date, timedelta

from app.services.thesis import _PRICE_MOVE_THRESHOLD
from scripts.thesis_staleness_fire_rate import (
    PRICE_MOVE_BAND,
    DayRow,
    band_verdict,
    replay_day,
    summarise,
)

D = date(2026, 8, 16)


def _row(iid: int, **kw: object) -> DayRow:
    base: dict[str, object] = {
        "instrument_id": iid,
        "close_now": 100.0,
        "close_now_date": D,
        "close_at_mint": 100.0,
        "bear": None,
        "bull": None,
        "m7": 0.0,
        "m30": 0.0,
    }
    base.update(kw)
    return DayRow(**base)  # type: ignore[arg-type]


def test_replay_day_classifies_first_match_wins() -> None:
    rows = [
        _row(1, close_now=150.0),  # +50% -> price_move
        _row(2, close_now=150.0, bear=90.0, bull=120.0),  # also outside band: price_move wins
        _row(3, close_now=125.0, bear=90.0, bull=120.0),  # +25%, minted inside, now outside -> band_exit
        _row(4, close_now=125.0, close_at_mint=130.0, bear=90.0, bull=120.0),  # minted outside: never fires
        _row(5, m7=7.0, m30=10.0),  # baseline 3/23, ratio ~ 7.7 -> news_spike
        _row(6),  # nothing
        _row(7, close_now=300.0, close_now_date=D - timedelta(days=11)),  # stale close: not evaluated
        _row(8, close_now=None),  # no close: not evaluated
    ]
    assert replay_day(rows, D) == {
        1: "price_move",
        2: "price_move",
        3: "band_exit",
        5: "news_spike",
    }


def test_summarise_counts_distinct_instruments_over_the_month() -> None:
    days = [
        {1: "price_move", 3: "band_exit"},
        {1: "price_move"},  # same instrument again: counted once monthly
        {},
    ]
    out = summarise(days, population=10)
    assert out["price_move"].instruments == 1
    assert out["price_move"].monthly_rate == 0.1
    assert out["price_move"].mean_daily_rate == (1 / 10 + 1 / 10 + 0) / 3
    assert out["band_exit"].instruments == 1
    assert out["news_spike"].instruments == 0
    assert out["news_spike"].monthly_rate == 0.0


def test_summarise_empty_population_is_zero_not_a_division_error() -> None:
    out = summarise([{}], population=0)
    assert out["price_move"].monthly_rate == 0.0


def test_band_verdict_boundaries() -> None:
    assert band_verdict(0.019) == "below"
    assert band_verdict(0.02) == "in_band"
    assert band_verdict(0.08) == "in_band"
    assert band_verdict(0.081) == "above"
    assert PRICE_MOVE_BAND == (0.02, 0.08)


def test_price_move_threshold_is_the_measured_value_in_band() -> None:
    """#2063: pinned so a silent edit re-opens the measurement. Update this
    together with the spec and docs/settled-decisions.md when re-tuning."""
    assert _PRICE_MOVE_THRESHOLD == 0.45
    # Peak-move fixture shaped like the dev corpus (465 names, 76 peaks
    # >=0.30 = 16%, 25 of them >=0.45 = 5.4%): the shipped threshold lands in band, 0.30 does not.
    peak = {i: 0.50 for i in range(25)} | {i: 0.35 for i in range(25, 76)}
    peak |= {i: 0.05 for i in range(76, 465)}
    from scripts.thesis_staleness_fire_rate import sweep

    rates = sweep(peak, population=465, thresholds=(0.30, _PRICE_MOVE_THRESHOLD))
    assert band_verdict(rates[0.30]) == "above"
    assert band_verdict(rates[_PRICE_MOVE_THRESHOLD]) == "in_band"


def test_sweep_is_monotone_and_counts_peak_moves() -> None:
    from scripts.thesis_staleness_fire_rate import peak_moves, sweep

    rows_d1 = [_row(1, close_now=125.0), _row(2, close_now=110.0), _row(3, close_now=None)]
    rows_d2 = [_row(1, close_now=100.0), _row(2, close_now=150.0)]
    peak = peak_moves([(D, rows_d1), (D, rows_d2)])
    assert peak == {1: 0.25, 2: 0.5}
    out = sweep(peak, population=4, thresholds=(0.25, 0.40, 0.60))
    assert out == {0.25: 0.5, 0.40: 0.25, 0.60: 0.0}
