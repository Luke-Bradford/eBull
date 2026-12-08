"""#3545 slice 2 — the session-hours recalibration's pure rules.

The script reads ``etoro_session_rate_observations``; these tests drive the rules it applies to each row
without a database: which rows are admitted, which repeat is kept, which band a row lands in and the p75
that comes out.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from scripts.calibrate_3545_session_hour_bands import (
    SessionRateRow,
    calibrate,
    cited_figures,
    exclusion_reason,
    spread_pct,
)

# 2026-10-06 is a Tuesday, a full NYSE session, under EDT (UTC-4): 09:30 ET = 13:30 UTC.
OPEN_UTC = datetime(2026, 10, 6, 13, 30, tzinfo=UTC)


def _row(
    *,
    capture_id: int = 1,
    instrument_id: int = 100,
    started_at: datetime = datetime(2026, 10, 6, 13, 37, tzinfo=UTC),
    observed_at: datetime | None = None,
    quote_at: datetime | None = datetime(2026, 10, 6, 13, 37, tzinfo=UTC),
    bid: str | None = "99",
    ask: str | None = "101",
) -> SessionRateRow:
    return SessionRateRow(
        capture_id=capture_id,
        instrument_id=instrument_id,
        started_at=started_at,
        observed_at=observed_at or started_at,
        quote_at=quote_at,
        bid=None if bid is None else Decimal(bid),
        ask=None if ask is None else Decimal(ask),
    )


class TestSpread:
    def test_the_spread_is_ask_minus_bid_over_the_mid_in_percent(self) -> None:
        assert spread_pct(Decimal("99"), Decimal("101")) == Decimal("2")

    def test_a_locked_quote_has_zero_spread(self) -> None:
        assert spread_pct(Decimal("10"), Decimal("10")) == Decimal("0")


class TestAdmission:
    def test_a_fresh_two_sided_quote_is_admitted(self) -> None:
        assert exclusion_reason(_row()) is None

    @pytest.mark.parametrize(
        ("bid", "ask"),
        [(None, "1"), ("1", None), ("0", "1"), ("1", "0"), ("2", "1")],
    )
    def test_a_quote_that_is_not_two_sided_is_excluded(self, bid: str | None, ask: str | None) -> None:
        assert exclusion_reason(_row(bid=bid, ask=ask)) == "not_two_sided"

    def test_a_row_with_no_quote_time_is_excluded(self) -> None:
        assert exclusion_reason(_row(quote_at=None)) == "no_quote_time"

    def test_a_quote_from_before_todays_open_is_stale(self) -> None:
        """A quote last refreshed yesterday is a price nobody could trade at today."""
        assert exclusion_reason(_row(quote_at=datetime(2026, 10, 5, 19, 59, tzinfo=UTC))) == "stale_quote"
        assert exclusion_reason(_row(quote_at=datetime(2026, 10, 6, 13, 29, 59, tzinfo=UTC))) == "stale_quote"

    def test_a_quote_from_the_open_itself_is_fresh(self) -> None:
        assert exclusion_reason(_row(quote_at=OPEN_UTC)) is None

    def test_a_quote_stamped_seconds_after_receipt_is_still_fresh(self) -> None:
        """The provider's clock and ours differ by seconds; a slightly later stamp is still today's quote."""
        started = datetime(2026, 10, 6, 15, 37, tzinfo=UTC)
        assert (
            exclusion_reason(_row(started_at=started, quote_at=datetime(2026, 10, 6, 15, 37, 30, tzinfo=UTC))) is None
        )


def _full_session(day: int, *, instrument_id: int = 100, bid: str = "99", ask: str = "101") -> list[SessionRateRow]:
    """One row in every scheduled hour (09:37..15:37 ET) of a full October EDT session."""
    return [
        _row(
            capture_id=day * 100 + hour,
            instrument_id=instrument_id,
            started_at=datetime(2026, 10, day, hour + 4, 37, tzinfo=UTC),
            quote_at=datetime(2026, 10, day, hour + 4, 37, tzinfo=UTC),
            bid=bid,
            ask=ask,
        )
        for hour in range(9, 16)
    ]


class TestCalibrate:
    def test_only_fully_covered_sessions_are_calibrated(self) -> None:
        """A session missing a scheduled hour would tilt the hour mix, so it is left out whole."""
        full = _full_session(6)
        short = _full_session(7)[1:]  # no 09:37 capture
        result = calibrate(full + short, full_sessions_only=True)
        assert result.sessions == {"2026-10-06"}
        assert result.sessions_dropped == {"2026-10-07"}
        assert len(result.bands[">=$100"].spreads) == 7

    def test_a_dropped_session_adds_nothing_to_the_exclusion_or_repeat_counts(self) -> None:
        """The counts describe the admitted sample, so a session dropped as not full is left out of them."""
        full = _full_session(6)
        short = _full_session(7)[1:]  # no 09:37 capture
        stale = _row(instrument_id=200, started_at=short[0].started_at, quote_at=datetime(2026, 10, 1, tzinfo=UTC))
        repeat = _row(capture_id=999, started_at=short[0].started_at, quote_at=short[0].started_at)
        result = calibrate(full + short + [stale, repeat], full_sessions_only=True)
        assert result.sessions_dropped == {"2026-10-07"}
        assert result.excluded == {}
        assert result.duplicates_dropped == 0

    def test_one_row_per_instrument_per_session_hour_the_earliest_capture_wins(self) -> None:
        first = _row(capture_id=1, started_at=datetime(2026, 10, 6, 14, 37, tzinfo=UTC), bid="99", ask="101")
        repeat = _row(capture_id=2, started_at=datetime(2026, 10, 6, 14, 50, tzinfo=UTC), bid="90", ask="110")
        result = calibrate([repeat, first])
        band = result.bands[">=$100"]
        assert band.spreads == [Decimal("2")]
        assert result.duplicates_dropped == 1

    def test_the_same_instrument_in_two_hours_counts_twice(self) -> None:
        rows = [
            _row(capture_id=1, started_at=datetime(2026, 10, 6, 13, 37, tzinfo=UTC)),
            _row(capture_id=2, started_at=datetime(2026, 10, 6, 14, 37, tzinfo=UTC)),
        ]
        band = calibrate(rows).bands[">=$100"]
        assert len(band.spreads) == 2
        assert band.instruments == {100}

    def test_the_band_is_chosen_on_the_mid(self) -> None:
        # mid 5 exactly: the $5-20 band's lower bound is inclusive.
        result = calibrate([_row(bid="4.9", ask="5.1")])
        assert result.bands["$5-20"].spreads == [Decimal("4")]
        assert result.bands["<$5"].spreads == []

    def test_excluded_rows_are_counted_by_reason_and_never_banded(self) -> None:
        rows = [_row(instrument_id=1, bid="0"), _row(instrument_id=2, quote_at=None), _row(instrument_id=3)]
        result = calibrate(rows)
        assert result.excluded == {"not_two_sided": 1, "no_quote_time": 1}
        assert sum(len(b.spreads) for b in result.bands.values()) == 1

    def test_rows_are_also_split_by_et_hour(self) -> None:
        rows = [
            _row(instrument_id=1, started_at=datetime(2026, 10, 6, 13, 37, tzinfo=UTC)),
            _row(instrument_id=2, started_at=datetime(2026, 10, 6, 19, 37, tzinfo=UTC)),
        ]
        result = calibrate(rows)
        assert sorted(result.by_et_hour) == [9, 15]

    def test_the_p75_is_an_observed_spread_frozen_upwards(self) -> None:
        # Four rows at mid 100: spreads 1, 2, 3, 4 percent -> discrete p75 is the 3rd, 3%.
        rows = [
            _row(instrument_id=i, bid=str(100 - Decimal(i) / 2), ask=str(100 + Decimal(i) / 2)) for i in (1, 2, 3, 4)
        ]
        band = calibrate(rows).bands[">=$100"]
        assert band.p75() == Decimal("3")
        assert band.frozen_p75() == Decimal("3.000")

    def test_the_freeze_rounds_a_cost_up_never_down(self) -> None:
        band = calibrate([_row(bid="99.99995", ask="100.00005")]).bands[">=$100"]
        assert band.p75() == Decimal("0.0001")
        assert band.frozen_p75() == Decimal("0.001")


def test_the_cited_figures_are_written_as_the_limits_quote_them() -> None:
    """``CALIBRATION_LIMITS`` 1-3 are checked against these strings, so their format is the contract."""
    rows = _full_session(6) + _full_session(6, instrument_id=101, bid="9", ask="11")
    assert cited_figures(calibrate(rows, full_sessions_only=True)) == [
        "20.000% at 09:37",
        "20.000% at 15:37",
        "14 instrument-hours",
        "0 / 1 / 0 / 1",
        "1 full sessions",
    ]
