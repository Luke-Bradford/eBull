"""#2232 — the superseded-denominator guard, as pure policy + payload shape.

No DB. The end-to-end half lives in
``tests/test_ownership_rollup.py::TestSupersededDenominator``.

The residual this reaches is the one the partial-class guard names and cannot touch:
a cover-page count that EXISTS (so the scope arm is off) and is wrong, on an issuer
with no 13F managers (so the pigeonhole arm is off). Measured on dev 2026-11-30,
that residual is exactly two instruments, both with a denominator of 1:

* ``HQ`` (Horizon Quantum) — the FY2025 20-F cover, balance sheet and weighted
  average all report 1 share for the pre-listing holdco at 2025-12-31; Form 4s
  filed from March 2026 report 19,744,585.
* ``LBGJ`` (Li Bang) — the FY2026 20-F carries an undimensioned
  ``CommonStockSharesOutstanding`` of 1 at 2026-03-27, a mid-year instant inside a
  reorganisation; the Form 3s and 4s after it report 12,801,000.

The argument is an ORDER argument, not a threshold. A Form 3/4 Table I balance or a
13F position counts shares the holder actually holds on its own date, and nobody
can hold more shares than exist. So a position dated AFTER the share count that is
larger than the whole count proves the count no longer describes the company:
shares were issued since (a listing, a merger) or the count was tagged wrongly.
The percentage is unpublishable either way (#1662: fail closed).

The date order is what keeps the open numerator tickets out. #2229 (stale 13F) and
#2231 (an unadjusted pre-split balance) are positions dated BEFORE the count they
are compared with, and a same-date over-100% holder stays visible as the
partial-class control does. 13D/G is excluded because its aggregate amount counts
shares the holder only has the right to acquire (Rule 13d-3(d)(1)), which can
legitimately exceed the shares outstanding.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal

import pytest

from app.services.ownership_rollup import (
    Holder,
    HolderLot,
    OwnershipRollup,
    OwnershipSlice,
    _build_slice,
    denominator_superseded_by_later_holding,
)

_AS_OF = date(2025, 12, 31)
_LATER = date(2026, 3, 25)


def _holder(shares: str, *, source: str = "form4", as_of: date | None = _LATER) -> Holder:
    return Holder(
        filer_cik=None,
        filer_name="Holder",
        shares=Decimal(shares),
        pct_outstanding=Decimal(0),
        winning_source=source,  # type: ignore[arg-type]
        winning_accession="acc-1",
        winning_edgar_url=None,
        as_of_date=as_of,
        filer_type=None,
        dropped_sources=(),
    )


def _slice(category: str, holders: list[Holder], basis: str = "pie_wedge") -> OwnershipSlice:
    return _build_slice(category, holders, Decimal(1), denominator_basis=basis)  # type: ignore[arg-type]


def _fires(slices: tuple[OwnershipSlice, ...], *, outstanding: str = "1", as_of: date | None = _AS_OF) -> bool:
    return denominator_superseded_by_later_holding(slices, denominator_as_of=as_of, outstanding=Decimal(outstanding))


class TestDenominatorSupersededByLaterHolding:
    def test_hq_shape_fires(self) -> None:
        """HQ: count of 1 at 2025-12-31, a Form 4 in March 2026 holds 19,744,585."""
        assert _fires((_slice("insiders", [_holder("19744585")]),)) is True

    @pytest.mark.parametrize("source", ["form4", "form3", "13f"])
    def test_every_held_shares_channel_counts(self, source: str) -> None:
        category = "institutions" if source == "13f" else "insiders"
        assert _fires((_slice(category, [_holder("2", source=source)]),)) is True

    def test_same_date_does_not_fire(self) -> None:
        """A position on the count's own date that exceeds it is the partial-class
        guard's case (or a numerator defect), not this one."""
        assert _fires((_slice("insiders", [_holder("19744585", as_of=_AS_OF)]),)) is False

    def test_earlier_position_does_not_fire(self) -> None:
        """#2231's shape: a pre-split balance dated before a post-split count. The
        numerator is the wrong one, so suppressing the card here would hide it."""
        assert _fires((_slice("insiders", [_holder("19744585", as_of=date(2025, 6, 30))]),)) is False

    def test_undated_position_does_not_fire(self) -> None:
        assert _fires((_slice("insiders", [_holder("19744585", as_of=None)]),)) is False

    def test_no_denominator_date_does_not_fire(self) -> None:
        assert _fires((_slice("insiders", [_holder("19744585")]),), as_of=None) is False

    def test_position_that_fits_does_not_fire(self) -> None:
        assert _fires((_slice("insiders", [_holder("1000")]),), outstanding="1000") is False

    @pytest.mark.parametrize("source", ["13d", "13g"])
    def test_blockholder_aggregate_does_not_count(self, source: str) -> None:
        """A 13D/G aggregate includes shares the holder can acquire within 60 days
        (Rule 13d-3(d)(1)), so it can exceed the shares outstanding for real."""
        assert _fires((_slice("blockholders", [_holder("19744585", source=source)]),)) is False

    def test_memo_overlays_do_not_count(self) -> None:
        """A DEF 14A or N-PORT row is a non-additive restatement, never a pie wedge."""
        slices = (
            _slice("def14a_unmatched", [_holder("19744585", source="def14a")], basis="proxy_disclosure"),
            _slice("institutions", [_holder("19744585", source="13f")], basis="institution_subset"),
        )
        assert _fires(slices) is False

    def test_a_later_lot_fires_when_the_winning_lot_is_earlier(self) -> None:
        """LBGJ: count of 1 at 2026-03-27. Huang Feng's holder carries his Form 3
        date (2026-03-18), but his later Form 4 lot holds 73,788 on 2026-08-17."""
        count_date = date(2026, 3, 27)
        lbgj = replace(
            _holder("12874788", source="form3", as_of=date(2026, 3, 18)),
            lots=(
                HolderLot("direct", Decimal("12801000"), "form3", "acc-3", None, date(2026, 3, 18)),
                HolderLot("indirect", Decimal("73788"), "form4", "acc-4", None, date(2026, 8, 17)),
            ),
        )
        assert _fires((_slice("insiders", [lbgj]),), as_of=count_date) is True

    def test_lots_all_before_the_count_do_not_fire(self) -> None:
        """Read lot by lot, so the holder's summed figure cannot borrow a later
        lot's date: two earlier lots stay earlier."""
        holder = replace(
            _holder("20", as_of=date(2025, 6, 30)),
            lots=(
                HolderLot("direct", Decimal("10"), "form4", "acc-1", None, date(2025, 6, 30)),
                HolderLot("indirect", Decimal("10"), "form4", "acc-2", None, date(2025, 3, 31)),
            ),
        )
        assert _fires((_slice("insiders", [holder]),), outstanding="5") is False

    def test_largest_later_holder_decides(self) -> None:
        """One later holder over the count is enough, whatever the others hold."""
        slices = (
            _slice(
                "insiders",
                [_holder("1"), _holder("50", as_of=date(2025, 1, 1)), replace(_holder("3"), filer_name="Other")],
            ),
        )
        assert _fires(slices, outstanding="2") is True


class TestSupersededNoDataPayload:
    def _payload(self) -> OwnershipRollup:
        return OwnershipRollup.no_data(
            symbol="ZHQ",
            instrument_id=999_101,
            reason="superseded_denominator",
            stale_as_of=_AS_OF,
        )

    def test_reason_and_as_of_are_carried(self) -> None:
        rollup = self._payload()
        assert rollup.no_data_reason == "superseded_denominator"
        assert rollup.shares_outstanding is None
        assert rollup.shares_outstanding_as_of == _AS_OF
        assert rollup.slices == ()

    def test_banner_names_the_cause_and_date(self) -> None:
        banner = self._payload().banner
        assert banner.state == "no_data"
        assert banner.variant == "error"
        assert "31 Dec 2025" in banner.body
        assert "more shares than" in banner.body
        assert "too stale" not in banner.body.lower()
        assert "does not cover the whole company" not in banner.body

    def test_requires_the_as_of(self) -> None:
        """The banner names the date the count was taken; without it the copy is a lie."""
        with pytest.raises(ValueError):
            OwnershipRollup.no_data(symbol="ZHQ", instrument_id=999_101, reason="superseded_denominator")
