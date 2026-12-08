"""#3545 slice 2 — the v4/v5 re-pricing harness swaps the whole band table and puts it back."""

from __future__ import annotations

from decimal import Decimal

import pytest

from app.services import cost_model
from app.services.cost_model import V4_BANDS, band_for, cost_band_for
from scripts.reprice_3545_cost_model_v5 import priced_with


def test_inside_the_block_every_lookup_reads_the_v4_table() -> None:
    with priced_with(V4_BANDS):
        assert band_for(Decimal("50")).p75_spread_pct == Decimal("0.509")
        assert cost_band_for(Decimal("50"), price_basis="split_adjusted").p75_spread_pct == Decimal("1.450")


def test_the_live_table_comes_back_after_the_block_even_on_error() -> None:
    live = (cost_model.BANDS, cost_model.UNKNOWN_NOMINAL_PRICE_BAND)
    with pytest.raises(RuntimeError), priced_with(V4_BANDS):
        raise RuntimeError("boom")
    assert (cost_model.BANDS, cost_model.UNKNOWN_NOMINAL_PRICE_BAND) == live
    assert band_for(Decimal("50")).p75_spread_pct == Decimal("0.471")
