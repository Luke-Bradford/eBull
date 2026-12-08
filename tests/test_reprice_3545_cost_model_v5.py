"""#3545 slice 2 — the v4/v5 re-pricing harness swaps the whole band table and puts it back."""

from __future__ import annotations

import sys
import types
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


def test_a_module_that_bound_the_names_itself_is_swapped_and_restored() -> None:
    """``from cost_model import BANDS`` makes a second binding; swapping only cost_model's would miss it."""
    from app.services import execution_tca, hunt_compute

    live_bands, live_max = cost_model.BANDS, cost_model.UNKNOWN_NOMINAL_PRICE_BAND
    with priced_with(V4_BANDS):
        assert execution_tca.BANDS is V4_BANDS
        assert hunt_compute.UNKNOWN_NOMINAL_PRICE_BAND.p75_spread_pct == Decimal("1.450")
    assert execution_tca.BANDS is live_bands
    assert hunt_compute.UNKNOWN_NOMINAL_PRICE_BAND is live_max


def test_a_module_first_imported_inside_the_block_is_restored_too() -> None:
    """A module imported in the block binds the swapped table; it must not keep it after the block."""
    name = "_reprice_3545_imported_inside"
    try:
        with priced_with(V4_BANDS):
            late = types.ModuleType(name)
            vars(late)["BANDS"] = cost_model.BANDS  # what `from cost_model import BANDS` binds in the block
            sys.modules[name] = late
        assert vars(late)["BANDS"] is cost_model.BANDS
        assert vars(late)["BANDS"] is not V4_BANDS
    finally:
        sys.modules.pop(name, None)


def test_a_module_already_bound_to_the_swapped_table_keeps_it_after_the_block() -> None:
    """Exit restores what entry changed; it must not rewrite a binding that held the swapped table all along."""
    name = "_reprice_3545_bound_to_v4"
    early = types.ModuleType(name)
    vars(early)["BANDS"] = V4_BANDS
    sys.modules[name] = early
    try:
        with priced_with(V4_BANDS):
            pass
        assert vars(early)["BANDS"] is V4_BANDS
    finally:
        sys.modules.pop(name, None)
