from __future__ import annotations

import dataclasses
from datetime import date, timedelta
from typing import Any

import psycopg
import pytest

from app.services.strategy_decision_context import (
    DecisionInputs,
    DecisionVix,
    build_decision_context,
    store_decision_context,
)
from app.services.strategy_horizon_context import store_horizon_context
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401
from tests.test_strategy_horizon_context import _DECISION_AT, _build, _classification


@pytest.mark.integration
def test_horizon_row_round_trip_and_constraints(
    ebull_test_conn: psycopg.Connection[tuple[Any, ...]],  # noqa: F811
) -> None:
    conn = ebull_test_conn
    iid = 2_523_001
    conn.execute(
        """
        INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, sector,
                                 is_tradable, instrument_type_id, first_seen_at, last_seen_at)
        VALUES (%s, 'HZ1', 'Horizon Test', '4', 'USD', '10', TRUE, 5, NOW(), NOW())
        """,
        (iid,),
    )
    context = build_decision_context(
        strategy_id="hz",
        strategy_version="v1",
        instrument_id=iid,
        decision_at=_DECISION_AT,
        signal_id=None,
        classification=_classification(),
        inputs=DecisionInputs(
            as_traded_price=None,
            as_traded_price_basis=None,
            trailing_mean_share_volume=None,
            trailing_median_share_volume=None,
            trailing_mean_dollar_volume=None,
            trailing_median_dollar_volume=None,
            zero_volume_frequency=None,
            intraday_coverage=None,
            relative_volume=None,
            spread_bps=None,
            realised_volatility=None,
            gap_pct=None,
            market_sector_residual_z=None,
            vix=DecisionVix(None, None, None, "missing_source"),
        ),
    )
    context_id = store_decision_context(conn, context)
    horizon = _build()
    store_horizon_context(conn, context_id, horizon)
    row = conn.execute(
        "SELECT verdict, market_return_5, knowledge_session, mechanism FROM strategy_decision_horizon_contexts "
        "WHERE context_id = %s",
        (context_id,),
    ).fetchone()
    assert row == (
        "usable",
        horizon.measures["market_return_5"],
        date(2026, 7, 21),
        "no_known_catalyst_liquidity_candidate",
    )

    # A usable row may never carry a NULL measure.
    with pytest.raises(psycopg.errors.CheckViolation):
        with conn.transaction():
            conn.execute(
                "UPDATE strategy_decision_horizon_contexts SET market_return_1 = NULL WHERE context_id = %s",
                (context_id,),
            )
    # A refused row must name its reason.
    with pytest.raises(psycopg.errors.CheckViolation):
        with conn.transaction():
            conn.execute(
                "UPDATE strategy_decision_horizon_contexts SET verdict = 'refused' WHERE context_id = %s",
                (context_id,),
            )
    # Partial intraday provenance is invalid.
    with pytest.raises(psycopg.errors.CheckViolation):
        with conn.transaction():
            conn.execute(
                "UPDATE strategy_decision_horizon_contexts SET intraday_state = 'complete' WHERE context_id = %s",
                (context_id,),
            )
    # Cascade with the parent decision.
    conn.execute("DELETE FROM strategy_decision_contexts WHERE context_id = %s", (context_id,))
    assert conn.execute("SELECT count(*) FROM strategy_decision_horizon_contexts").fetchone() == (0,)

    refused = _build(mechanism=None)
    context2 = dataclasses.replace(context, decision_at=_DECISION_AT + timedelta(minutes=1))
    context_id2 = store_decision_context(conn, context2)
    store_horizon_context(conn, context_id2, refused)
    stored = conn.execute(
        "SELECT verdict, refusal_reason, market_return_1 FROM strategy_decision_horizon_contexts WHERE context_id = %s",
        (context_id2,),
    ).fetchone()
    assert stored is not None
    assert stored[0] == "refused" and "event_mechanism" in stored[1]
    assert stored[2] == refused.measures["market_return_1"]


@pytest.mark.integration
def test_every_builder_outcome_satisfies_the_table_checks(
    ebull_test_conn: psycopg.Connection[tuple[Any, ...]],  # noqa: F811
) -> None:
    from decimal import Decimal

    from app.services.strategy_horizon_context import IntradayCoverage

    conn = ebull_test_conn
    iid = 2_523_002
    conn.execute(
        """
        INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, sector,
                                 is_tradable, instrument_type_id, first_seen_at, last_seen_at)
        VALUES (%s, 'HZ2', 'Horizon Test 2', '4', 'USD', '10', TRUE, 5, NOW(), NOW())
        """,
        (iid,),
    )
    base = build_decision_context(
        strategy_id="hz2",
        strategy_version="v1",
        instrument_id=iid,
        decision_at=_DECISION_AT,
        signal_id=None,
        classification=_classification(),
        inputs=DecisionInputs(
            as_traded_price=None,
            as_traded_price_basis=None,
            trailing_mean_share_volume=None,
            trailing_median_share_volume=None,
            trailing_mean_dollar_volume=None,
            trailing_median_dollar_volume=None,
            zero_volume_frequency=None,
            intraday_coverage=None,
            relative_volume=None,
            spread_bps=None,
            realised_volatility=None,
            gap_pct=None,
            market_sector_residual_z=None,
            vix=DecisionVix(None, None, None, "missing_source"),
        ),
    )
    scenarios = [
        _build(),
        _build(mechanism=None),
        _build(classification=None),
        _build(requires_intraday=True),
        _build(requires_intraday=True, intraday=IntradayCoverage("h-v1", Decimal("0.5"), 390, 195)),
        _build(requires_intraday=True, intraday=IntradayCoverage("h-v1", Decimal("1"), 390, 390)),
        _build(intraday=IntradayCoverage("h-v1", Decimal("0.5"), 390, 195)),
    ]
    for n, horizon in enumerate(scenarios):
        ctx = dataclasses.replace(base, decision_at=_DECISION_AT + timedelta(minutes=n))
        store_horizon_context(conn, store_decision_context(conn, ctx), horizon)
    assert conn.execute("SELECT count(*) FROM strategy_decision_horizon_contexts").fetchone() == (len(scenarios),)
