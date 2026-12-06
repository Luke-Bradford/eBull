from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

from scripts.measure_2838_vol_carry_financing import _POSITIONS_SQL, FinancingPosition, measure


def _position(
    *,
    symbol: str = "SVXY",
    position_id: int = 10,
    initial_investment: Decimal = Decimal("1000"),
    total_external_fees: Decimal = Decimal("1.50"),
) -> FinancingPosition:
    return FinancingPosition(
        symbol=symbol,
        position_id=position_id,
        initial_investment=initial_investment,
        opened_at=datetime(2026, 9, 28, 13, 41, tzinfo=UTC),
        closed_at=datetime(2026, 10, 9, 14, 29, tzinfo=UTC),
        total_fees=Decimal("0"),
        total_external_fees=total_external_fees,
        trade_fees=Decimal("0"),
    )


def test_measure_reports_calendar_nights_and_refuses_external_fee_as_financing() -> None:
    result = measure(
        [
            _position(),
            _position(
                symbol="SVOL",
                position_id=11,
                initial_investment=Decimal("480.33"),
                total_external_fees=Decimal("0.72"),
            ),
        ]
    )

    assert result["verdict"] == "inconclusive"
    products = cast(list[dict[str, object]], result["products"])
    assert products[0] == {
        "symbol": "SVOL",
        "calendar_nights": 11,
        "weekday_nights": 9,
        "weekend_nights": 2,
        "initial_investment": "480.33",
        "financing": None,
        "annualised_financing_rate": None,
        "total_fees": "0",
        "total_external_fees": "0.72",
        "trade_fees": "0",
        "external_fee_reconciliation": "mismatch",
        "reason": "totalFees combines financing with dividends; no fee line items were retained",
    }


def test_positions_query_uses_one_final_closed_snapshot_per_position() -> None:
    assert "broker_positions_closed" in _POSITIONS_SQL
    assert "DISTINCT ON (position_id)" in _POSITIONS_SQL
    assert "bpc.total_fees" in _POSITIONS_SQL
    assert "te.raw_payload->>'totalFees'" not in _POSITIONS_SQL
