from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

from scripts.measure_2838_vol_carry_financing import FinancingPosition, measure


def _position(
    *,
    symbol: str = "SVXY",
    position_id: int = 10,
    initial_investment: Decimal = Decimal("1000"),
    total_external_fees: Decimal = Decimal("1.50"),
    external_fee_missing: bool = False,
    trade_fee_missing: bool = False,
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
        external_fee_missing=external_fee_missing,
        trade_fee_missing=trade_fee_missing,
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
    assert result["missing_external_fee_count"] == 0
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
        "external_fee_missing": False,
        "trade_fee_missing": False,
        "trade_fees": "0",
        "external_fee_reconciliation": "mismatch",
        "reason": "totalFees combines financing with dividends; no fee line items were retained",
    }


def test_measure_counts_missing_external_fee() -> None:
    result = measure([_position(total_external_fees=Decimal("0"), external_fee_missing=True)])

    assert result["missing_external_fee_count"] == 1
    products = cast(list[dict[str, object]], result["products"])
    assert products[0]["external_fee_missing"] is True


def test_measure_marks_reconciliation_unknown_when_trade_fee_is_missing() -> None:
    result = measure([_position(trade_fee_missing=True)])

    products = cast(list[dict[str, object]], result["products"])
    assert products[0]["trade_fee_missing"] is True
    assert products[0]["external_fee_reconciliation"] == "unknown"
