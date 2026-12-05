"""Read the retained #2838 demo CFD fee evidence without broker I/O.

The broker's position payload has only aggregate ``totalFees`` (overnight fees
plus dividends).  It has no weekday/weekend fee line items, so this readout
does not turn either ``totalFees`` or ``totalExternalFees`` into financing.
Instead it reports the calendar-night exposure, reconciles the requested
external-fee and trade-fee fields, and refuses the stage-1 verdict until the
missing fee components are measured.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg

from app.config import settings

FINANCING_BAR = Decimal("0.02")
PRODUCTS = ("SVOL", "SVXY")
_WEEKEND_DAYS = frozenset((5, 6))
_NO_LINE_ITEMS_REASON = "totalFees combines financing with dividends; no fee line items were retained"


@dataclass(frozen=True)
class FinancingPosition:
    symbol: str
    position_id: int
    initial_investment: Decimal
    opened_at: datetime
    closed_at: datetime
    total_fees: Decimal
    total_external_fees: Decimal
    trade_fees: Decimal


def _calendar_nights(opened_at: datetime, closed_at: datetime) -> tuple[int, int, int]:
    """Return total, weekday and Saturday/Sunday calendar nights."""
    start = opened_at.astimezone(UTC).date()
    end = closed_at.astimezone(UTC).date()
    nights = [start + timedelta(days=offset) for offset in range((end - start).days)]
    weekend = sum(night.weekday() in _WEEKEND_DAYS for night in nights)
    return len(nights), len(nights) - weekend, weekend


def stage_one_verdict(annualised_financing_rate: Decimal) -> str:
    return "pass" if annualised_financing_rate <= FINANCING_BAR else "fail"


def _reconciliation(position: FinancingPosition) -> str:
    return "matched" if position.total_external_fees == position.trade_fees else "mismatch"


def measure(positions: list[FinancingPosition]) -> dict[str, object]:
    """Render the readout, refusing a financing rate without fee components."""
    by_symbol: dict[str, list[FinancingPosition]] = defaultdict(list)
    for position in positions:
        by_symbol[position.symbol].append(position)

    products: list[dict[str, object]] = []
    for symbol in sorted(by_symbol):
        product_positions = by_symbol[symbol]
        if len(product_positions) != 1:
            products.append(
                {
                    "symbol": symbol,
                    "financing": None,
                    "annualised_financing_rate": None,
                    "reason": "multiple positions need fee line-item evidence before aggregation",
                }
            )
            continue
        position = product_positions[0]
        calendar_nights, weekday_nights, weekend_nights = _calendar_nights(position.opened_at, position.closed_at)
        products.append(
            {
                "symbol": symbol,
                "calendar_nights": calendar_nights,
                "weekday_nights": weekday_nights,
                "weekend_nights": weekend_nights,
                "initial_investment": str(position.initial_investment),
                "financing": None,
                "annualised_financing_rate": None,
                "total_fees": str(position.total_fees),
                "total_external_fees": str(position.total_external_fees),
                "trade_fees": str(position.trade_fees),
                "external_fee_reconciliation": _reconciliation(position),
                "reason": _NO_LINE_ITEMS_REASON,
            }
        )
    return {"bar": str(FINANCING_BAR), "verdict": "inconclusive", "products": products}


_POSITIONS_SQL = """
WITH opened AS (
    SELECT i.symbol, te.position_id, te.executed_at AS opened_at,
           te.raw_payload->>'initialAmountInDollars' AS initial_investment,
           te.raw_payload->>'totalFees' AS total_fees,
           te.raw_payload->>'totalExternalFees' AS total_external_fees
    FROM trade_events te
    JOIN instruments i ON i.instrument_id = te.instrument_id
    WHERE te.event_kind = 'open' AND i.symbol = ANY(%s)
), closed AS (
    SELECT position_id, MAX(executed_at) AS closed_at, SUM(fees_usd) AS trade_fees
    FROM trade_events
    WHERE event_kind = 'close'
    GROUP BY position_id
)
SELECT opened.symbol, opened.position_id, opened.initial_investment, opened.opened_at,
       closed.closed_at, opened.total_fees, opened.total_external_fees, closed.trade_fees
FROM opened
JOIN closed USING (position_id)
ORDER BY opened.symbol, opened.position_id
"""


def _decimal(value: Any, field: str) -> Decimal:
    if value is None:
        raise ValueError(f"missing {field}")
    return Decimal(str(value))


def load_positions() -> list[FinancingPosition]:
    with psycopg.connect(settings.database_url) as conn:
        rows = conn.execute(_POSITIONS_SQL, (list(PRODUCTS),)).fetchall()
    return [
        FinancingPosition(
            symbol=row[0],
            position_id=int(row[1]),
            initial_investment=_decimal(row[2], "initialAmountInDollars"),
            opened_at=row[3],
            closed_at=row[4],
            total_fees=_decimal(row[5], "totalFees"),
            total_external_fees=_decimal(row[6], "totalExternalFees"),
            trade_fees=_decimal(row[7], "fees"),
        )
        for row in rows
    ]


def main() -> None:
    print(json.dumps(measure(load_positions()), indent=2))


if __name__ == "__main__":  # pragma: no cover
    main()
