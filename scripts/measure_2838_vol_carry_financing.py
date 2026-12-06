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
    external_fee_missing: bool
    trade_fee_missing: bool


def _calendar_nights(opened_at: datetime, closed_at: datetime) -> tuple[int, int, int]:
    """Return total, weekday and Saturday/Sunday calendar nights."""
    start = opened_at.astimezone(UTC).date()
    end = closed_at.astimezone(UTC).date()
    nights = [start + timedelta(days=offset) for offset in range((end - start).days)]
    weekend = sum(night.weekday() in _WEEKEND_DAYS for night in nights)
    return len(nights), len(nights) - weekend, weekend


def _reconciliation(position: FinancingPosition) -> str:
    if position.external_fee_missing or position.trade_fee_missing:
        return "unknown"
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
                "external_fee_missing": position.external_fee_missing,
                "trade_fee_missing": position.trade_fee_missing,
                "external_fee_reconciliation": _reconciliation(position),
                "reason": _NO_LINE_ITEMS_REASON,
            }
        )
    return {
        "verdict": "inconclusive",
        "missing_external_fee_count": sum(position.external_fee_missing for position in positions),
        "missing_trade_fee_count": sum(position.trade_fee_missing for position in positions),
        "products": products,
    }


_POSITIONS_SQL = """
WITH final_positions AS (
    SELECT DISTINCT ON (position_id)
           bpc.position_id, bpc.instrument_id, bpc.initial_amount_in_dollars,
           bpc.open_date_time, bpc.total_fees,
           COALESCE(bpc.raw_payload->>'totalExternalFees', '0') AS total_external_fees,
           bpc.raw_payload->>'totalExternalFees' IS NULL AS external_fee_missing
    FROM broker_positions_closed bpc
    ORDER BY position_id, closed_detected_at DESC
), closed AS (
    SELECT position_id, MAX(executed_at) AS closed_at, COALESCE(SUM(fees_usd), 0) AS trade_fees,
           COUNT(fees_usd) < COUNT(*) AS trade_fee_missing
    FROM trade_events
    WHERE event_kind = 'close'
    GROUP BY position_id
)
SELECT i.symbol, final_positions.position_id, final_positions.initial_amount_in_dollars,
       final_positions.open_date_time, closed.closed_at, final_positions.total_fees,
       final_positions.total_external_fees, closed.trade_fees, final_positions.external_fee_missing,
       closed.trade_fee_missing
FROM final_positions
JOIN instruments i ON i.instrument_id = final_positions.instrument_id
JOIN closed USING (position_id)
WHERE i.symbol = ANY(%s)
ORDER BY i.symbol, final_positions.position_id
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
            external_fee_missing=bool(row[8]),
            trade_fee_missing=bool(row[9]),
        )
        for row in rows
    ]


def main() -> None:
    print(json.dumps(measure(load_positions()), indent=2))


if __name__ == "__main__":  # pragma: no cover
    main()
