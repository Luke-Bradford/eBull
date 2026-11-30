"""#3615: does eToro's close ``netProfit`` net a position's fees and dividends? Measured across ex-dates (read-only).

    PYTHONPATH=. uv run python -m scripts.audit_3615_fees_across_ex_date

Ranking-pot-v1's slot ledger refuses ``pot_slot_fees_ambiguous`` on the first close event whose ``fees_usd`` is
non-zero or NULL, because whether ``netProfit`` already includes ``totalFees`` (overnight fees, dividends) is not
documented. A dividend makes ``totalFees`` non-zero, so a slot that holds through its first ex-date would stay in cash
for good. This prints the evidence that settles it, over the whole dev ledger (no sample):

- close events: total, ``fees_usd`` non-zero, ``fees_usd`` NULL;
- every closed position whose holding window contains an ex-date of its instrument (``dividend_events``): open and
  close dates, the ex-dates, ``fees_usd``, ``netProfit``, the price-only P&L ``(close − open) × units``, and the
  fee fields of the raw close payload. ``netProfit`` = price-only P&L means fees are NOT netted; ``netProfit`` =
  price-only P&L + fees means they are;
- every open broker position held across an ex-date, with its ``totalFees``.

Nothing is written.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Final

import psycopg

from app.config import settings

_FEE_KEYS: Final = (
    "netProfit",
    "totalFees",
    "fees",
    "totalExternalFees",
    "totalExternalTaxes",
    "closeRate",
    "openRate",
)

_CLOSED_ACROSS_EX_DATE: Final = """
    SELECT o.position_id, o.instrument_id, o.executed_at::date, cl.executed_at::date, o.price, cl.price, cl.units,
           cl.fees_usd, cl.realized_pnl_usd, cl.raw_payload,
           (SELECT array_agg(d.ex_date ORDER BY d.ex_date)
            FROM dividend_events d
            WHERE d.instrument_id = o.instrument_id
              AND d.ex_date > o.executed_at::date AND d.ex_date <= cl.executed_at::date) AS ex_dates
    FROM trade_events o
    JOIN trade_events cl ON cl.position_id = o.position_id AND cl.event_kind = 'close'
    WHERE o.event_kind = 'open'
    ORDER BY o.executed_at, cl.executed_at
"""

_EVERY_CLOSE: Final = """
    SELECT i.symbol, o.executed_at::date, cl.executed_at::date, cl.raw_payload
    FROM trade_events cl
    LEFT JOIN trade_events o ON o.position_id = cl.position_id AND o.event_kind = 'open'
    LEFT JOIN instruments i ON i.instrument_id = cl.instrument_id
    WHERE cl.event_kind = 'close'
    ORDER BY cl.executed_at
"""

_OPEN_ACROSS_EX_DATE: Final = """
    SELECT bp.position_id, bp.instrument_id, bp.open_date_time::date, bp.raw_payload -> 'totalFees',
           (SELECT array_agg(d.ex_date ORDER BY d.ex_date)
            FROM dividend_events d
            WHERE d.instrument_id = bp.instrument_id
              AND d.ex_date > bp.open_date_time::date AND d.ex_date <= now()::date) AS ex_dates
    FROM broker_positions bp
    WHERE bp.open_date_time IS NOT NULL
    ORDER BY bp.open_date_time
"""


def _price_pnl(open_price: Decimal | None, close_price: Decimal | None, units: Decimal) -> Decimal | None:
    if open_price is None or close_price is None:
        return None
    return (close_price - open_price) * units


def main() -> None:
    with psycopg.connect(settings.database_url) as conn:
        total, non_zero, null = conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE fees_usd <> 0), count(*) FILTER (WHERE fees_usd IS NULL) "
            "FROM trade_events WHERE event_kind = 'close'"
        ).fetchone() or (0, 0, 0)
        print(f"close events: {total}; fees_usd non-zero: {non_zero}; fees_usd NULL: {null}")

        rows: list[Any] = conn.execute(_CLOSED_ACROSS_EX_DATE).fetchall()
        across = [r for r in rows if r[10]]
        print(f"closed position slices: {len(rows)}; held across an ex-date: {len(across)}")
        for position_id, instrument_id, opened, closed, op, cp, units, fees, net, payload, ex_dates in across:
            fields = {k: payload[k] for k in _FEE_KEYS if k in payload}
            print(
                f"  position {position_id} instrument {instrument_id} {opened}→{closed} ex {[str(d) for d in ex_dates]}"
                f" fees_usd={fees} netProfit={net} price_pnl={_price_pnl(op, cp, units)} payload={fields}"
            )

        # ``dividend_events`` is SEC-sourced and holds few ex-dates, so also print every close's residual from its
        # own payload: netProfit − (closeRate − openRate) × units. A non-zero residual is whatever eToro nets in
        # beyond the price move (fees, dividends); the operator reads it beside the instrument's public ex-dates.
        print("every close: symbol, open → close, fees, netProfit, price-only P&L, residual")
        incomplete = 0
        for symbol, opened, closed, payload in conn.execute(_EVERY_CLOSE).fetchall():
            # A payload missing a field is counted and shown, never allowed to stop the audit.
            fields = [payload.get(k) for k in ("units", "closeRate", "openRate", "netProfit")]
            if any(f is None for f in fields):
                incomplete += 1
                print(f"  {symbol} {opened}→{closed} incomplete payload: {[k for k in payload if k in _FEE_KEYS]}")
                continue
            units, close_rate, open_rate, net = (Decimal(str(f)) for f in fields)
            price_pnl = (close_rate - open_rate) * units
            print(
                f"  {symbol} {opened}→{closed} fees={payload.get('fees')} netProfit={net}"
                f" price_pnl={price_pnl:.4f} residual={net - price_pnl:.4f}"
            )

        print(f"closes with an incomplete payload: {incomplete}")

        held: list[Any] = conn.execute(_OPEN_ACROSS_EX_DATE).fetchall()
        open_across = [r for r in held if r[4]]
        print(f"open broker positions: {len(held)}; held across an ex-date: {len(open_across)}")
        for position_id, instrument_id, opened, total_fees, ex_dates in open_across:
            print(
                f"  position {position_id} instrument {instrument_id} opened {opened}"
                f" ex {[str(d) for d in ex_dates]} totalFees={total_fees}"
            )


if __name__ == "__main__":
    main()
