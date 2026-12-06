from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast

import psycopg
from psycopg.types.json import Jsonb

from scripts.measure_2838_vol_carry_financing import _POSITIONS_SQL, FinancingPosition, measure


def _copy_closed_position(conn: psycopg.Connection[Any], *, position_id: int, detected_at: datetime) -> None:
    conn.execute(
        """
        INSERT INTO broker_positions_closed
            (position_id, instrument_id, is_buy, units, initial_units, amount, initial_amount_in_dollars,
             open_rate, open_conversion_rate, open_date_time, stop_loss_rate, take_profit_rate,
             is_no_stop_loss, is_no_take_profit, leverage, is_tsl_enabled, total_fees, source,
             raw_payload, updated_at, closed_detected_at, settlement_type_id)
        SELECT position_id, instrument_id, is_buy, units, initial_units, amount, initial_amount_in_dollars,
               open_rate, open_conversion_rate, open_date_time, stop_loss_rate, take_profit_rate,
               is_no_stop_loss, is_no_take_profit, leverage, is_tsl_enabled, total_fees, source,
               raw_payload, updated_at, %s, settlement_type_id
        FROM broker_positions
        WHERE position_id = %s
        """,
        (detected_at, position_id),
    )


def _archive_position(
    conn: psycopg.Connection[Any],
    *,
    position_id: int,
    instrument_id: int,
    symbol: str,
    external_fees: str | None,
    total_fees: str,
    detected_at: datetime,
) -> None:
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) VALUES (%s, %s, %s, TRUE)",
        (instrument_id, symbol, symbol),
    )
    payload = {} if external_fees is None else {"totalExternalFees": external_fees}
    conn.execute(
        """
        INSERT INTO broker_positions
            (position_id, instrument_id, is_buy, units, amount, initial_amount_in_dollars,
             open_rate, open_conversion_rate, open_date_time, total_fees, raw_payload)
        VALUES (%s, %s, TRUE, 1, 100, 100, 100, 1, '2026-09-28T13:41Z', %s, %s)
        """,
        (position_id, instrument_id, Decimal(total_fees), Jsonb(payload)),
    )
    _copy_closed_position(conn, position_id=position_id, detected_at=detected_at)


def _close_with_unknown_fee(
    conn: psycopg.Connection[Any], *, position_id: int, instrument_id: int, executed_at: str = "2026-10-09T14:29Z"
) -> None:
    conn.execute(
        """
        INSERT INTO trade_events
            (position_id, etoro_instrument_id, instrument_id, event_kind, side, units, executed_at,
             fees_usd, source, raw_payload, environment)
        VALUES (%s, %s, %s, 'close', 'sell', 1, %s, NULL, 'etoro_history', '{}', 'demo')
        """,
        (position_id, instrument_id, instrument_id, executed_at),
    )


def _close_with_fee(
    conn: psycopg.Connection[Any], *, position_id: int, instrument_id: int, fee: Decimal, executed_at: str
) -> None:
    conn.execute(
        """
        INSERT INTO trade_events
            (position_id, etoro_instrument_id, instrument_id, event_kind, side, units, executed_at,
             fees_usd, source, raw_payload, environment)
        VALUES (%s, %s, %s, 'close', 'sell', 1, %s, %s, 'etoro_history', '{}', 'demo')
        """,
        (position_id, instrument_id, instrument_id, executed_at, fee),
    )


def test_positions_query_uses_one_final_closed_snapshot_per_position(
    ebull_test_conn: psycopg.Connection[Any],
) -> None:
    conn = ebull_test_conn
    _archive_position(
        conn,
        position_id=101,
        instrument_id=1,
        symbol="SVXY",
        external_fees="1.00",
        total_fees="1.00",
        detected_at=datetime(2026, 10, 9, 15, tzinfo=UTC),
    )
    conn.execute(
        "UPDATE broker_positions SET total_fees = 2, raw_payload = %s WHERE position_id = 101",
        (Jsonb({"totalExternalFees": "2.00"}),),
    )
    _copy_closed_position(conn, position_id=101, detected_at=datetime(2026, 10, 9, 16, tzinfo=UTC))
    _archive_position(
        conn,
        position_id=102,
        instrument_id=2,
        symbol="SVOL",
        external_fees=None,
        total_fees="0",
        detected_at=datetime(2026, 10, 9, 15, tzinfo=UTC),
    )
    _close_with_unknown_fee(conn, position_id=101, instrument_id=1)
    _close_with_unknown_fee(conn, position_id=101, instrument_id=1, executed_at="2026-10-09T14:30Z")
    _close_with_fee(
        conn,
        position_id=101,
        instrument_id=1,
        fee=Decimal("0.25"),
        executed_at="2026-10-09T14:31Z",
    )
    _close_with_unknown_fee(conn, position_id=102, instrument_id=2)
    conn.commit()

    rows = conn.execute(_POSITIONS_SQL, (["SVXY", "SVOL"],)).fetchall()

    assert [(row[0], row[1], row[5], row[6], row[7], row[8], row[9]) for row in rows] == [
        ("SVOL", 102, Decimal("0"), "0", Decimal("0"), True, True),
        ("SVXY", 101, Decimal("2"), "2.00", Decimal("0.25"), False, True),
    ]
    result = measure(
        [
            FinancingPosition(
                symbol=row[0],
                position_id=row[1],
                initial_investment=row[2],
                opened_at=row[3],
                closed_at=row[4],
                total_fees=row[5],
                total_external_fees=Decimal(row[6]),
                trade_fees=row[7],
                external_fee_missing=row[8],
                trade_fee_missing=row[9],
            )
            for row in rows
        ]
    )
    products = cast(list[dict[str, object]], result["products"])
    assert products[0]["external_fee_reconciliation"] == "unknown"
    assert products[1]["external_fee_reconciliation"] == "unknown"
