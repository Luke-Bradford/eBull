"""#3611: a ranking-pot exit records its arrival quote and close-arm what-if before the close, like an engine close.

``manage_owned_position`` used to hand the exit-evidence hook to the explicit-close and age-out closes only, so the
pot's ``rerank_exit`` (the book's main exit) went to the broker with no cost evidence.
"""

from __future__ import annotations

from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from typing import Any

import psycopg
import pytest

from app.providers.market_data import Quote
from app.services.execution_tca import exit_evidence
from app.services.strategy_position_manager import manage_owned_position
from tests.test_ranking_pot_exits_db import (
    _POSITION_ID,
    _opened,
    _operations,
    _portfolio,
    _position,
    _rerank_exit,
)

pytestmark = pytest.mark.usefixtures("assume_trial_powered", "marked_daily_loss_neutral")

Conn = psycopg.Connection[Any]


def _manage_with_evidence(conn: Conn, broker: Any, trade_id: int, at: datetime) -> tuple[str, str, list[int]]:
    conn.execute("UPDATE quotes SET quoted_at = %s WHERE instrument_id = 2842", (at,))
    conn.commit()
    fetched: list[int] = []

    def arrival(instrument_id: int) -> Quote | None:
        fetched.append(instrument_id)
        return Quote(instrument_id, at - timedelta(seconds=1), Decimal("100.9"), Decimal("101.1"), None)

    result = manage_owned_position(
        conn,
        broker=broker,
        strategy_trade_id=trade_id,
        broker_position_id=_POSITION_ID,
        now=at,
        exit_evidence=exit_evidence(conn, broker=broker, arrival_quote=arrival, clock=lambda: at),
    )
    return result.state, result.reason_code, fetched


def _evidence(conn: Conn) -> tuple[list[Any], list[Any]]:
    arrivals = conn.execute(
        "SELECT o.action, q.outcome, q.bid, q.ask FROM strategy_order_arrival_quotes q JOIN orders o USING (order_id)"
    ).fetchall()
    what_ifs = conn.execute("SELECT outcome FROM strategy_order_close_what_ifs").fetchall()
    conn.commit()
    return arrivals, what_ifs


def test_a_due_pot_exit_records_its_arrival_quote_and_close_what_if(
    ebull_test_conn: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = ebull_test_conn
    _, d, trade_id, broker = _opened(conn, monkeypatch)
    exit_session = _rerank_exit(conn, monkeypatch, d)
    due = datetime.combine(exit_session, time(15), UTC)
    _portfolio(broker, _position())

    assert _manage_with_evidence(conn, broker, trade_id, due) == ("submitted", "broker_close_accepted", [2842])

    assert _operations(conn) == [("close", "rerank_exit", "submitted", None)]
    arrivals, what_ifs = _evidence(conn)
    assert arrivals == [("EXIT", "quoted", Decimal("100.9"), Decimal("101.1"))]
    assert what_ifs == [("quoted",)]


def test_a_pot_exit_that_supersedes_a_pending_edit_records_its_evidence(
    ebull_test_conn: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = ebull_test_conn
    _, d, trade_id, broker = _opened(conn, monkeypatch)
    exit_session = _rerank_exit(conn, monkeypatch, d)
    due = datetime.combine(exit_session, time(15), UTC)

    # A removed SL is repaired one minute before the exit is due; the edit is accepted but never lands.
    _portfolio(broker, _position(stop_loss_rate=None, is_no_stop_loss=True))
    conn.execute("UPDATE quotes SET quoted_at = %s WHERE instrument_id = 2842", (due - timedelta(minutes=1),))
    conn.commit()
    assert (
        manage_owned_position(
            conn,
            broker=broker,
            strategy_trade_id=trade_id,
            broker_position_id=_POSITION_ID,
            now=due - timedelta(minutes=1),
        ).reason_code
        == "broker_edit_accepted"
    )

    # The close that supersedes it has not fetched the position yet; the evidence must still be recorded.
    assert _manage_with_evidence(conn, broker, trade_id, due) == ("submitted", "broker_close_accepted", [2842])
    arrivals, what_ifs = _evidence(conn)
    assert arrivals == [("EXIT", "quoted", Decimal("100.9"), Decimal("101.1"))]
    assert what_ifs == [("quoted",)]
