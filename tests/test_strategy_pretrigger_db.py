"""#2465 — latest-state upsert, byte/row budget, retention and aggregate reads (db tier)."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime

import psycopg
import pytest

from app.services import strategy_pretrigger as pt
from app.services.strategy_manifest import STRATEGY_MANIFEST

S1 = "s1-time-series-momentum"
CAD = "completed_daily_bar"
NOW = datetime(2026, 3, 10, 12, 0, tzinfo=UTC)
MANIFEST = {S1: replace(STRATEGY_MANIFEST[S1], purpose="capital_candidate", retired_reason=None)}


def _instrument(conn: psycopg.Connection[tuple], instrument_id: int) -> None:
    conn.execute(
        """
        INSERT INTO instruments (
            instrument_id, symbol, company_name, exchange, currency, sector,
            is_tradable, instrument_type_id, first_seen_at, last_seen_at
        ) VALUES (%s, %s, 'T', '4', 'USD', '8', TRUE, 5, NOW(), NOW())
        """,
        (instrument_id, f"PT{instrument_id}"),
    )
    conn.commit()


def _dist(distance: float) -> tuple[pt.ConjunctDistance, ...]:
    return (pt.ConjunctDistance("trend", 1.0, 2.0, distance, 1.0, "%"),)


def _row(instrument_id: int, bar: date, state: pt.PreTriggerState = "near", version: str = "v1") -> pt.PreTriggerRow:
    return pt.PreTriggerRow(S1, version, instrument_id, CAD, state, bar, _dist(5.0 if state == "not_near" else 0.5))


def _count(conn: psycopg.Connection[tuple]) -> int:
    return conn.execute("SELECT count(*) FROM strategy_pretrigger_state").fetchone()[0]  # type: ignore[index]


def test_upsert_is_idempotent_one_row_per_key(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    _instrument(ebull_test_conn, 2_465_001)
    for day in range(2, 8):  # six evaluations of the same key
        pt.upsert_pretrigger_state(
            ebull_test_conn, [_row(2_465_001, date(2026, 3, day))], evaluated_at=NOW, manifest=MANIFEST
        )
    assert _count(ebull_test_conn) == 1
    assert ebull_test_conn.execute("SELECT evaluated_for FROM strategy_pretrigger_state").fetchone() == (
        date(2026, 3, 7),
    )


def test_older_bar_does_not_overwrite_newer(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    _instrument(ebull_test_conn, 2_465_002)
    pt.upsert_pretrigger_state(
        ebull_test_conn, [_row(2_465_002, date(2026, 3, 9), "fired")], evaluated_at=NOW, manifest=MANIFEST
    )
    written = pt.upsert_pretrigger_state(
        ebull_test_conn, [_row(2_465_002, date(2026, 3, 6), "not_near")], evaluated_at=NOW, manifest=MANIFEST
    )
    assert written == 0
    assert ebull_test_conn.execute("SELECT state FROM strategy_pretrigger_state").fetchone() == ("fired",)


def test_row_budget_rolls_the_batch_back(
    ebull_test_conn: psycopg.Connection[tuple], monkeypatch: pytest.MonkeyPatch
) -> None:
    for i in (1, 2, 3):
        _instrument(ebull_test_conn, 2_465_010 + i)
    monkeypatch.setattr(pt, "PRETRIGGER_MAX_ROWS", 2)
    with pytest.raises(pt.PreTriggerRefused, match="rows"):
        pt.upsert_pretrigger_state(
            ebull_test_conn,
            [_row(2_465_010 + i, date(2026, 3, 9)) for i in (1, 2, 3)],
            evaluated_at=NOW,
            manifest=MANIFEST,
        )
    assert _count(ebull_test_conn) == 0


def test_table_check_caps_distance_bytes(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    _instrument(ebull_test_conn, 2_465_020)
    with pytest.raises(psycopg.errors.CheckViolation):
        ebull_test_conn.execute(
            """
            INSERT INTO strategy_pretrigger_state
              (strategy_version, instrument_id, cadence, strategy_id, state, evaluated_for,
               definition_version, distances)
            VALUES ('v', 2465020, %s, %s, 'near', '2026-03-09', 'd', to_jsonb(%s::text[]))
            """,
            (CAD, S1, ["x" * 200] * 6),
        )


def test_prune_removes_only_expired(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    _instrument(ebull_test_conn, 2_465_030)
    _instrument(ebull_test_conn, 2_465_031)
    pt.upsert_pretrigger_state(
        ebull_test_conn,
        [_row(2_465_030, date(2026, 2, 1)), _row(2_465_031, date(2026, 3, 9))],
        evaluated_at=NOW,
        manifest=MANIFEST,
    )
    assert pt.prune_pretrigger_state(ebull_test_conn, today=date(2026, 3, 10)) == 1
    assert ebull_test_conn.execute("SELECT instrument_id FROM strategy_pretrigger_state").fetchall() == [(2_465_031,)]


def test_summary_returns_counts_and_next_evaluation_without_rows(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    for i in (1, 2, 3):
        _instrument(ebull_test_conn, 2_465_040 + i)
    pt.upsert_pretrigger_state(
        ebull_test_conn,
        [
            _row(2_465_041, date(2026, 3, 9), "near"),
            _row(2_465_042, date(2026, 3, 9), "near"),
            _row(2_465_043, date(2026, 3, 9), "not_near"),
        ],
        evaluated_at=NOW,
        manifest=MANIFEST,
    )
    (summary,) = pt.read_pretrigger_summary(ebull_test_conn, now=NOW)
    assert summary.cadence == CAD
    assert dict(summary.counts) == {"fired": 0, "near": 2, "not_evaluable": 0, "not_near": 1}
    assert summary.total == 3
    assert summary.next_evaluation_at == datetime(2026, 3, 11, 6, 45, tzinfo=UTC)
    assert not hasattr(summary, "rows")


def test_drilldown_is_separate_and_limited(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    for i in range(1, 6):
        _instrument(ebull_test_conn, 2_465_050 + i)
    pt.upsert_pretrigger_state(
        ebull_test_conn,
        [_row(2_465_050 + i, date(2026, 3, 9), "near" if i == 3 else "not_near") for i in range(1, 6)],
        evaluated_at=NOW,
        manifest=MANIFEST,
    )
    rows = pt.read_pretrigger_drilldown(ebull_test_conn, strategy_id=S1, cadence=CAD, limit=2)
    assert len(rows) == 2 and rows[0]["instrument_id"] == 2_465_053  # near first
    assert len(pt.read_pretrigger_drilldown(ebull_test_conn, strategy_id=S1, cadence=CAD, limit=10_000)) == 5
