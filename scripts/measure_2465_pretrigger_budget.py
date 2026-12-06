"""Measure #2465's bounded pre-trigger table: bytes per row and the worst case.

Run:
    PYTHONPATH=. uv run python scripts/measure_2465_pretrigger_budget.py [--rows 20000]

Creates a transaction-local temp table with the same columns and PK as
``strategy_pretrigger_state`` (sql/532, minus the instruments FK), fills it with
representative rows (three conjuncts, the shape a capital candidate would write),
reports bytes per row (heap + PK index), and rolls back.  Nothing persists.
"""

from __future__ import annotations

import argparse
import json

import psycopg

from app.config import settings
from app.services.strategies.validated_universe import load_validated_universe
from app.services.strategy_pretrigger import (
    PRETRIGGER_MAX_ROW_BYTES,
    PRETRIGGER_MAX_ROWS,
    PRETRIGGER_RETENTION_DAYS,
    ConjunctDistance,
    distances_bytes,
)

#: Capital-candidate versions a deployment could plausibly carry live at once.
ASSUMED_LIVE_VERSIONS = 8

_SAMPLE = (
    ConjunctDistance("trend_filter", 101.2345, 103.0, 1.7655, 2.0, "price"),
    ConjunctDistance("breakout_level", 0.4821, 0.5, 0.0179, 0.05, "ratio"),
    ConjunctDistance("volatility_gate", 0.0213, 0.02, -0.0013, 0.005, "ratio"),
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=20_000)
    args = parser.parse_args()
    payload = [d.as_json() for d in _SAMPLE]

    with psycopg.connect(settings.database_url) as conn:
        conn.execute("SET LOCAL statement_timeout = '60s'")
        conn.execute(
            """
            CREATE TEMP TABLE pretrigger_budget (
                strategy_version TEXT NOT NULL, instrument_id BIGINT NOT NULL, cadence TEXT NOT NULL,
                strategy_id TEXT NOT NULL, state TEXT NOT NULL, evaluated_for DATE NOT NULL,
                evaluated_at TIMESTAMPTZ NOT NULL DEFAULT now(), definition_version TEXT NOT NULL,
                distances JSONB NOT NULL DEFAULT '[]'::jsonb,
                PRIMARY KEY (strategy_version, instrument_id, cadence)
            ) ON COMMIT DROP
            """
        )
        conn.execute(
            """
            INSERT INTO pretrigger_budget
              (strategy_version, instrument_id, cadence, strategy_id, state, evaluated_for,
               definition_version, distances)
            SELECT 'strategy-set-v1+0123456789ab', g, 'completed_daily_bar', 's-candidate-example',
                   'not_near', DATE '2026-03-09', 'near-trigger-v1', %s::jsonb
            FROM generate_series(1, %s) g
            """,
            (json.dumps(payload), args.rows),
        )
        conn.execute("ANALYZE pretrigger_budget")
        total = conn.execute("SELECT pg_total_relation_size('pretrigger_budget')").fetchone()
        stored = conn.execute("SELECT max(octet_length(distances::text)) FROM pretrigger_budget").fetchone()
        assert total is not None and stored is not None
        bytes_per_row = int(total[0]) / args.rows
        # The population a scan evaluates (the §4.0 validated universe), not every tradable row.
        instruments = len(load_validated_universe(conn))
        worst_rows = ASSUMED_LIVE_VERSIONS * instruments
        print(f"rows measured             : {args.rows}")
        print(f"bytes/row (heap + PK idx) : {bytes_per_row:.1f}")
        sample_bytes = distances_bytes(_SAMPLE)
        print(f"distances text bytes      : {stored[0]} (writer cap {PRETRIGGER_MAX_ROW_BYTES}; sample {sample_bytes})")
        print(f"validated universe         : {instruments}")
        print(
            f"worst-case rows           : {worst_rows} = {ASSUMED_LIVE_VERSIONS} versions x {instruments} x 1 cadence"
        )
        print(f"worst-case table size     : {worst_rows * bytes_per_row / 1e6:.1f} MB")
        print(f"row budget                : {PRETRIGGER_MAX_ROWS} (retention {PRETRIGGER_RETENTION_DAYS} days)")
        print(f"within row budget         : {worst_rows <= PRETRIGGER_MAX_ROWS}")
        conn.rollback()


if __name__ == "__main__":
    main()
