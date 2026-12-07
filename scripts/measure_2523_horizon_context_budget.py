#!/usr/bin/env python3
"""Measure the storage/query budget of strategy_decision_horizon_contexts (#2523).

Runs entirely inside one transaction that is ROLLED BACK: it writes ``--rows``
synthetic parent decision contexts plus their 1:1 horizon rows against real
instrument IDs, then reports rows, heap/index bytes per row, WAL generated and
the decision-time lookup plan.  Nothing is left behind.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import psycopg

from app.config import settings
from app.services.strategy_horizon_context import HORIZON_MEASURE_COLUMNS

_TABLE = "strategy_decision_horizon_contexts"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=20000)
    args = parser.parse_args()
    with psycopg.connect(settings.database_url) as conn:
        try:
            conn.execute("SET statement_timeout = '240s'")
            # Transactional DDL: applies the table if the dev DB has not migrated yet; rolled back below.
            migration: Any = (
                Path(__file__).parent.parent / "sql" / "540_strategy_decision_horizon_context.sql"
            ).read_text()
            conn.execute(migration)
            lsn0 = conn.execute("SELECT pg_current_wal_insert_lsn()").fetchone()
            assert lsn0 is not None
            parent_wal_start = lsn0[0]
            conn.execute(
                """
                INSERT INTO strategy_decision_contexts (
                    strategy_id, strategy_version, instrument_id, decision_at,
                    candidate_verdict, refusal_reason, context_version)
                SELECT 'budget-2523', 'v1', i.instrument_id,
                       now() - (g.n || ' minutes')::interval,
                       'refused', 'missing:budget', 'budget'
                  FROM (SELECT instrument_id FROM instruments ORDER BY instrument_id LIMIT 2000) i
                  CROSS JOIN generate_series(1, ceil(%(rows)s / 2000.0)::int) AS g(n)
                 LIMIT %(rows)s
                """,
                {"rows": args.rows},
            )
            parent_lsn = conn.execute("SELECT pg_current_wal_insert_lsn() - %s::pg_lsn", (parent_wal_start,)).fetchone()
            mid = conn.execute("SELECT pg_current_wal_insert_lsn()").fetchone()
            assert mid is not None and parent_lsn is not None
            measures = ", ".join("0.5" for _ in HORIZON_MEASURE_COLUMNS)
            cols = ", ".join(HORIZON_MEASURE_COLUMNS)
            insert_sql: Any = f"""
                INSERT INTO {_TABLE} (
                    context_id, horizon_context_version, regime_version, cohort_version,
                    source_version, mechanism_classifier_version, knowledge_session,
                    minimum_coverage, minimum_sector_members, provider_industry_id,
                    verdict, mechanism, mechanism_reason, intraday_state, {cols})
                SELECT context_id, 'horizon-context-v1:0123456789abcdef',
                       'completed-session-regime-v1:0123456789abcdef', 'liquid-us-common-v1',
                       'quarantine-joinable-v1', 'shock-mechanism-v2+0123456789ab',
                       current_date - 1, 0.80, 5, 10, 'usable', 'unknown', 'fixture',
                       'not_consumed', {measures}
                  FROM strategy_decision_contexts WHERE strategy_id = 'budget-2523'
                """
            conn.execute(insert_sql)
            wal = conn.execute("SELECT pg_current_wal_insert_lsn() - %s::pg_lsn", (mid[0],)).fetchone()
            conn.execute(f"ANALYZE {_TABLE}")
            size = conn.execute(
                f"""
                SELECT count(*), pg_relation_size('{_TABLE}'), pg_indexes_size('{_TABLE}'),
                       pg_total_relation_size('{_TABLE}')
                  FROM {_TABLE}
                """
            ).fetchone()
            assert size is not None and wal is not None
            plan: list[Any] = conn.execute(
                f"""
                EXPLAIN (FORMAT JSON, ANALYZE)
                SELECT h.* FROM {_TABLE} h
                  JOIN strategy_decision_contexts c USING (context_id)
                 WHERE c.strategy_id = 'budget-2523' AND c.strategy_version = 'v1'
                   AND c.instrument_id = (SELECT min(instrument_id) FROM instruments)
                   AND c.decision_at <= now()
                 ORDER BY c.decision_at DESC LIMIT 1
                """
            ).fetchone()[0]  # type: ignore[index]
            plan_text = json.dumps(plan)
            rows, heap, idx, total = size
            print(
                json.dumps(
                    {
                        "rows": rows,
                        "heap_bytes": heap,
                        "index_bytes": idx,
                        "total_bytes": total,
                        "bytes_per_row_total": round(total / rows, 1),
                        "horizon_row_wal_bytes": int(wal[0]),
                        "horizon_row_wal_bytes_per_row": round(float(wal[0]) / rows, 1),
                        "parent_row_wal_bytes": int(parent_lsn[0]),
                        "lookup_uses_index_scan": "Index" in plan_text and "Seq Scan" not in plan_text,
                        "lookup_execution_ms": plan[0]["Execution Time"],
                    },
                    indent=2,
                )
            )
        finally:
            # Never persist the synthetic sample, even when a statement fails.
            conn.rollback()


if __name__ == "__main__":
    main()
