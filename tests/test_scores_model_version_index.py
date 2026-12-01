"""Migration 519 — ``idx_scores_model_version_scored_at`` serves the latest-run MAX.

#3427. ``SELECT MAX(scored_at) FROM scores WHERE model_version = %(mv)s`` runs on
every ``GET /rankings``, ``GET /rankings/coverage`` and ``GET /rankings/verdict/{id}``.
No index led with ``model_version``, so it was a parallel seq scan over the whole table.

As in ``test_def14a_holdings_accession_index.py``, the plan test sets
``enable_seqscan = off`` so the planner falls back to a seq scan only when no
index is usable; at fixture row counts a seq scan would otherwise always win. The
structural test pins the column order, which the plan test cannot: an index
that merely contains ``model_version`` can still be named in a full-index scan.
"""

from __future__ import annotations

from pathlib import Path

import psycopg

from app.db.migrations import _split_autocommit_statements, _wants_autocommit
from tests.fixtures.ebull_test_db import ebull_test_conn as ebull_test_conn  # noqa: F401

_INDEX = "idx_scores_model_version_scored_at"
_MIGRATION = Path(__file__).resolve().parents[1] / "sql" / "519_scores_model_version_scored_at_idx.sql"


def test_index_leads_with_model_version_then_scored_at_desc(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    with ebull_test_conn.cursor() as cur:
        cur.execute(
            """
            SELECT pg_get_indexdef(ix.indexrelid), ix.indisvalid
            FROM pg_index ix
            WHERE ix.indexrelid = to_regclass(%s) AND ix.indrelid = 'scores'::regclass
            """,
            (_INDEX,),
        )
        row = cur.fetchone()
    ebull_test_conn.commit()
    assert row is not None, f"{_INDEX} missing on scores"
    indexdef, valid = row
    assert "(model_version, scored_at DESC)" in indexdef, indexdef
    assert " WHERE " not in indexdef, f"{_INDEX} must not be partial: {indexdef}"
    assert valid, f"{_INDEX} is INVALID (interrupted concurrent build?)"


def test_latest_run_max_uses_the_index(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    # An explicit transaction scopes SET LOCAL whatever the fixture's autocommit
    # state; force_rollback discards the setting afterwards.
    with ebull_test_conn.transaction(force_rollback=True), ebull_test_conn.cursor() as cur:
        cur.execute("SET LOCAL enable_seqscan = off")
        cur.execute("SHOW enable_seqscan")
        assert cur.fetchone() == ("off",)
        cur.execute("EXPLAIN SELECT MAX(scored_at) FROM scores WHERE model_version = 'v1.5-balanced'")
        plan = "\n".join(r[0] for r in cur.fetchall())
    assert _INDEX in plan, f"latest-run MAX cannot use {_INDEX}; planner chose:\n{plan}"
    conds = [line.strip() for line in plan.splitlines() if line.strip().startswith("Index Cond:")]
    assert any("model_version" in cond for cond in conds), plan


def test_migration_is_autocommit_and_replays_cleanly(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    sql_text = _MIGRATION.read_text(encoding="utf-8")
    # CREATE INDEX CONCURRENTLY cannot run inside a transaction block.
    assert _wants_autocommit(sql_text)
    ebull_test_conn.rollback()
    ebull_test_conn.autocommit = True
    try:
        for stmt in _split_autocommit_statements(sql_text):
            ebull_test_conn.execute(stmt)  # type: ignore[arg-type]
        row = ebull_test_conn.execute(
            "SELECT ix.indisvalid FROM pg_index ix "
            "WHERE ix.indexrelid = to_regclass(%s) AND ix.indrelid = 'scores'::regclass",
            (_INDEX,),
        ).fetchone()
    finally:
        ebull_test_conn.autocommit = False
    assert row == (True,)
