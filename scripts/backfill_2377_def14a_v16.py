"""Re-queue one small, parsed-only DEF 14A parser-version cohort (#2377).

The source-wide ``sec_rebuild`` job is deliberately not used: it would also
reset terminal tombstones. This script changes only parsed ``sec_def14a`` rows
whose parser version is older than the shipped DEF 14A parser. Run it until the
remaining count reaches zero, waiting for the normal manifest worker to drain
each batch between runs.

Usage:
    PYTHONPATH=. uv run python -m scripts.backfill_2377_def14a_v16
    PYTHONPATH=. uv run python -m scripts.backfill_2377_def14a_v16 --apply --batch-size 25
"""

from __future__ import annotations

import argparse
from typing import Any

import psycopg

from app.config import settings
from app.services.def14a_ingest import PARSER_VERSION_DEF14A

# Do not replace ``IS DISTINCT FROM`` with ``<``: the approved cohort is every
# parsed row not exactly at the shipped version, including NULL or an unexpected newer value.
_COHORT_SQL = """
    SELECT accession_number
      FROM sec_filing_manifest
     WHERE source = 'sec_def14a'
       AND ingest_status = 'parsed'
       AND parser_version IS DISTINCT FROM %s
     ORDER BY accession_number
     LIMIT %s
     FOR UPDATE SKIP LOCKED
"""
_REMAINING_COUNT_SQL = """
    SELECT count(*)
      FROM sec_filing_manifest
     WHERE source = 'sec_def14a'
       AND ingest_status = 'parsed'
       AND parser_version IS DISTINCT FROM %s
"""
_RESET_SQL = """
    UPDATE sec_filing_manifest
       SET ingest_status = 'pending', next_retry_at = NULL, error = NULL
     WHERE accession_number = %s
       AND source = 'sec_def14a'
       AND ingest_status = 'parsed'
       AND parser_version IS DISTINCT FROM %s
"""


def _cohort(conn: psycopg.Connection[Any], *, limit: int) -> list[str]:
    """Lock one deterministic batch of parsed rows needing the current parser."""
    rows = conn.execute(_COHORT_SQL, (PARSER_VERSION_DEF14A, limit)).fetchall()
    return [str(row[0]) for row in rows]


def _remaining_count(conn: psycopg.Connection[Any]) -> int:
    row = conn.execute(_REMAINING_COUNT_SQL, (PARSER_VERSION_DEF14A,)).fetchone()
    if row is None:
        raise RuntimeError("parsed DEF 14A cohort count query returned no row")
    return int(row[0])


def _reset(conn: psycopg.Connection[Any], accessions: list[str]) -> int:
    """Re-queue exactly the locked accession cohort, preserving tombstones."""
    reset = 0
    for accession in accessions:
        result = conn.execute(_RESET_SQL, (accession, PARSER_VERSION_DEF14A))
        reset += result.rowcount
    return reset


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="write the selected batch; default is a dry run")
    parser.add_argument("--batch-size", type=int, default=25, help="accessions to re-queue (default: 25)")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")

    with psycopg.connect(settings.database_url) as conn:
        before = _remaining_count(conn)
        cohort = _cohort(conn, limit=args.batch_size)
        if not args.apply:
            print(f"parsed rows below {PARSER_VERSION_DEF14A}: {before}")
            print(f"would re-queue: {len(cohort)}")
            print("dry run — nothing written (pass --apply)")
            conn.rollback()
            return 0

        reset = _reset(conn, cohort)
        conn.commit()
        after = _remaining_count(conn)
        print(f"parsed rows below {PARSER_VERSION_DEF14A} before batch: {before}")
        print(f"parsed rows below {PARSER_VERSION_DEF14A} after batch: {after}")
        print(f"re-queued: {reset}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
