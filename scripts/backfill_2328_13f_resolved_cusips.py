"""#2328 backfill — recover 13F holdings dropped at ingest whose CUSIP has since resolved.

The extid sweep rewashes one filing per CUSIP; this walks every ``partial`` 13F accession
inside retention and re-applies, from the stored infotable body, only the holdings a
now-resolved CUSIP points at. See ``app/services/thirteen_f_cusip_backfill.py``.

Run it after the CUSIP mappings it recovers have landed (the extid / OpenFIGI sweeps have
drained); a CUSIP still unmapped is simply not recovered, and a later re-run picks it up.

Usage::

    PYTHONPATH=. uv run python -m scripts.backfill_2328_13f_resolved_cusips --plan [--limit N]
    PYTHONPATH=. uv run python -m scripts.backfill_2328_13f_resolved_cusips --apply [--start-after ACC]

``--plan`` runs the real writer inside ONE transaction and rolls it back, printing what
would land. ``--apply`` commits per accession; if it stops, re-run with the printed
``--start-after``. No SEC fetch; every write is an upsert, so a re-run is safe.

``--statement-timeout`` (default 60s) caps each statement; a hit ends the walk with
``STOPPED`` and the resume point instead of letting the run grind on.

A failed accession (a held lock, a bad body) is listed as ``retry failed: --accessions
...``; ``--start-after`` has moved past it, so retry it with that line.

Exits 1 if any accession failed or the walk stopped early.
"""

from __future__ import annotations

import argparse
import sys
import time
from typing import Any

import psycopg

from app.config import settings
from app.services.thirteen_f_cusip_backfill import backfill_resolved_cusip_holdings


def _quarters(conn: psycopg.Connection[Any], symbol: str) -> dict[str, int]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT h.period_of_report::text, count(*)
              FROM institutional_holdings h
              JOIN instruments i USING (instrument_id)
             WHERE i.symbol = %s
             GROUP BY 1 ORDER BY 1 DESC
            """,
            (symbol,),
        )
        return {str(p): int(n) for p, n in cur.fetchall()}


def main() -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan", action="store_true")
    mode.add_argument("--apply", action="store_true")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--start-after")
    parser.add_argument("--accessions", help="comma-separated: retry exactly these (the printed failures)")
    parser.add_argument("--statement-timeout", default="60s", help="per-statement cap; a hit stops the walk")
    parser.add_argument("--symbols", default="GOOGL,GOOG,XOM,TSLA,KO", help="instruments to show by quarter")
    args = parser.parse_args()
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]

    with psycopg.connect(settings.database_url) as conn:
        # Open the transaction first: conn.transaction() on an idle connection commits.
        # An accession whose lock a live ingest holds fails fast and is listed, so the walk
        # never queues behind the scheduler; retry it with the printed --accessions.
        conn.execute("SET lock_timeout = '10s'")
        # A statement past this ends the walk cleanly with a resume point (report.stopped).
        conn.execute("SELECT set_config('statement_timeout', %s, false)", (args.statement_timeout,))
        before = {s: _quarters(conn, s) for s in symbols}
        started = time.monotonic()
        listed = [a.strip() for a in args.accessions.split(",") if a.strip()] if args.accessions else None
        report = backfill_resolved_cusip_holdings(
            conn, limit=args.limit, start_after=args.start_after, commit=args.apply, accessions=listed
        )
        elapsed = time.monotonic() - started
        after = {s: _quarters(conn, s) for s in symbols}
        top = report.rows_by_instrument.most_common(20)
        names: dict[int, str] = {}
        if top:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT instrument_id, symbol FROM instruments WHERE instrument_id = ANY(%s)",
                    ([iid for iid, _ in top],),
                )
                names = {int(i): str(s) for i, s in cur.fetchall()}
        if args.plan:
            conn.rollback()
        else:
            conn.commit()

    print(f"mode={'plan (rolled back)' if args.plan else 'apply'} elapsed={elapsed:.1f}s")
    print(f"accessions_seen={report.accessions_seen} written={report.written} failed={report.failed}")
    print(f"outcomes={dict(report.outcomes)}")
    print(f"instruments_recovered={len(report.rows_by_instrument)} rows={sum(report.rows_by_instrument.values())}")
    for iid, n in top:
        print(f"  {names.get(iid, iid)}: +{n}")
    for s in symbols:
        print(f"{s} holdings by quarter (before -> after):")
        for period in sorted(set(before[s]) | set(after[s]), reverse=True):
            print(f"  {period}: {before[s].get(period, 0)} -> {after[s].get(period, 0)}")
    if report.stopped:
        print(f"STOPPED: {report.stopped}")
    if report.failed_accessions:
        # These sit behind the resume point, so --start-after never reaches them again.
        print(f"retry failed: --accessions {','.join(report.failed_accessions)}")
    if report.last_accession is not None:
        print(f"resume: --start-after {report.last_accession}")
    return 1 if report.failed or report.stopped else 0


if __name__ == "__main__":
    sys.exit(main())
