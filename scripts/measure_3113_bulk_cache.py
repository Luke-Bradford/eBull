"""#3113 — read-only dry-run of the SEC bulk-cache eviction plan.

Prints, per file, whether it would be reclaimable and why, then the totals
(physical bytes, reclaimable, retained, and the bytes a scheduled refresh
would re-download). It never deletes anything.

    uv run python scripts/measure_3113_bulk_cache.py
    uv run python scripts/measure_3113_bulk_cache.py --dir /path/to/bulk --no-db

With the database, consumption proof comes from ``bootstrap_archive_results``.
With ``--no-db`` no archive is provable as consumed, so every archive is
retained: the honest answer when consumption cannot be checked.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import psycopg

from app.config import settings
from app.services.sec_bulk_cache_inventory import (
    ConsumptionProof,
    Disposition,
    classify_cache,
    load_consumption_proof,
)
from app.services.sec_bulk_orchestrator_jobs import bulk_dir


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--dir", type=Path, default=None, help="bulk cache directory (default: resolve_data_dir()/sec/bulk)"
    )
    parser.add_argument("--no-db", action="store_true", help="skip the consumption-proof query")
    parser.add_argument("--json", action="store_true", help="print JSON instead of a table")
    args = parser.parse_args()

    target = args.dir or bulk_dir()
    consumed: dict[str, ConsumptionProof] = {}
    if not args.no_db:
        with psycopg.connect(settings.database_url, options="-c statement_timeout=30000") as conn:
            consumed = load_consumption_proof(conn)
    plan = classify_cache(target, consumed=consumed)

    summary = {
        "dir": str(target),
        "total_bytes": plan.total_bytes,
        "reclaimable_bytes": plan.reclaimable_bytes,
        "retained_bytes": plan.retained_bytes,
        "recreated_by_refresh_bytes": plan.recreated_bytes,
        "files": len(plan.entries),
    }
    if args.json:
        rows = [
            {
                "name": e.name,
                "bytes": e.bytes,
                "kind": e.kind.value,
                "disposition": e.disposition.value,
                "reason": e.reason,
                "recreated_by": e.recreated_by,
            }
            for e in plan.entries
        ]
        print(json.dumps({"summary": summary, "entries": rows}, indent=2))
        return 0
    for e in plan.entries:
        mark = "RECLAIM" if e.disposition is Disposition.RECLAIMABLE else "keep   "
        refetch = f"  [re-fetched by {e.recreated_by}]" if e.recreated_by else ""
        print(f"{mark} {e.bytes:>14,d}  {e.name}  -- {e.reason}{refetch}")
    for key, value in summary.items():
        print(f"{key}: {value:,}" if isinstance(value, int) else f"{key}: {value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
