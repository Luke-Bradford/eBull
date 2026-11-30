"""#3937 corpus rung: as-of-less DEF 14A observations dated to the filing date.

An as-of-less proxy (no parsed Item 403 "as of" date) used to take
``period_end = now().date()``, re-dated on every rewash. The fix falls back to
``filing_events.filing_date``. This script measures and repairs the cohort on
the dev DB:

    PYTHONPATH=. uv run python scripts/ab_3937_def14a_period_end.py census --out before.json
    PYTHONPATH=. uv run python scripts/ab_3937_def14a_period_end.py apply
    PYTHONPATH=. uv run python scripts/ab_3937_def14a_period_end.py census --out after.json
    PYTHONPATH=. uv run python scripts/ab_3937_def14a_period_end.py compare before.json after.json

``apply`` replays each as-of-less accession's stored typed holders
(``def14a_beneficial_holdings``) through the same two writers the live ingest
and the rewash call, per instrument, one transaction per accession. It does not
re-parse or fetch: a fetch-backed rewash only takes rows with a stale
parser_version, and these are current.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from decimal import Decimal
from typing import Any

import psycopg

from app.config import settings
from app.providers.implementations.sec_def14a import Def14ABeneficialHolder
from app.services.def14a_ingest import (
    _record_def14a_observations_for_filing,
    _record_esop_observations_for_filing,
)
from app.services.ownership_observations import refresh_def14a_current, refresh_esop_current

_COHORT_SQL = """
SELECT accession_number FROM def14a_beneficial_holdings
WHERE instrument_id IS NOT NULL
GROUP BY accession_number
HAVING bool_and(as_of_date IS NULL)
ORDER BY accession_number
"""


def _census(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(_COHORT_SQL)
        cohort = [r[0] for r in cur.fetchall()]
        accessions: dict[str, Any] = {}
        for table in ("ownership_def14a_observations", "ownership_esop_observations"):
            name_col = "holder_name" if table == "ownership_def14a_observations" else "plan_name"
            cur.execute(
                f"""
                SELECT o.source_document_id, o.instrument_id, o.{name_col}, o.shares, o.percent_of_class,
                       o.period_end, fe.filing_date
                FROM {table} o
                LEFT JOIN LATERAL (
                    SELECT MIN(filing_date) AS filing_date FROM filing_events
                    WHERE provider = 'sec' AND provider_filing_id = o.source_document_id
                ) fe ON TRUE
                WHERE o.source = 'def14a' AND o.known_to IS NULL
                  AND o.source_document_id = ANY(%s)
                ORDER BY 1, 2, 3
                """,
                (cohort,),
            )
            for acc, iid, name, shares, pct, period_end, filing_date in cur.fetchall():
                entry = accessions.setdefault(acc, {"filing_date": str(filing_date), "rows": []})
                entry["rows"].append(
                    [table, iid, name, str(shares), str(pct), str(period_end)],
                )
    late = {
        acc: sum(1 for r in e["rows"] if e["filing_date"] != "None" and r[5] > e["filing_date"])
        for acc, e in accessions.items()
    }
    return {
        "cohort_accessions": len(cohort),
        "accessions_with_live_observations": len(accessions),
        "accessions_without_filing_event": sum(1 for e in accessions.values() if e["filing_date"] == "None"),
        "late_rows": sum(late.values()),
        "late_accessions": sum(1 for n in late.values() if n),
        "accessions": accessions,
    }


def _apply(conn: psycopg.Connection[Any]) -> dict[str, int]:
    with conn.cursor() as cur:
        cur.execute(_COHORT_SQL)
        cohort = [r[0] for r in cur.fetchall()]
    done = failed = 0
    for acc in cohort:
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT instrument_id, holder_name, holder_role, shares, percent_of_class
                        FROM def14a_beneficial_holdings
                        WHERE accession_number = %s AND instrument_id IS NOT NULL
                        ORDER BY instrument_id, holding_id
                        """,
                        (acc,),
                    )
                    by_iid: dict[int, list[Def14ABeneficialHolder]] = defaultdict(list)
                    for iid, name, role, shares, pct in cur.fetchall():
                        by_iid[int(iid)].append(
                            Def14ABeneficialHolder(
                                holder_name=name,
                                holder_role=role,
                                shares=Decimal(shares) if shares is not None else None,
                                percent_of_class=Decimal(pct) if pct is not None else None,
                            )
                        )
                for iid, holders in by_iid.items():
                    _record_def14a_observations_for_filing(
                        conn, instrument_id=iid, accession_number=acc, as_of_date=None, holders=holders
                    )
                    refresh_def14a_current(conn, instrument_id=iid)
                    if _record_esop_observations_for_filing(
                        conn, instrument_id=iid, accession_number=acc, as_of_date=None, holders=holders
                    ):
                        refresh_esop_current(conn, instrument_id=iid)
            done += 1
        except Exception as exc:  # noqa: BLE001 — report and continue per accession
            failed += 1
            print(f"FAILED {acc}: {exc}", file=sys.stderr)
    return {"cohort": len(cohort), "applied": done, "failed": failed}


def _compare(before_path: str, after_path: str) -> dict[str, Any]:
    with open(before_path) as f:
        before = json.load(f)
    with open(after_path) as f:
        after = json.load(f)
    content_changed: list[str] = []
    still_late: list[str] = []
    not_filing_date: list[str] = []
    for acc, b in before["accessions"].items():
        a = after["accessions"].get(acc)
        if a is None:
            content_changed.append(acc)
            continue
        # Identity minus period_end: holders, shares and percent must come back unchanged.
        if sorted(r[:5] for r in b["rows"]) != sorted(r[:5] for r in a["rows"]):
            content_changed.append(acc)
        fd = a["filing_date"]
        if fd != "None":
            if any(r[5] > fd for r in a["rows"]):
                still_late.append(acc)
            if any(r[5] != fd for r in a["rows"]):
                not_filing_date.append(acc)
    return {
        "before": {k: v for k, v in before.items() if k != "accessions"},
        "after": {k: v for k, v in after.items() if k != "accessions"},
        "content_changed": content_changed,
        "still_late": still_late,
        "period_end_not_filing_date": not_filing_date,
    }


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description="#3937 as-of-less DEF 14A period_end census + repair.")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("census")
    c.add_argument("--out", required=True)
    sub.add_parser("apply")
    cmp_ = sub.add_parser("compare")
    cmp_.add_argument("before")
    cmp_.add_argument("after")
    args = p.parse_args(argv)

    if args.cmd == "compare":
        print(json.dumps(_compare(args.before, args.after), indent=2))
        return 0
    with psycopg.connect(settings.database_url, autocommit=True) as conn:
        if args.cmd == "census":
            out = _census(conn)
            with open(args.out, "w") as f:
                json.dump(out, f, indent=1, sort_keys=True)
            print(json.dumps({k: v for k, v in out.items() if k != "accessions"}, indent=2))
        else:
            print(json.dumps(_apply(conn), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
