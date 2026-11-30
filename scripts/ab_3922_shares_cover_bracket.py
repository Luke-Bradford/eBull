"""Full-population A/B for the #3922 cover-bracket share-count check (read-only).

For every instrument with facts, derive period rows from its stored ``financial_facts_raw`` twice, with the same
fact read and filter ``normalize_financial_periods`` uses: once as the code stands (on), once with
``_share_counts_contradicting_cover`` returning nothing (off). Both arms use ``_derive_periods_from_facts`` without
the #3947 DPS gate, which changes ``dps_declared`` only and reads the same rows in both arms.

**Invariants (fail):** the two arms produce the same rows, keyed ``(period_type, fiscal_year, period_end_date)``,
and no column but ``shares_outstanding`` differs.

**Reports:** instruments read; changed ``shares_outstanding`` cells by kind (to NULL, to another value) and period
type; instruments whose latest quarter row changes, with the latest quarter's count both ways for each.

    PYTHONPATH=. uv run python scripts/ab_3922_shares_cover_bracket.py
"""

from __future__ import annotations

import dataclasses
import subprocess
import sys
from collections import Counter
from datetime import UTC, datetime
from typing import Any
from unittest import mock

import psycopg

import app.services.fundamentals as fundamentals
from app.config import settings
from app.services.fundamentals import FactRow, PeriodRow, _derive_periods_from_facts

_FACTS_SQL = """
SELECT concept, unit, period_start, period_end, val, frame, form_type, fiscal_year, fiscal_period,
       accession_number, filed_date
FROM financial_facts_raw
WHERE instrument_id = %(iid)s AND fiscal_year IS NOT NULL AND fiscal_period IS NOT NULL
ORDER BY period_end, concept
"""


def key(p: PeriodRow) -> tuple[str, int, Any]:
    return p.period_type, p.fiscal_year, p.period_end_date


def main() -> int:
    head = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    print(f"#3922 A/B; {datetime.now(UTC):%Y-%m-%d %H:%MZ}; code {head}")
    fields = [f.name for f in dataclasses.fields(PeriodRow) if f.name != "shares_outstanding"]
    cells: Counter[tuple[str, str]] = Counter()
    failures: list[str] = []
    latest_changed: list[tuple[str, Any, Any, Any]] = []
    with psycopg.connect(settings.database_url) as conn:
        conn.read_only = True
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with conn.cursor() as cur:
            ids = cur.execute(
                "SELECT DISTINCT f.instrument_id, i.symbol FROM financial_facts_raw f JOIN instruments i USING"
                " (instrument_id) ORDER BY 1"
            ).fetchall()
            print(f"instruments with facts: {len(ids)}")
            for n, (iid, symbol) in enumerate(ids, 1):
                facts = [FactRow(*r) for r in cur.execute(_FACTS_SQL, {"iid": iid}).fetchall()]
                if not facts:
                    continue
                on = {key(p): p for p in _derive_periods_from_facts(facts)}
                with mock.patch.object(fundamentals, "_share_counts_contradicting_cover", lambda _facts: set()):
                    off = {key(p): p for p in _derive_periods_from_facts(facts)}
                if on.keys() != off.keys():
                    failures.append(f"{symbol}: rows differ {sorted(on.keys() ^ off.keys())}")
                    continue
                for k, p in on.items():
                    q = off[k]
                    diff = [f for f in fields if getattr(p, f) != getattr(q, f)]
                    if diff:
                        failures.append(f"{symbol} {k}: columns differ {diff}")
                    if p.shares_outstanding != q.shares_outstanding:
                        kind = "to NULL" if p.shares_outstanding is None else "to another value"
                        cells[(k[0], kind)] += 1
                quarters = [k for k in on if k[0] in ("Q1", "Q2", "Q3", "Q4")]
                if quarters:
                    lk = max(quarters, key=lambda k: k[2])
                    if on[lk].shares_outstanding != off[lk].shares_outstanding:
                        latest_changed.append((symbol, lk[2], off[lk].shares_outstanding, on[lk].shares_outstanding))
                if n % 500 == 0:
                    print(f"  ... {n}", flush=True)

    print("\nchanged shares_outstanding cells (period type, kind):")
    for k, c in sorted(cells.items()):
        print(f"   {k[0]:3} {k[1]:17} {c}")
    print(f"   total {sum(cells.values())}")
    print(f"\ninstruments whose latest quarter's count changes: {len(latest_changed)} (symbol, quarter end, off, on)")
    for row in sorted(latest_changed):
        print(f"   {row[0]:8} {row[1]} {row[2]} {row[3]}")
    print(f"\ninvariant failures: {len(failures)}")
    for f in failures[:50]:
        print(f"   {f}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
