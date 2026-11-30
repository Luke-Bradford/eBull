"""#1620 A/B — does deriving periods from the retention window change any period?

Every companyfacts refresh writes the whole payload to ``financial_facts_raw``,
normalises, and the daily sweep then deletes the accessions outside the window
(``app.services.financial_facts_retention``). Skipping those accessions at ingest would
end that write-then-delete loop, but normalisation would then derive from the window
instead of the full payload. Canonical ``financial_periods`` keeps periods whose facts
have aged out, so a period the window no longer derives is not lost. A period BOTH arms
derive with DIFFERENT values is a regression: the canonical merge would overwrite the
full-history value. This script measures how many there are, for any window width.

For every universe CIK in the cached ``companyfacts.zip`` this derives periods with
``_derive_periods_from_facts`` from:

* arm A — every fact the bulk extractor yields (today's behaviour), and
* arm B — the same facts minus accessions outside the retention window.

It prints, over the population: instruments compared, periods in both arms, periods
whose rows differ (with the differing fields counted), periods only arm A derives
(split into "older than every arm-B period" and "inside arm B's span"), and periods
only arm B derives.

Usage::

    PYTHONPATH=. uv run python scripts/ab_1620_ingest_window.py [--limit N] [--show N]

Read-only: it reads the archive and the CIK map, and writes nothing.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import zipfile
from collections import Counter
from typing import Any

import psycopg

from app.config import settings
from app.services.financial_facts_retention import KEEP_10K, KEEP_10Q, accessions_outside_retention
from app.services.fundamentals import FactRow, PeriodRow, _derive_periods_from_facts
from app.services.sec_bulk_orchestrator_jobs import bulk_dir
from app.services.sec_companyfacts_ingest import (
    _cik_from_filename,
    _load_cik_to_instrument,
    extract_facts_from_companyfacts_payload,
)
from scripts._dev_guard import assert_dev_environment

PeriodKey = tuple[str, int, int | None]

# Fields that record where a value came from, not the value itself.
_PROVENANCE_FIELDS = frozenset({"source_ref", "leaves", "filed_date", "form_type", "dps_leaves"})


def _derive(rows: list[FactRow]) -> dict[PeriodKey, PeriodRow]:
    return {(p.period_type, p.fiscal_year, p.fiscal_quarter): p for p in _derive_periods_from_facts(rows)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="stop after N universe CIKs (0 = all)")
    ap.add_argument("--show", type=int, default=10, help="print up to N differing periods")
    ap.add_argument("--keep-10k", type=int, default=KEEP_10K, help="annual accessions in arm B's window")
    ap.add_argument("--keep-10q", type=int, default=KEEP_10Q, help="quarterly accessions in arm B's window")
    args = ap.parse_args()
    print(f"window: keep_10k={args.keep_10k} keep_10q={args.keep_10q}")

    assert_dev_environment()
    with psycopg.connect(settings.database_url) as conn:
        conn.execute("SET statement_timeout = '60s'")
        cik_map = _load_cik_to_instrument(conn)

    logging.disable(logging.WARNING)  # the derivation logs per-period collisions; the counts are the output
    stats: Counter[str] = Counter()
    field_diffs: Counter[str] = Counter()
    instruments_with_value_diff: set[str] = set()
    shown = 0
    archive = bulk_dir() / "companyfacts.zip"
    print(f"archive={archive}")
    with zipfile.ZipFile(archive) as zf:
        for name in zf.namelist():
            cik = _cik_from_filename(name)
            if cik is None or cik not in cik_map:
                continue
            if args.limit and stats["ciks"] >= args.limit:
                break
            stats["ciks"] += 1
            with zf.open(name) as fh:
                payload: dict[str, Any] = json.load(fh)
            facts = extract_facts_from_companyfacts_payload(payload)
            evicted = accessions_outside_retention(
                ((f.accession_number, f.form_type, f.filed_date) for f in facts),
                keep_10k=args.keep_10k,
                keep_10q=args.keep_10q,
            )
            rows = [
                FactRow(
                    concept=f.concept,
                    unit=f.unit,
                    period_start=f.period_start,
                    period_end=f.period_end,
                    val=f.val,
                    frame=f.frame,
                    form_type=f.form_type,
                    fiscal_year=f.fiscal_year,
                    fiscal_period=f.fiscal_period,
                    accession_number=f.accession_number,
                    filed_date=f.filed_date,
                )
                for f in facts
                if f.fiscal_year is not None and f.fiscal_period is not None
            ]
            window = [r for r in rows if r.accession_number not in evicted]
            stats["facts_all"] += len(rows)
            stats["facts_window"] += len(window)
            if not rows:
                continue
            stats["instruments_with_facts"] += 1
            arm_a, arm_b = _derive(rows), _derive(window)
            oldest_b = min((p.period_end_date for p in arm_b.values()), default=None)
            oldest_fy_b: dict[str, int] = {}
            for ptype, fy, _ in arm_b:
                oldest_fy_b[ptype] = min(oldest_fy_b.get(ptype, fy), fy)
            for key, a in arm_a.items():
                b = arm_b.get(key)
                if b is None:
                    if oldest_b is None or a.period_end_date < oldest_b:
                        stats["a_only_aged_out"] += 1
                    else:
                        stats["a_only_inside_window_span"] += 1
                    continue
                stats["both"] += 1
                if a == b:
                    continue
                stats["both_differ"] += 1
                differing = [f.name for f in dataclasses.fields(PeriodRow) if getattr(a, f.name) != getattr(b, f.name)]
                field_diffs.update(differing)
                if set(differing) <= _PROVENANCE_FIELDS:
                    stats["both_differ_provenance_only"] += 1
                    continue
                stats["both_differ_value"] += 1
                # "Edge" = arm B's oldest fiscal year for this period type, where the window's
                # first accession lacks the older filing the derivation reads.
                if key[1] == oldest_fy_b[key[0]]:
                    stats["both_differ_value_oldest_fy"] += 1
                instruments_with_value_diff.add(cik)
                if shown < args.show:
                    shown += 1
                    detail = {n: (str(getattr(a, n)), str(getattr(b, n))) for n in differing[:6]}
                    print(f"DIFF cik={cik} {key} {detail}")
            stats["b_only"] += sum(1 for key in arm_b if key not in arm_a)

    for k in (
        "ciks",
        "instruments_with_facts",
        "facts_all",
        "facts_window",
        "both",
        "both_differ",
        "both_differ_provenance_only",
        "both_differ_value",
        "both_differ_value_oldest_fy",
        "a_only_aged_out",
        "a_only_inside_window_span",
        "b_only",
    ):
        print(f"{k:28s} {stats[k]:,}")
    print(f"{'instruments_with_value_diff':28s} {len(instruments_with_value_diff):,}")
    print("differing fields:", dict(field_diffs.most_common()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
