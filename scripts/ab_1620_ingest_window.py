"""#1620 A/B — do periods change when normalisation stops reading the whole payload back from raw?

Two comparisons, chosen with ``--arm-b``, over every universe CIK in the cached ``companyfacts.zip``:

* ``payload`` (the shipped design): arm A is what normalisation read before #1620, rebuilt
  read-only — the instrument's stored raw rows with the payload upserted over them by the
  upsert's own rule (a stored row is rewritten only when ``val`` or ``frame`` changed, so a
  row keeps a stale ``filed_date`` or fiscal label otherwise; stored rows the payload no
  longer carries stay). Arm B is ``fact_rows_from_payload(payload)``, what normalisation reads
  now. Both derive with ``_derive_periods_from_facts``. The upsert's ``val`` scale and the raw
  read's row filter and order are applied to both.
* ``window`` (the refuted design): arm A derives from the full payload, arm B from the payload
  minus the accessions outside the retention window.

It prints, over the population: periods in both arms, periods whose rows differ (with the
differing fields counted), and periods only one arm derives. In ``payload`` mode each
difference is attributed to the instrument's stored rows the payload lacks or differs from.

Usage::

    PYTHONPATH=. uv run python scripts/ab_1620_ingest_window.py [--arm-b payload|window] [--limit N] [--show N]

Read-only: it reads the archive, the CIK map and (``payload`` mode) ``financial_facts_raw``, and writes nothing.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import zipfile
from collections import Counter
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import psycopg

from app.config import settings
from app.services.financial_facts_retention import KEEP_10K, KEEP_10Q, accessions_outside_retention
from app.services.fundamentals import FactRow, PeriodRow, _derive_periods_from_facts, fact_rows_from_payload
from app.services.sec_bulk_orchestrator_jobs import bulk_dir
from app.services.sec_companyfacts_ingest import (
    _cik_from_filename,
    _load_cik_to_instrument,
    extract_facts_from_companyfacts_payload,
)
from scripts._dev_guard import assert_dev_environment

PeriodKey = tuple[str, int, int | None]
IdentityKey = tuple[object, ...]

_RAW_SQL = """
SELECT concept, unit, period_start, period_end, val, frame, form_type, fiscal_year, fiscal_period,
       accession_number, filed_date
FROM financial_facts_raw WHERE instrument_id = %s
"""

# Fields that record where a value came from, not the value itself.
_PROVENANCE_FIELDS = frozenset({"source_ref", "leaves", "filed_date", "form_type", "dps_leaves"})


def _derive(rows: list[FactRow]) -> dict[PeriodKey, PeriodRow]:
    return {(p.period_type, p.fiscal_year, p.fiscal_quarter): p for p in _derive_periods_from_facts(rows)}


def _ties_reversed(rows: list[FactRow]) -> list[FactRow]:
    """``rows`` (sorted on period_end, concept) with each run of rows tied on that key reversed."""
    out: list[FactRow] = []
    start = 0
    for i in range(1, len(rows) + 1):
        if i == len(rows) or (rows[i].period_end, rows[i].concept) != (rows[start].period_end, rows[start].concept):
            out.extend(reversed(rows[start:i]))
            start = i
    return out


def _identity(r: FactRow) -> IdentityKey:
    return (r.concept, r.unit, r.period_start or date(1, 1, 1), r.period_end, r.accession_number)


def _raw_after_upsert(stored: list[FactRow], payload: list[FactRow], stats: Counter[str]) -> list[FactRow]:
    """Raw as the pre-#1620 normalisation read it: ``stored`` with ``payload`` upserted over it.

    ``payload`` must be unfiltered by fiscal labels (the upsert writes every row); the raw read's
    filter and order are applied to the result."""
    merged: dict[IdentityKey, FactRow] = {_identity(r): r for r in stored}
    in_payload: set[IdentityKey] = set()
    for p in payload:
        key = _identity(p)
        in_payload.add(key)
        old = merged.get(key)
        if old is None or old.val != p.val or old.frame != p.frame:
            merged[key] = p
        elif old != p:
            stats["stored_rows_stale_metadata"] += 1
    stats["stored_rows_not_in_payload"] += sum(1 for k in merged if k not in in_payload)
    rows = [r for r in merged.values() if r.fiscal_year is not None and r.fiscal_period is not None]
    rows.sort(key=lambda r: (r.period_end, r.concept))
    return rows


def _all_rows(facts: list[Any]) -> list[FactRow]:
    """Every payload fact as the upsert stores it (``val`` at the column's scale), fiscal labels unfiltered."""
    return [
        FactRow(
            concept=f.concept,
            unit=f.unit,
            period_start=f.period_start,
            period_end=f.period_end,
            val=f.val.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP),
            frame=f.frame,
            form_type=f.form_type,
            fiscal_year=f.fiscal_year,
            fiscal_period=f.fiscal_period,
            accession_number=f.accession_number,
            filed_date=f.filed_date,
        )
        for f in facts
    ]


def main() -> int:
    assert_dev_environment()
    ap = argparse.ArgumentParser()
    ap.add_argument("--arm-b", choices=("payload", "window"), default="payload")
    ap.add_argument("--limit", type=int, default=0, help="stop after N universe CIKs (0 = all)")
    ap.add_argument("--ciks", default="", help="comma-separated 10-digit CIKs to compare (default: every universe CIK)")
    ap.add_argument("--show", type=int, default=10, help="print up to N differing periods")
    ap.add_argument("--keep-10k", type=int, default=KEEP_10K, help="annual accessions in the window arm")
    ap.add_argument("--keep-10q", type=int, default=KEEP_10Q, help="quarterly accessions in the window arm")
    args = ap.parse_args()
    print(f"arm_b={args.arm_b} window: keep_10k={args.keep_10k} keep_10q={args.keep_10q}")

    # The derivation logs per-period collisions at WARNING; the counts are the output. Only its logger is quietened.
    logging.getLogger("app.services.fundamentals").setLevel(logging.ERROR)
    stats: Counter[str] = Counter()
    field_diffs: Counter[str] = Counter()
    instruments_with_value_diff: set[int] = set()
    shown = 0
    archive = bulk_dir() / "companyfacts.zip"
    print(f"archive={archive}")
    only = {c.strip() for c in args.ciks.split(",") if c.strip()}
    with psycopg.connect(settings.database_url) as conn, zipfile.ZipFile(archive) as zf:
        conn.execute("SET statement_timeout = '60s'")
        conn.execute("SET default_transaction_read_only = on")
        cik_map = _load_cik_to_instrument(conn)
        conn.commit()
        for name in zf.namelist():
            cik = _cik_from_filename(name)
            if cik is None or cik not in cik_map or (only and cik not in only):
                continue
            if args.limit and stats["ciks"] >= args.limit:
                break
            stats["ciks"] += 1
            with zf.open(name) as fh:
                payload: dict[str, Any] = json.load(fh)
            facts = extract_facts_from_companyfacts_payload(payload)
            if not facts:
                continue
            arms: list[tuple[int, list[FactRow], list[FactRow], Counter[str]]] = []
            if args.arm_b == "payload":
                payload_rows = _all_rows(facts)
                arm_b_rows = fact_rows_from_payload(facts)
                for iid in cik_map[cik]:
                    stored = [FactRow(*r) for r in conn.execute(_RAW_SQL, (iid,)).fetchall()]
                    conn.commit()
                    own: Counter[str] = Counter()
                    arms.append((iid, _raw_after_upsert(stored, payload_rows, own), arm_b_rows, own))
            else:
                evicted = accessions_outside_retention(
                    ((f.accession_number, f.form_type, f.filed_date) for f in facts),
                    keep_10k=args.keep_10k,
                    keep_10q=args.keep_10q,
                )
                rows = fact_rows_from_payload(facts)
                arms.append((cik_map[cik][0], rows, [r for r in rows if r.accession_number not in evicted], Counter()))
            for iid, rows_a, rows_b, own in arms:
                stats.update(own)
                stats["instruments"] += 1
                stats["facts_a"] += len(rows_a)
                stats["facts_b"] += len(rows_b)
                arm_a, arm_b = _derive(rows_a), _derive(rows_b)
                same_rows = set(rows_a) == set(rows_b)
                # The raw read orders by (period_end, concept) only, so rows tied on both come back in heap order.
                # Re-deriving arm B with those ties reversed measures how much the derivation depends on that order.
                if _derive(_ties_reversed(rows_b)) != arm_b:
                    stats["instruments_tie_order_sensitive"] += 1
                stats["a_only"] += sum(1 for key in arm_a if key not in arm_b)
                stats["b_only"] += sum(1 for key in arm_b if key not in arm_a)
                for key, a in arm_a.items():
                    b = arm_b.get(key)
                    if b is None:
                        continue
                    stats["both"] += 1
                    if a == b:
                        continue
                    stats["both_differ"] += 1
                    differing = [
                        f.name for f in dataclasses.fields(PeriodRow) if getattr(a, f.name) != getattr(b, f.name)
                    ]
                    field_diffs.update(differing)
                    if set(differing) <= _PROVENANCE_FIELDS:
                        stats["both_differ_provenance_only"] += 1
                        continue
                    stats["both_differ_value"] += 1
                    if own["stored_rows_not_in_payload"] or own["stored_rows_stale_metadata"]:
                        stats["both_differ_value_instrument_has_stored_divergence"] += 1
                    if same_rows:
                        stats["both_differ_value_same_rows_tie_order"] += 1
                    instruments_with_value_diff.add(iid)
                    if shown < args.show:
                        shown += 1
                        detail = {n: (str(getattr(a, n)), str(getattr(b, n))) for n in differing[:6]}
                        print(f"DIFF iid={iid} cik={cik} {key} {detail} own={dict(own)}")

    for k in (
        "ciks",
        "instruments",
        "facts_a",
        "facts_b",
        "stored_rows_not_in_payload",
        "stored_rows_stale_metadata",
        "both",
        "both_differ",
        "both_differ_provenance_only",
        "both_differ_value",
        "both_differ_value_instrument_has_stored_divergence",
        "both_differ_value_same_rows_tie_order",
        "instruments_tie_order_sensitive",
        "a_only",
        "b_only",
    ):
        print(f"{k:52s} {stats[k]:,}")
    print(f"{'instruments_with_value_diff':52s} {len(instruments_with_value_diff):,}")
    print("instruments with a value difference:", sorted(instruments_with_value_diff))
    print("differing fields:", dict(field_diffs.most_common()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
