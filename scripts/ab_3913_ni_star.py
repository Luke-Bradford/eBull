"""#3913 A/B: ``instrument_valuation.pe_ratio`` on JKP's NI* (sql/522) against TTM ``NetIncomeLoss`` (sql/513).

Spec: ``docs/specs/fundamentals/2026-12-01-3913-ni-star-numerator.md``. Read-only; one REPEATABLE READ snapshot.

The three NI* inputs are not in ``financial_facts_raw`` until the post-merge ``sec_rebuild``, so both arms are built
from the SEC ``companyfacts.zip`` the way production normalises a fetched payload (#1620):
``extract_facts_from_companyfacts_payload`` → ``fact_rows_from_payload`` → ``_derive_periods_from_facts``.

- control: the payload without the three concepts' tags (main's tracked set);
- treatment: the payload as the branch tracks it.

For every CIK-mapped instrument whose entry is in the archive, prints, and exits non-zero on a wiring failure:

1. wiring: the row sets identical across arms, and every column other than the three new ones identical; the
   control's ``net_income`` against the stored window quarter (a difference is staleness any re-normalise removes,
   counted, not a failure);
2. the treatment's new cells: rows carrying each column, and how many are derived Q4s;
3. the published P/E over today's complete-TTM rows with a live cap: the stored window's NI* after the backfill
   (per quarter the treatment's ``income_continuing_ops``, else the stored ``net_income`` less the treatment's
   ``discontinued_ops`` and ``extraordinary_items``), the NI* / NI buckets and branches, the P/E's relative change,
   and the rows that gain or lose a P/E, with symbols. ``scripts/measure_3903_ib_deviation.py`` measured the same
   quantities from the archive by its own quarter rule (spec, "The deviation").

    PYTHONPATH=. uv run python scripts/ab_3913_ni_star.py --companyfacts .scratch/companyfacts.zip
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
import zipfile
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Final

import psycopg
from psycopg.rows import dict_row

import app.services.fundamentals as fundamentals
from app.providers.implementations.sec_fundamentals import TRACKED_CONCEPTS
from app.services.sec_companyfacts_ingest import extract_facts_from_companyfacts_payload
from scripts.measure_3903_ib_deviation import bucket

NEW_COLUMNS: Final = ("income_continuing_ops", "discontinued_ops", "extraordinary_items")
NEW_TAGS: Final = frozenset(tag for c in NEW_COLUMNS for tag in TRACKED_CONCEPTS[c])
_OTHER: Final = sorted(
    (fundamentals._FLOW_COLUMNS | fundamentals._BALANCE_SHEET_COLUMNS | {"shares_basic", "shares_diluted"})
    - set(NEW_COLUMNS)
)
_QUARTERS: Final = ("Q1", "Q2", "Q3", "Q4")

_CIK = (
    "SELECT instrument_id, lpad(identifier_value, 10, '0') FROM external_identifiers "
    "WHERE provider = 'sec' AND identifier_type = 'cik' AND is_primary"
)
#: sql/512's window: the latest four deduplicated normalized quarters.
_WINDOW = """
    WITH d AS (
        SELECT DISTINCT ON (instrument_id, period_end_date) *
        FROM financial_periods
        WHERE period_type IN ('Q1','Q2','Q3','Q4') AND superseded_at IS NULL AND normalization_status = 'normalized'
        ORDER BY instrument_id, period_end_date, filed_date DESC NULLS LAST
    ), r AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY instrument_id ORDER BY period_end_date DESC) AS rn FROM d
    )
    SELECT instrument_id, period_end_date, period_type, net_income FROM r WHERE rn <= 4
"""
_VIEW = """
    SELECT v.instrument_id, i.symbol, v.net_income_ttm, v.market_cap_live, v.pe_ratio
    FROM instrument_valuation v JOIN instruments i USING (instrument_id)
    WHERE v.is_complete_ttm AND v.market_cap_live > 0
"""


def _key(p: fundamentals.PeriodRow) -> tuple[str, date]:
    return p.period_type, p.period_end_date


def _derive(payload: dict[str, Any], *, control: bool) -> dict[tuple[str, date], fundamentals.PeriodRow]:
    facts = extract_facts_from_companyfacts_payload(payload)
    if control:
        facts = [f for f in facts if f.concept not in NEW_TAGS]
    rows = fundamentals.fact_rows_from_payload(facts)
    return {_key(p): p for p in fundamentals._derive_periods_from_facts(rows, reported_currency="USD")} if rows else {}


def _merged(rows: dict[tuple[str, date], fundamentals.PeriodRow]) -> set[tuple[str, date]]:
    """The keys the canonical merge keeps: one row per fiscal label, latest filed, then latest period end
    (``_canonical_merge_instrument``'s ``best_source`` order for one source)."""
    best: dict[tuple[int, int | None, str], fundamentals.PeriodRow] = {}
    for p in rows.values():
        label = (p.fiscal_year, p.fiscal_quarter, p.period_type)
        held = best.get(label)
        if held is None or (p.filed_date or date.min, p.period_end_date) > (
            held.filed_date or date.min,
            held.period_end_date,
        ):
            best[label] = p
    return {_key(p) for p in best.values()}


def _m(x: Decimal | None) -> str:
    """Millions, one decimal; ``-`` for NULL."""
    return "-" if x is None else f"{x / Decimal(1_000_000):.1f}"


def _pe(cap: Decimal, earnings: Decimal | None) -> Decimal | None:
    return cap / earnings if earnings is not None and earnings > 0 else None


def main() -> int:
    from app.config import settings

    ap = argparse.ArgumentParser()
    ap.add_argument("--companyfacts", required=True, help="path to the SEC companyfacts.zip")
    ap.add_argument("--limit", type=int, default=None, help="first N instruments only (a smoke run)")
    args = ap.parse_args()

    logging.disable(logging.WARNING)  # the normaliser's fiscal-year collision log, once per arm per instrument
    failures: list[str] = []
    head = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=False).stdout.strip()
    zpath = Path(args.companyfacts)
    sha = zpath.with_name(zpath.name + ".sha256")
    print("as of", datetime.now(UTC).isoformat(timespec="seconds"), "| code", head)
    digest = sha.read_text().strip() if sha.exists() else None
    print(f"archive {zpath} ({zpath.stat().st_size} bytes, sha256 file {digest})")
    zf = zipfile.ZipFile(zpath)
    names = set(zf.namelist())

    with psycopg.connect(settings.database_url) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.execute("SET statement_timeout = '600s'")
        ciks: dict[int, str] = dict(conn.execute(_CIK).fetchall())
        windows: dict[int, list[dict[str, Any]]] = defaultdict(list)
        with conn.cursor(row_factory=dict_row) as cur:
            for r in cur.execute(_WINDOW).fetchall():
                windows[int(r["instrument_id"])].append(r)
            view = {int(r["instrument_id"]): r for r in cur.execute(_VIEW).fetchall()}

    ids = sorted(iid for iid, cik in ciks.items() if f"CIK{cik}.json" in names)
    if args.limit is not None:
        ids = ids[: args.limit]

    set_differ = other_differ = stale = stale_checked = merge_dropped = 0
    other_lines: list[str] = []
    cells: Counter[str] = Counter()
    derived_q4: Counter[str] = Counter()
    treat_by_end: dict[int, dict[date, fundamentals.PeriodRow]] = {}
    for iid in ids:
        payload = json.loads(zf.read(f"CIK{ciks[iid]}.json"))
        control, treat = _derive(payload, control=True), _derive(payload, control=False)
        if control.keys() != treat.keys():
            # A treatment-only row whose fiscal label the merge gives to another row never reaches financial_periods.
            if _merged(control) != _merged(treat):
                set_differ += 1
                other_lines.append(f"  merged row set differs: instrument {iid}")
            else:
                merge_dropped += len(treat.keys() ^ control.keys())
        for k, c in control.items():
            t = treat.get(k)
            if t is None:
                continue
            diff = [o for o in _OTHER if getattr(c, o) != getattr(t, o)]
            if diff:
                other_differ += 1
                other_lines.append(f"  instrument {iid} {k}: {diff}")
            if any(getattr(c, n) is not None for n in NEW_COLUMNS):
                failures.append(f"control carries a new column: instrument {iid} {k}")
        for k, t in treat.items():
            for n in NEW_COLUMNS:
                if getattr(t, n) is not None:
                    cells[n] += 1
                    if t.period_type == "Q4" and t.is_derived:
                        derived_q4[n] += 1
        by_end = {p.period_end_date: p for p in treat.values() if p.period_type in _QUARTERS}
        treat_by_end[iid] = by_end
        control_by_end = {p.period_end_date: p for p in control.values() if p.period_type in _QUARTERS}
        for r in windows.get(iid, []):
            c = control_by_end.get(r["period_end_date"])
            if c is not None:
                stale_checked += 1
                if c.net_income != r["net_income"]:
                    stale += 1

    print(f"\ninstruments: {len(ids)} CIK-mapped with an archive entry")
    print("\n1. wiring")
    print(f"  merged row sets differ: {set_differ}; rows with another column differing: {other_differ}")
    print(f"  rows in one arm only that the merge drops (fiscal-label collision): {merge_dropped}")
    print(f"  control net_income vs the stored window quarter: {stale} of {stale_checked} differ (staleness)")
    for line in other_lines[:20]:
        print(line)
    if set_differ or other_differ:
        failures.append("the arms differ outside the three new columns")

    print("\n2. treatment cells (rows carrying the column; of them derived Q4s)")
    for n in NEW_COLUMNS:
        print(f"  {n}: {cells[n]} ({derived_q4[n]} derived Q4)")

    in_scope = [iid for iid in ids if iid in view and len(windows.get(iid, [])) == 4]
    ratio: Counter[str] = Counter()
    branches: Counter[str] = Counter()
    moved: Counter[str] = Counter()
    big: list[str] = []
    gained: list[str] = []
    lost: list[str] = []
    unchanged = no_treat_row = 0
    for iid in in_scope:
        v = view[iid]
        cap: Decimal = v["market_cap_live"]
        total = Decimal(0)
        used: set[str] = set()
        resolved = True
        cells_line: list[str] = []
        for r in windows[iid]:
            t = treat_by_end[iid].get(r["period_end_date"])
            cells_line.append(
                f"{r['period_end_date']} NI {_m(r['net_income'])} IB {_m(t and t.income_continuing_ops)} "
                f"DO {_m(t and t.discontinued_ops)} XI {_m(t and t.extraordinary_items)}"
            )
            if t is None:
                no_treat_row += 1
            if t is not None and t.income_continuing_ops is not None:
                total += t.income_continuing_ops
                used.add("IB")
                continue
            if r["net_income"] is None:
                resolved = False
                break
            do = t.discontinued_ops if t is not None else None
            xi = t.extraordinary_items if t is not None else None
            used.add("NI-xido" if do is not None or xi is not None else "NI")
            total += r["net_income"] - (do or 0) - (xi or 0)
        ni_star = total if resolved else None
        ni = v["net_income_ttm"]
        before, after = _pe(cap, ni), _pe(cap, ni_star)
        # The control reproduces the view (sql/513): equal within a relative 1e-12 (the view's numeric scale).
        published = v["pe_ratio"]
        if (published is None) != (before is None) or (
            before is not None and abs(published / before - 1) > Decimal("1e-12")
        ):
            failures.append(f"view pe_ratio is not cap / net_income_ttm: {v['symbol']}")
        branches["+".join(sorted(used)) if resolved else "unresolved"] += 1
        if ni is not None and ni > 0 and ni_star is not None and ni_star > 0:
            ratio[bucket(ni_star / ni)] += 1
        if before is not None and after is None:
            lost.append(f"{v['symbol']} (NI {_m(ni)}, NI* {_m(ni_star)}): " + "; ".join(cells_line))
        elif before is None and after is not None:
            gained.append(f"{v['symbol']} (NI {_m(ni)}, NI* {_m(ni_star)}): " + "; ".join(cells_line))
        elif before is not None and after is not None:
            change = abs(after / before - 1)
            if change == 0:
                unchanged += 1
            if change > Decimal("0.25"):
                big.append(f"{v['symbol']} P/E {before:.1f} -> {after:.1f}: " + "; ".join(cells_line))
            for cut in ("0.05", "0.10", "0.25"):
                if change > Decimal(cut):
                    moved[cut] += 1

    print(f"\n3. published P/E over {len(in_scope)} complete-TTM rows with a live cap")
    print(f"  window quarters with no treatment row (stored NI kept, no deduction): {no_treat_row}")
    print("  branches:", dict(sorted(branches.items())))
    print(
        "  NI* / NI where both are positive:",
        {b: ratio[b] for b in ("<0.75", "[0.75,0.95)", "[0.95,1.05]", "(1.05,1.25]", ">1.25")},
    )
    print(
        f"  P/E published in both arms: unchanged {unchanged}; |change| > 5% {moved['0.05']}, > 10% {moved['0.10']}, "
        f"> 25% {moved['0.25']}"
    )
    print(f"  P/E published in both arms, |change| > 25%: {len(big)} (window quarters in $M)")
    for line in sorted(big):
        print("    ", line)
    print(f"  P/E lost (NI > 0, NI* <= 0 or unresolved): {len(lost)}")
    for line in sorted(lost):
        print("    ", line)
    print(f"  P/E gained (NI <= 0 or NULL, NI* > 0): {len(gained)}")
    for line in sorted(gained):
        print("    ", line)

    if failures:
        print("\nWIRING FAILURES:")
        for f in failures[:50]:
            print("  ", f)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
