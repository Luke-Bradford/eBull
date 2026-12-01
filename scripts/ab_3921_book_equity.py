"""#3921 A/B: ``pb_ratio`` and ``roe`` on JKP book equity ``be_x`` (sql/524) against the stored equity (sql/522).

Spec: ``docs/specs/fundamentals/2026-12-01-3921-book-equity-be-x.md``. Read-only; one REPEATABLE READ snapshot.

The new concepts are not in ``financial_facts_raw`` until the post-merge ``sec_rebuild``, so both arms are built from
the SEC ``companyfacts.zip`` the way production normalises a fetched payload (#1620):
``extract_facts_from_companyfacts_payload`` → ``fact_rows_from_payload`` → ``_derive_periods_from_facts``.

- control: the payload without the new concepts' tags (main's tracked set);
- treatment: the payload as the branch tracks it.

Prints, and exits non-zero on a wiring failure:

0. concept equivalence on the archive's facts: PSTKL against PSTK where one filing reports both at one instant
   (us-gaap defines ``PreferredStockLiquidationPreferenceValue`` as the excess over par); ``MinorityInterest``
   against the NCI-inclusive total less ``StockholdersEquity`` where one filing reports all three;
1. wiring: the row sets identical across arms, and every column other than the new ones and ``shareholders_equity``
   identical; ``shareholders_equity`` differs only where the NCI was subtracted;
2. the treatment's new cells, and which concept supplied ``shareholders_equity``;
3. ``pb_ratio`` (both arms) and ``roe`` (complete arm) over today's view rows with a selected equity: after the
   backfill, book equity is the stored equity plus the treatment's change to it, plus TXDB and ITCB, less PSTK, at
   the selected row's period end. Moves, lost and gained rows with symbols, and the default panel.

    PYTHONPATH=. uv run python scripts/ab_3921_book_equity.py --companyfacts .scratch/companyfacts.zip
"""

from __future__ import annotations

import argparse
import calendar
import json
import logging
import subprocess
import sys
import zipfile
from collections import Counter
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Final

import psycopg
from psycopg.rows import dict_row

import app.services.fundamentals as fundamentals
from app.providers.implementations.sec_fundamentals import (
    EQUITY_NCI_INCLUSIVE,
    EQUITY_PARENT,
    MINORITY_INTEREST,
    PSTK,
    TRACKED_CONCEPTS,
)
from app.services.sec_companyfacts_ingest import extract_facts_from_companyfacts_payload

NEW_COLUMNS: Final = ("minority_interest", "deferred_tax_liabilities", "investment_tax_credit", "preferred_stock")
NEW_TAGS: Final = frozenset(tag for c in NEW_COLUMNS for tag in TRACKED_CONCEPTS[c])
_OTHER: Final = sorted(
    (fundamentals._FLOW_COLUMNS | fundamentals._BALANCE_SHEET_COLUMNS | {"shares_basic", "shares_diluted"})
    - set(NEW_COLUMNS)
    - {"shareholders_equity"}
)
PANEL: Final = ("AAPL", "GME", "MSFT", "JPM", "HD", "MTD")
CUTS: Final = ("0.05", "0.10", "0.25")

_CIK = (
    "SELECT instrument_id, lpad(identifier_value, 10, '0') FROM external_identifiers "
    "WHERE provider = 'sec' AND identifier_type = 'cik' AND is_primary"
)
_VIEW = """
    SELECT v.instrument_id, i.symbol, i.currency, v.is_complete_ttm, v.market_cap_live, v.session,
           v.pb_ratio, v.roe, ttm.shareholders_equity AS pb_equity, ttm.shareholders_equity_end AS pb_equity_end,
           ttm.net_income_ttm
    FROM instrument_valuation v
    JOIN instruments i USING (instrument_id)
    LEFT JOIN financial_periods_ttm ttm USING (instrument_id)
    WHERE ttm.shareholders_equity_end IS NOT NULL
"""


def _key(p: fundamentals.PeriodRow) -> tuple[str, date]:
    return p.period_type, p.period_end_date


def _derive(facts: list[Any], *, control: bool) -> dict[tuple[str, date], fundamentals.PeriodRow]:
    if control:
        facts = [f for f in facts if f.concept not in NEW_TAGS]
    rows = fundamentals.fact_rows_from_payload(facts)
    return {_key(p): p for p in fundamentals._derive_periods_from_facts(rows, reported_currency="USD")} if rows else {}


def _merged(rows: dict[tuple[str, date], fundamentals.PeriodRow]) -> set[tuple[str, date]]:
    """The keys the canonical merge keeps (``_canonical_merge_instrument``'s ``best_source`` order, one source)."""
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


def _at_end(rows: dict[tuple[str, date], fundamentals.PeriodRow], end: date) -> fundamentals.PeriodRow | None:
    """The row at the selected equity's period end: a quarter first (the view's quarterly series), else the FY."""
    for t in ("Q4", "Q3", "Q2", "Q1", "FY"):
        if (p := rows.get((t, end))) is not None:
            return p
    return None


def _usable_through(end: date) -> date:
    """sql/509: the month-end 18 months after the period end."""
    month = end.month + 18
    year, month = end.year + (month - 1) // 12, (month - 1) % 12 + 1
    return date(year, month, calendar.monthrange(year, month)[1])


def _bucket(x: Decimal) -> str:
    for hi, name in ((Decimal("0.5"), "<0.5"), (Decimal("0.95"), "[0.5,0.95)"), (Decimal("1.05"), "[0.95,1.05]")):
        if x < hi or (name == "[0.95,1.05]" and x <= hi):
            return name
    return ">1.05" if x <= 2 else ">2"


def _m(x: Decimal | None) -> str:
    return "-" if x is None else f"{x / Decimal(1_000_000):.1f}"


def _equivalence(facts: list[Any], pstkl: Counter[str], nci: Counter[str]) -> None:
    """Section 0 tallies over one CIK's facts (USD instants, one accession at one instant)."""
    by: dict[tuple[str, date], dict[str, Decimal]] = {}
    for f in facts:
        if f.unit == "USD" and f.period_start is None:
            by.setdefault((f.accession_number, f.period_end), {})[f.concept] = f.val
    for vals in by.values():
        lv, pv = vals.get(PSTK[1]), vals.get(PSTK[2])
        if lv is not None and pv is not None and pv > 0:
            pstkl[_bucket(lv / pv)] += 1
        total, parent, mi = vals.get(EQUITY_NCI_INCLUSIVE), vals.get(EQUITY_PARENT), vals.get(MINORITY_INTEREST[0])
        if total is not None and parent is not None and mi is not None:
            nci["total = parent + NCI" if total == parent + mi else "total != parent + NCI"] += 1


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
        with conn.cursor(row_factory=dict_row) as cur:
            view = {int(r["instrument_id"]): r for r in cur.execute(_VIEW).fetchall()}

    ids = sorted(iid for iid, cik in ciks.items() if f"CIK{cik}.json" in names)
    if args.limit is not None:
        ids = ids[: args.limit]

    pstkl: Counter[str] = Counter()
    nci: Counter[str] = Counter()
    set_differ = other_differ = merge_dropped = equity_moved = 0
    other_lines: list[str] = []
    cells: Counter[str] = Counter()
    concept: Counter[str] = Counter()
    pairs: dict[int, tuple[dict[Any, fundamentals.PeriodRow], dict[Any, fundamentals.PeriodRow]]] = {}
    for iid in ids:
        facts = extract_facts_from_companyfacts_payload(json.loads(zf.read(f"CIK{ciks[iid]}.json")))
        _equivalence(facts, pstkl, nci)
        control, treat = _derive(facts, control=True), _derive(facts, control=False)
        if iid in view:
            pairs[iid] = (control, treat)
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
            if c.shareholders_equity != t.shareholders_equity:
                equity_moved += 1
                if t.shareholders_equity_concept == EQUITY_PARENT or t.minority_interest is None:
                    failures.append(f"equity moved without an NCI subtraction: instrument {iid} {k}")
            if any(getattr(c, n) is not None for n in NEW_COLUMNS):
                failures.append(f"control carries a new column: instrument {iid} {k}")
        for t in treat.values():
            for n in NEW_COLUMNS:
                if getattr(t, n) is not None:
                    cells[n] += 1
            concept[t.shareholders_equity_concept or "NULL"] += 1

    print(f"\ninstruments: {len(ids)} CIK-mapped with an archive entry")
    print("\n0. concept equivalence (one accession, one USD instant)")
    print("  PreferredStockLiquidationPreferenceValue / PreferredStockValue:", dict(sorted(pstkl.items())))
    print("  NCI-inclusive total against StockholdersEquity + MinorityInterest:", dict(nci))
    print("\n1. wiring")
    print(f"  merged row sets differ: {set_differ}; rows with another column differing: {other_differ}")
    print(f"  rows in one arm only that the merge drops (fiscal-label collision): {merge_dropped}")
    print(f"  rows whose shareholders_equity moved (NCI subtracted): {equity_moved}")
    for line in other_lines[:20]:
        print(line)
    if set_differ or other_differ:
        failures.append("the arms differ outside the new columns and shareholders_equity")

    print("\n2. treatment cells (rows carrying the column)")
    for n in NEW_COLUMNS:
        print(f"  {n}: {cells[n]}")
    print("  shareholders_equity supplied by:", dict(concept.most_common()))

    moved: dict[str, Counter[str]] = {"pb_ratio": Counter(), "roe": Counter()}
    lost: dict[str, list[str]] = {"pb_ratio": [], "roe": []}
    gained: dict[str, list[str]] = {"pb_ratio": [], "roe": []}
    big: list[str] = []
    panel: list[str] = []
    branches: Counter[str] = Counter()
    ratio: Counter[str] = Counter()
    in_scope = no_row = 0
    for iid, (control, treat) in sorted(pairs.items()):
        v = view[iid]
        end: date = v["pb_equity_end"]
        c, t = _at_end(control, end), _at_end(treat, end)
        if t is None or c is None:
            no_row += 1
            continue
        in_scope += 1
        stored: Decimal | None = v["pb_equity"]
        seq_change = (t.shareholders_equity or Decimal(0)) - (c.shareholders_equity or Decimal(0))
        txditc = (t.deferred_tax_liabilities or Decimal(0)) + (t.investment_tax_credit or Decimal(0))
        be = None if stored is None else stored + seq_change + txditc - (t.preferred_stock or 0)
        used = [
            n
            for n, on in (
                ("NCI", seq_change != 0),
                ("TXDB", t.deferred_tax_liabilities is not None),
                ("ITCB", t.investment_tax_credit is not None),
                ("PSTK", t.preferred_stock is not None),
            )
            if on
        ]
        branches["+".join(used) or "none"] += 1
        if stored is not None and stored > 0 and be is not None and be > 0:
            ratio[_bucket(be / stored)] += 1

        cap: Decimal | None = v["market_cap_live"]
        guards = cap is not None and v["currency"] == "USD" and v["session"] is not None
        guards = guards and v["session"] <= _usable_through(end)
        before_pb = cap / stored if guards and stored is not None and stored > 0 and cap is not None else None
        after_pb = cap / be if guards and be is not None and be > 0 and cap is not None else None
        published = v["pb_ratio"]
        if (published is None) != (before_pb is None) or (
            before_pb is not None and abs(published / before_pb - 1) > Decimal("1e-12")
        ):
            failures.append(f"view pb_ratio is not cap / stored equity: {v['symbol']}")
        ni: Decimal | None = v["net_income_ttm"]
        complete = v["is_complete_ttm"] is True and ni is not None
        before_roe = ni / stored if complete and ni is not None and stored is not None and stored > 0 else None
        after_roe = ni / be if complete and ni is not None and be is not None and be > 0 else None

        line = (
            f"{v['symbol']} end {end}: E {_m(stored)} NCI change {_m(seq_change)} "
            f"TXDB {_m(t.deferred_tax_liabilities)} "
            f"ITCB {_m(t.investment_tax_credit)} PSTK {_m(t.preferred_stock)} -> BE {_m(be)}"
        )
        if v["symbol"] in PANEL:
            panel.append(f"{line}; P/B {before_pb} -> {after_pb}; ROE {before_roe} -> {after_roe}")
        for name, before, after in (("pb_ratio", before_pb, after_pb), ("roe", before_roe, after_roe)):
            if before is not None and after is None:
                lost[name].append(line)
            elif before is None and after is not None:
                gained[name].append(line)
            elif before is not None and after is not None and before != 0:
                change = abs(after / before - 1)
                for cut in CUTS:
                    if change > Decimal(cut):
                        moved[name][cut] += 1
                if name == "pb_ratio" and change > Decimal("0.25"):
                    big.append(f"{line}; P/B {before:.2f} -> {after:.2f}")

    print(f"\n3. view rows with a selected equity: {len(pairs)}; with a row at that end in both arms {in_scope}")
    print(f"  no archive row at the selected end: {no_row}")
    print("  be_x parts present:", dict(branches.most_common()))
    print("  be_x / stored E where both are positive:", dict(sorted(ratio.items())))
    for name in ("pb_ratio", "roe"):
        m = moved[name]
        print(
            f"  {name}: |change| > 5% {m['0.05']}, > 10% {m['0.10']}, > 25% {m['0.25']}; "
            f"lost {len(lost[name])}, gained {len(gained[name])}"
        )
    print(f"  P/B |change| > 25%: {len(big)} ($M)")
    for line in sorted(big):
        print("    ", line)
    for name in ("pb_ratio", "roe"):
        print(f"  {name} lost (be_x <= 0): {len(lost[name])}")
        for line in sorted(lost[name]):
            print("    ", line)
        print(f"  {name} gained: {len(gained[name])}")
        for line in sorted(gained[name]):
            print("    ", line)
    print("\n4. panel")
    for line in panel:
        print("  ", line)

    if failures:
        print("\nWIRING FAILURES:")
        for f in failures[:50]:
            print("  ", f)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
