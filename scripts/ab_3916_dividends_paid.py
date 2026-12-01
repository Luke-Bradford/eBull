"""#3916 A/B: ``dividends_paid`` read from the common-stock concept first, against main's concept order.

Read-only; one REPEATABLE READ snapshot. For every instrument with facts in ``financial_facts_raw``, the normaliser's
``_derive_periods_from_facts`` runs twice on the same facts (the normaliser's own query):

- control: main's rule, i.e. ``dividends_paid``'s old concept order (``MAIN_ORDER``);
- treatment: the branch as built.

Prints, and exits non-zero on a wiring failure:

1. wiring: every column other than ``dividends_paid`` identical across arms, and the row sets identical; the control
   against the stored ``financial_periods`` cells (a difference there is staleness that any re-normalise removes,
   e.g. a Q4 derived before #3914; counted and listed, not a failure);
2. changed ``dividends_paid`` cells, by cause (control concept → treatment concept, and whether the cell is a derived
   Q4);
3. the published yield: sql/508's ``dividends_paid_ttm_observed`` recomputed over the stored window for the stored
   cells, the control and the treatment, checked against the view for the stored cells, ÷ ``market_cap_live``.
   Every instrument whose yield moves between control and treatment is listed with each changed member and its cause;
4. the window members still on ``PaymentsOfDividends`` or ``PaymentsOfOrdinaryDividends`` in the treatment, i.e. the
   generic-concept members a reader can now see and refuse;
5. with ``--companyfacts``, the #3903 acceptance counts per arm, before any backfill: each window member against the
   filing rule (``measure_3903_dividend_premise.priority_value`` under that arm's concept order, as of the member's
   own filed date): agreeing within 0.5%, a member defect (differs), a missed member (NULL where the rule derives a
   nonzero payment), unresolved or no fact; and the generic-concept candidates of #3903 Amendment 1 (a window with a
   member on ``PaymentsOfDividends`` whose four-quarter Σ over the filed ``DividendsCommonStockCash`` lies outside
   [0.95, 1.05]), listed by name per arm.

    PYTHONPATH=. uv run python scripts/ab_3916_dividends_paid.py --companyfacts .scratch/companyfacts.zip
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
from typing import Any, Final
from unittest import mock

import psycopg
from psycopg.rows import dict_row

import app.services.fundamentals as fundamentals
from app.providers.implementations.sec_fundamentals import TRACKED_CONCEPTS
from scripts import measure_3903_dividend_premise as premise

COL: Final = "dividends_paid"
#: ``TRACKED_CONCEPTS["dividends_paid"]`` on main before #3916.
MAIN_ORDER: Final = (
    "PaymentsOfDividends",
    "PaymentsOfDividendsCommonStock",
    "DistributionMadeToLimitedPartnerCashDistributionsPaid",
    "DistributionMadeToMemberOrLimitedPartnerCashDistributionsPaid",
    "DistributionMadeToLimitedLiabilityCompanyLLCMemberCashDistributionsPaid",
)
GENERIC: Final = ("PaymentsOfDividends", "PaymentsOfOrdinaryDividends")
DECLARED: Final = "DividendsCommonStockCash"
TOLERANCE: Final = Decimal("0.005")
_CIK = (
    "SELECT instrument_id, lpad(identifier_value, 10, '0') FROM external_identifiers "
    "WHERE provider = 'sec' AND identifier_type = 'cik' AND is_primary"
)

_FACTS = """
    SELECT concept, unit, period_start, period_end, val, frame, form_type, fiscal_year, fiscal_period,
           accession_number, filed_date
    FROM financial_facts_raw
    WHERE instrument_id = %(iid)s AND fiscal_year IS NOT NULL AND fiscal_period IS NOT NULL
    ORDER BY period_end, concept
"""
#: sql/508's dedup and ranking, five deep so the oldest member has its predecessor's end.
_RANKED = """
    WITH d AS (
        SELECT DISTINCT ON (instrument_id, period_end_date) *
        FROM financial_periods
        WHERE period_type IN ('Q1','Q2','Q3','Q4') AND superseded_at IS NULL AND normalization_status = 'normalized'
        ORDER BY instrument_id, period_end_date, filed_date DESC NULLS LAST
    ), r AS (
        SELECT d.*, ROW_NUMBER() OVER (PARTITION BY instrument_id ORDER BY period_end_date DESC) AS rn,
               LAG(period_end_date) OVER (PARTITION BY instrument_id ORDER BY period_end_date) AS prev_end
        FROM d
    )
    SELECT instrument_id, rn, period_type, period_start_date, period_end_date, prev_end, dividends_paid
    FROM r WHERE rn <= 4
"""
_VIEW = """
    SELECT t.instrument_id, t.dividends_paid_ttm_observed, v.market_cap_live, v.dividend_yield
    FROM financial_periods_ttm t LEFT JOIN instrument_valuation v USING (instrument_id)
"""
_OTHER: Final = sorted(
    (fundamentals._FLOW_COLUMNS | fundamentals._BALANCE_SHEET_COLUMNS | {"shares_basic", "shares_diluted"}) - {COL}
)


def observed(window: list[dict[str, Any]], cells: list[Decimal | None]) -> Decimal | None:
    """sql/508's ``dividends_paid_ttm_observed`` for one window, ``cells`` in the window's order (rn 1..4)."""
    if len(window) != 4 or (window[0]["period_end_date"] - window[3]["period_end_date"]).days > 330:
        return None
    for r in window:
        start = r["period_start_date"]
        if start is None or start > r["period_end_date"]:
            return None
        if r["rn"] < 4 and r["prev_end"] is not None and start <= r["prev_end"]:
            return None
    if any(c is None for c in cells):
        return None
    vals = [c for c in cells if c is not None]
    if min(vals) < 0:
        return None
    total = sum(vals, Decimal(0))
    first_start = window[3]["period_start_date"]
    if total > 0:
        try:
            anniversary = first_start.replace(year=first_start.year + 1)
        except ValueError:  # 29 February
            anniversary = date(first_start.year + 1, 3, 1)
        if not window[0]["period_end_date"] < anniversary:
            return None
    return total


def _control_tag_map() -> dict[str, tuple[str, int]]:
    tags = {k: v for k, v in fundamentals._TAG_TO_COLUMN.items() if v[0] != COL}
    tags.update({t: (COL, i) for i, t in enumerate(MAIN_ORDER)})
    return tags


def _key(p: fundamentals.PeriodRow) -> tuple[str, date]:
    return p.period_type, p.period_end_date


def _yield(obs: Decimal | None, cap: Decimal | None) -> Decimal | None:
    if obs is None or cap is None or cap <= 0:
        return None
    return (obs / cap * 100).quantize(Decimal("0.0001"))


#: Concepts the #3903 rule reads: both arms' payment concepts and the declared screen.
_RULE_CONCEPTS: Final = (*MAIN_ORDER, "PaymentsOfOrdinaryDividends", DECLARED)


def _refetched(gaap: dict[str, Any]) -> list[fundamentals.FactRow]:
    """Facts a re-fetch adds to ``financial_facts_raw``: the newly tracked, raw-only ``PaymentsOfOrdinaryDividends``,
    USD, from the periodic forms the normaliser reads. The "after re-fetch" arm shows they move no member."""
    out = []
    for f in gaap.get("PaymentsOfOrdinaryDividends", {}).get("units", {}).get("USD", []):
        if f.get("form") not in fundamentals.FUNDAMENTALS_FORMS or f.get("fy") is None or f.get("fp") is None:
            continue
        out.append(
            fundamentals.FactRow(
                concept="PaymentsOfOrdinaryDividends",
                unit="USD",
                period_start=date.fromisoformat(f["start"]) if f.get("start") else None,
                period_end=date.fromisoformat(f["end"]),
                val=Decimal(str(f["val"])),
                frame=f.get("frame"),
                form_type=f["form"],
                fiscal_year=int(f["fy"]),
                fiscal_period=f["fp"],
                accession_number=f["accn"],
                filed_date=date.fromisoformat(f["filed"]),
            )
        )
    return out


def rule_check(
    gaap: dict[str, list[dict[str, Any]]],
    window: list[dict[str, Any]],
    cells: list[fundamentals.PeriodRow | None],
    order: tuple[str, ...],
) -> list[str]:
    """Each member's state against the filing rule under ``order``, as of the member's own filed date."""
    out = []
    spans = premise.bounds(sorted(window, key=lambda r: r["period_end_date"]), Counter())
    by_end = {e: s for s, e in spans}
    with mock.patch.object(premise, "PAID", order):
        for r, p in zip(window, cells, strict=True):
            qe = r["period_end_date"]
            as_of = None if p is None else p.filed_date
            k, v, _ = premise.priority_value(gaap, by_end[qe], qe, as_of)
            got = None if p is None else p.dividends_paid
            if k != "value":
                out.append(k)
            elif got is None:
                out.append("missed" if v else "zero not stored")
            elif abs(got - v) <= TOLERANCE * max(abs(v), Decimal(1)):  # type: ignore[operator]
                out.append("agree")
            else:
                out.append("defect")
    return out


def declared_ratio(gaap: dict[str, list[dict[str, Any]]], window: list[dict[str, Any]], total: Decimal) -> Any:
    """Σ stored members ÷ the window's filed ``DividendsCommonStockCash``; None when a quarter does not resolve."""
    spans = premise.bounds(sorted(window, key=lambda r: r["period_end_date"]), Counter())
    declared = Decimal(0)
    for qs, qe in spans:
        k, v = premise.quarter_value(gaap.get(DECLARED, []), qs, qe)
        if k != "value" or v is None:
            return None
        declared += v
    if declared == 0:
        return "paid against zero declared" if total > 0 else None
    return total / declared


def section5(
    path: str,
    gaaps: dict[int, dict[str, list[dict[str, Any]]]],
    windows: dict[int, list[dict[str, Any]]],
    arms: dict[str, dict[int, dict[tuple[str, date], fundamentals.PeriodRow]]],
    symbols: dict[int, str],
) -> None:
    print(f"\n5. the #3903 acceptance counts per arm (companyfacts {path})")
    new_order = tuple(TRACKED_CONCEPTS[COL])
    orders = {"control": MAIN_ORDER, "treatment": new_order, "treatment after re-fetch": new_order}
    states: dict[str, Counter[str]] = {a: Counter() for a in arms}
    candidates: dict[str, list[str]] = {a: [] for a in arms}
    defects: dict[str, set[str]] = {a: set() for a in arms}
    for iid, w in sorted(windows.items()):
        gaap = gaaps.get(iid)
        if len(w) != 4 or gaap is None:
            continue
        for arm, cells_by in arms.items():
            cells = [cells_by.get(iid, {}).get((r["period_type"], r["period_end_date"])) for r in w]
            st = rule_check(gaap, w, cells, orders[arm])
            states[arm].update(st)
            if "defect" in st or "missed" in st:
                defects[arm].add(str(symbols.get(iid)))
            vals = [None if p is None else p.dividends_paid for p in cells]
            if any(v is None for v in vals) or not any(
                p is not None and p.dividends_paid_concept in GENERIC for p in cells
            ):
                continue
            total = sum((v for v in vals if v is not None), Decimal(0))
            ratio = declared_ratio(gaap, w, total)
            if isinstance(ratio, str) or (ratio is not None and not (Decimal("0.95") <= ratio <= Decimal("1.05"))):
                shown = ratio if isinstance(ratio, str) else f"{ratio:.3f}"
                candidates[arm].append(f"{symbols.get(iid)} {shown}")
    for arm in arms:
        print(f"   {arm}: members {dict(states[arm].most_common())}")
        print(f"   {arm}: windows with a member defect or missed member {len(defects[arm])}")
        print(f"   {arm}: generic-concept candidates {len(candidates[arm])}: {', '.join(sorted(candidates[arm]))}")
    refetch_moves = []
    for iid, w in sorted(windows.items()):
        if iid not in gaaps:
            continue  # no companyfacts file: the re-fetch arm was not built for this instrument
        pairs = [
            (r, arms["treatment"].get(iid, {}).get(k), arms["treatment after re-fetch"].get(iid, {}).get(k))
            for r in w
            for k in [(r["period_type"], r["period_end_date"])]
        ]
        moved = [
            f"{r['period_type']} {r['period_end_date']} {a and a.dividends_paid} -> {b and b.dividends_paid} "
            f"[{b and b.dividends_paid_concept}]"
            for r, a, b in pairs
            if (a and a.dividends_paid) != (b and b.dividends_paid)
        ]
        if moved:
            refetch_moves.append(f"   {symbols.get(iid)}: " + "; ".join(moved))
    print(f"   window members changed by the re-fetch (treatment -> after re-fetch): {len(refetch_moves)} windows")
    for line in refetch_moves:
        print(line)
    after = defects["treatment after re-fetch"]
    print(f"   defect windows fixed (control -> after re-fetch): {', '.join(sorted(defects['control'] - after))}")
    print(f"   defect windows new (control -> after re-fetch): {', '.join(sorted(after - defects['control']))}")


def main() -> int:
    from app.config import settings

    ap = argparse.ArgumentParser()
    ap.add_argument("--companyfacts", help="path to the SEC companyfacts.zip; enables section 5")
    args = ap.parse_args()

    failures: list[str] = []
    logging.disable(logging.WARNING)  # the normaliser's fiscal-year collision log, once per arm per instrument
    head = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=False).stdout.strip()
    print("as of", datetime.now(UTC).isoformat(timespec="seconds"), "| code", head)
    control_tags = _control_tag_map()

    cause: Counter[str] = Counter()
    stale: Counter[str] = Counter()
    stale_lines: list[str] = []
    other_differ = set_differ = 0
    changed: dict[int, dict[tuple[str, date], tuple[Any, Any]]] = defaultdict(dict)
    control_cells: dict[int, dict[tuple[str, date], fundamentals.PeriodRow]] = {}
    refetch_cells: dict[int, dict[tuple[str, date], fundamentals.PeriodRow]] = {}
    gaaps: dict[int, dict[str, list[dict[str, Any]]]] = {}
    zf = zipfile.ZipFile(args.companyfacts) if args.companyfacts else None
    treat_cells: dict[int, dict[tuple[str, date], fundamentals.PeriodRow]] = {}
    with psycopg.connect(settings.database_url) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.execute("SET statement_timeout = '600s'")
        symbols: dict[int, str] = dict(conn.execute("SELECT instrument_id, symbol FROM instruments").fetchall())
        ciks: dict[int, str] = dict(conn.execute(_CIK).fetchall())
        windows: dict[int, list[dict[str, Any]]] = defaultdict(list)
        with conn.cursor(row_factory=dict_row) as cur:
            for r in cur.execute(_RANKED).fetchall():
                windows[int(r["instrument_id"])].append(r)
            view = {int(r["instrument_id"]): r for r in cur.execute(_VIEW).fetchall()}
        for w in windows.values():
            w.sort(key=lambda r: r["rn"])
        ids = [r[0] for r in conn.execute("SELECT DISTINCT instrument_id FROM financial_facts_raw ORDER BY 1")]
        for n, iid in enumerate(ids):
            facts = [fundamentals.FactRow(*r) for r in conn.execute(_FACTS, {"iid": iid}).fetchall()]
            if not facts:
                continue
            with mock.patch.object(fundamentals, "_TAG_TO_COLUMN", control_tags):
                control = {_key(p): p for p in fundamentals._derive_periods_from_facts(facts)}
            treat = {_key(p): p for p in fundamentals._derive_periods_from_facts(facts)}
            control_cells[iid], treat_cells[iid] = control, treat
            if zf is not None and iid in ciks and len(windows.get(iid, [])) == 4:
                try:
                    g = json.loads(zf.read(f"CIK{ciks[iid]}.json")).get("facts", {}).get("us-gaap", {})
                except KeyError:
                    g = None
                if g is not None:
                    gaaps[iid] = {c: premise._cf_facts(g, c) for c in _RULE_CONCEPTS}
                    extra = _refetched(g)
                    refetch_cells[iid] = (
                        {_key(p): p for p in fundamentals._derive_periods_from_facts([*facts, *extra])}
                        if extra
                        else treat
                    )
            if control.keys() != treat.keys():
                set_differ += 1
            for k, c in control.items():
                t = treat.get(k)
                if t is None:
                    continue
                if any(getattr(c, o) != getattr(t, o) for o in _OTHER):
                    other_differ += 1
                if c.dividends_paid != t.dividends_paid:
                    q4 = " (derived Q4)" if c.is_derived or t.is_derived else ""
                    label = f"{c.dividends_paid_concept} -> {t.dividends_paid_concept}{q4}"
                    cause[label] += 1
                    changed[iid][k] = (c, t)
            for r in windows.get(iid, []):
                c = control.get((r["period_type"], r["period_end_date"]))
                got = None if c is None else c.dividends_paid
                if got != r["dividends_paid"]:
                    stale["window member: stored differs from main's rule"] += 1
                    if len(stale_lines) < 60:
                        stale_lines.append(
                            f"   {symbols.get(iid)} {r['period_type']} {r['period_end_date']}: stored "
                            f"{r['dividends_paid']} main's rule {got}"
                        )
            if n % 1000 == 0:
                print(f"   ... {n} of {len(ids)}", flush=True)
        conn.rollback()

    print("\n1. wiring")
    print(f"   instruments {len(ids)}; rows with another column differing {other_differ}; ", end="")
    print(f"row sets differing {set_differ}")
    if other_differ or set_differ:
        failures.append("a column other than dividends_paid, or the row set, changed")
    print(f"   staleness (stored vs main's rule, window members): {dict(stale)}")
    for line in stale_lines:
        print(line)

    print("\n2. changed dividends_paid cells, by cause (control concept -> treatment concept)")
    print(f"   cells {sum(cause.values())} over {len(changed)} instruments")
    for label, k in cause.most_common():
        print(f"   {k:6d}  {label}")

    print("\n3. the published yield (sql/508's observed sum over the stored window ÷ market_cap_live)")
    view_mismatch = 0
    moved: list[str] = []
    tally: Counter[str] = Counter()
    for iid, w in sorted(windows.items()):
        v = view.get(iid)
        if v is None:
            continue
        stored_obs = observed(w, [r["dividends_paid"] for r in w])
        if stored_obs != v["dividends_paid_ttm_observed"]:
            view_mismatch += 1
            if view_mismatch <= 5:
                print(f"   recomputed != view: {symbols.get(iid)} {stored_obs} {v['dividends_paid_ttm_observed']}")
        cells_c = control_cells.get(iid, {})
        cells_t = treat_cells.get(iid, {})

        def arm(cells: dict[tuple[str, date], fundamentals.PeriodRow], win: list[dict[str, Any]] = w) -> Any:
            rows = [cells.get((r["period_type"], r["period_end_date"])) for r in win]
            return observed(win, [None if p is None else p.dividends_paid for p in rows])

        cap = v["market_cap_live"]
        yc, yt = _yield(arm(cells_c), cap), _yield(arm(cells_t), cap)
        if yc == yt:
            continue
        tally["published -> NULL" if yt is None else "NULL -> published" if yc is None else "value moved"] += 1
        members = [
            f"{r['period_type']} {r['period_end_date']} {c.dividends_paid} [{c.dividends_paid_concept}] -> "
            f"{t.dividends_paid} [{t.dividends_paid_concept}]"
            for r in w
            if (pair := changed.get(iid, {}).get((r["period_type"], r["period_end_date"]))) is not None
            for c, t in [pair]
        ]
        moved.append(f"   {symbols.get(iid)}: yield {yc} -> {yt}; " + ("; ".join(members) or "NO CHANGED MEMBER"))
    print(f"   windows recomputed != view (stored cells): {view_mismatch}")
    if view_mismatch:
        failures.append("the recomputed observed sum does not reproduce the view")
    print(f"   yields moving control -> treatment: {sum(tally.values())} {dict(tally)}")
    untraced = sum("NO CHANGED MEMBER" in m for m in moved)
    print(f"   untraced moves: {untraced}")
    if untraced:
        failures.append("a yield moved with no changed member")
    for line in moved:
        print(line)

    print("\n4. treatment window members on a generic concept")
    generic: Counter[str] = Counter()
    names: dict[str, set[str]] = defaultdict(set)
    for iid, w in windows.items():
        for r in w:
            p = treat_cells.get(iid, {}).get((r["period_type"], r["period_end_date"]))
            if p is not None and p.dividends_paid_concept in GENERIC:
                generic[p.dividends_paid_concept] += 1
                names[p.dividends_paid_concept].add(str(symbols.get(iid)))
    for concept, k in generic.most_common():
        print(f"   {concept}: {k} members over {len(names[concept])} instruments")

    if args.companyfacts:
        arms = {"control": control_cells, "treatment": treat_cells, "treatment after re-fetch": refetch_cells}
        section5(args.companyfacts, gaaps, windows, arms, symbols)

    print("\nRESULT:", "PASS" if not failures else "FAIL " + "; ".join(failures))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
