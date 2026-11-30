"""#3914 A/B: a derived fiscal Q4 on the FY filing's own basis (``_q4_on_fy_basis``) against FY − Q1 − Q2 − Q3.

Read-only. For every instrument with facts in ``financial_facts_raw``, the normaliser's ``_derive_periods_from_facts``
runs twice on the same facts (the normaliser's own query): the control with ``_q4_on_fy_basis`` returning None (today's
rule), the treatment as built. The DPS inline-scale restore is left out of both arms; it touches ``dps_declared``
only, which keeps the old rule.

Prints, and exits non-zero on a wiring failure:

1. wiring: every non-Q4 row identical across arms; the Q4 row set identical; per instrument, the control's Q4
   ``net_income`` equal to the stored canonical row's where that row is ``sec_edgar``-derived (the control reproduces
   the corpus);
2. the A/B: changed Q4 cells per flow column, and which branch (the 10-K's own Q4, or FY − nine months);
3. the current TTM: every instrument whose stored ``financial_periods_ttm`` window holds a changed Q4
   ``net_income``, with ``net_income_ttm`` both arms, against the periodic-report companyfacts rule of
   ``scripts/measure_3903_ib_deviation.py`` (``quarter_value``) over the same window;
4. the ticket's candidates (``CANDIDATES``) line by line.

    PYTHONPATH=. uv run python scripts/ab_3914_q4_fy_basis.py
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import zipfile
from collections import Counter
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Final
from unittest import mock

import psycopg
from psycopg.rows import dict_row

import app.services.fundamentals as fundamentals
from app.config import settings
from app.security.master_key import resolve_data_dir
from scripts.measure_3903_ib_deviation import NI, quarter_value

CANDIDATES: Final = (
    "AHR RUN HAE TOON UVV OCFC MCHB BBT LOAR ARVN SYM JXN MCFT ATEX CECO JILL RBBN FRST ATLC FRPH FLXS SMID DHX "
    "CCLD SNWV WS.US"
).split()
TOLERANCE: Final = Decimal("0.005")

_FACTS = """
    SELECT concept, unit, period_start, period_end, val, frame, form_type, fiscal_year, fiscal_period,
           accession_number, filed_date
    FROM financial_facts_raw
    WHERE instrument_id = %(iid)s AND fiscal_year IS NOT NULL AND fiscal_period IS NOT NULL
    ORDER BY period_end, concept
"""
_WINDOW = """
    WITH d AS (
        SELECT DISTINCT ON (instrument_id, period_end_date) *
        FROM financial_periods
        WHERE period_type IN ('Q1','Q2','Q3','Q4') AND superseded_at IS NULL AND normalization_status = 'normalized'
        ORDER BY instrument_id, period_end_date, filed_date DESC NULLS LAST
    ), r AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY instrument_id ORDER BY period_end_date DESC) AS rn FROM d
    )
    SELECT r.instrument_id, r.period_end_date, r.period_type, r.net_income, r.is_derived, r.source
    FROM r WHERE r.rn <= 4
"""
_TTM = "SELECT instrument_id, net_income_ttm FROM financial_periods_ttm WHERE is_complete_ttm"
_CIK = (
    "SELECT instrument_id, lpad(identifier_value, 10, '0') FROM external_identifiers "
    "WHERE provider = 'sec' AND identifier_type = 'cik' AND is_primary"
)
_FLOWS: Final = sorted(fundamentals._FLOW_COLUMNS - fundamentals._PER_SHARE_COLUMNS)
_COLUMNS: Final = sorted(
    fundamentals._FLOW_COLUMNS | fundamentals._BALANCE_SHEET_COLUMNS | {"shares_basic", "shares_diluted"}
)


def _key(p: fundamentals.PeriodRow) -> tuple[str, date]:
    return p.period_type, p.period_end_date


def _cells(p: fundamentals.PeriodRow) -> tuple[Any, ...]:
    return tuple(getattr(p, c) for c in _COLUMNS)


def main() -> int:
    failures: list[str] = []
    logging.disable(logging.WARNING)  # the normaliser's fiscal-year collision log, once per arm per instrument
    head = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=False).stdout.strip()
    print("as of", datetime.now(UTC).isoformat(timespec="seconds"), "| code", head)
    branch: Counter[str] = Counter()
    real = fundamentals._q4_on_fy_basis

    def traced(fy_fact: fundamentals.FactRow, facts: Any, quarters_filed: date) -> Decimal | None:
        value = real(fy_fact, facts, quarters_filed)
        if value is not None:
            own = any(
                f.accession_number == fy_fact.accession_number
                and f.period_end == fy_fact.period_end
                and f.concept == fy_fact.concept
                and f.period_start is not None
                and 60 <= (f.period_end - f.period_start).days <= 120
                for f in facts
            )
            branch["own Q4" if own else "FY - nine months"] += 1
        return value

    changed_cells: Counter[str] = Counter()
    q4_ni: dict[int, dict[date, tuple[Decimal | None, Decimal | None]]] = {}
    with psycopg.connect(settings.database_url) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        symbols: dict[int, str] = dict(conn.execute("SELECT instrument_id, symbol FROM instruments").fetchall())
        ciks: dict[int, str] = dict(conn.execute(_CIK).fetchall())
        ids = [r[0] for r in conn.execute("SELECT DISTINCT instrument_id FROM financial_facts_raw ORDER BY 1")]
        with conn.cursor(row_factory=dict_row) as cur:
            window_rows = cur.execute(_WINDOW).fetchall()
        ttm: dict[int, Decimal | None] = dict(conn.execute(_TTM).fetchall())
        rows_differ = q4_set_differs = 0
        for n, iid in enumerate(ids):
            facts = [fundamentals.FactRow(*r) for r in conn.execute(_FACTS, {"iid": iid}).fetchall()]
            if not facts:
                continue
            with mock.patch.object(fundamentals, "_q4_on_fy_basis", return_value=None):
                control = {_key(p): p for p in fundamentals._derive_periods_from_facts(facts)}
            with mock.patch.object(fundamentals, "_q4_on_fy_basis", traced):
                treat = {_key(p): p for p in fundamentals._derive_periods_from_facts(facts)}
            if control.keys() != treat.keys():
                q4_set_differs += 1
            for k, c in control.items():
                t = treat.get(k)
                if t is None:
                    continue
                if k[0] != "Q4" or not c.is_derived:
                    rows_differ += _cells(c) != _cells(t)
                    continue
                for col in _FLOWS:
                    if getattr(c, col) != getattr(t, col):
                        changed_cells[col] += 1
                if c.net_income != t.net_income:
                    q4_ni.setdefault(iid, {})[k[1]] = (c.net_income, t.net_income)
            if n % 1000 == 0:
                print(f"   ... {n} of {len(ids)}", flush=True)
        conn.rollback()

    print("\n1. wiring")
    print(
        f"   instruments {len(ids)}; non-derived-Q4 rows differing {rows_differ}; row sets differing {q4_set_differs}"
    )
    if rows_differ or q4_set_differs:
        failures.append("rows outside the derived Q4 changed")
    windows: dict[int, list[dict[str, Any]]] = {}
    for r in window_rows:
        windows.setdefault(int(r["instrument_id"]), []).append(r)
    stored_mismatch = 0
    for iid, by_end in q4_ni.items():
        for r in windows.get(iid, []):
            got = by_end.get(r["period_end_date"])
            if got is not None and r["is_derived"] and r["source"] == "sec_edgar" and r["net_income"] != got[0]:
                stored_mismatch += 1
                if stored_mismatch <= 5:
                    print("   stored Q4 != control", symbols.get(iid), r["period_end_date"], r["net_income"], got[0])
    print(f"   changed window Q4s whose stored net_income differs from the control: {stored_mismatch}")
    if stored_mismatch:
        failures.append("control does not reproduce stored Q4")

    print("\n2. A/B of derived Q4 cells")
    print(f"   branch taken (treatment cells set from a filing figure): {dict(branch)}")
    for col, k in changed_cells.most_common():
        print(f"   {col}: {k}")

    print("\n3. current TTM net_income (windows holding a changed Q4)")
    path = resolve_data_dir() / "sec" / "bulk" / "companyfacts.zip"
    verdict: Counter[str] = Counter()
    lines: dict[str, str] = {}
    with zipfile.ZipFile(path) as z:
        for iid, by_end in sorted(q4_ni.items()):
            win = windows.get(iid, [])
            hit = [r for r in win if r["period_end_date"] in by_end]
            stored = ttm.get(iid)
            if not hit or stored is None:
                continue
            delta = sum((by_end[r["period_end_date"]][1] or 0) - (by_end[r["period_end_date"]][0] or 0) for r in hit)
            treat_ttm = stored + delta
            try:
                gaap = json.loads(z.read(f"CIK{ciks.get(iid, '')}.json"))["facts"].get("us-gaap", {})
            except KeyError:
                gaap = {}
            ni = gaap.get(NI, {}).get("units", {}).get("USD", [])
            values = [quarter_value(ni, r["period_end_date"]) for r in win]
            present = [v for v in values if v is not None]
            filed = sum(present, Decimal(0)) if len(present) == 4 else None

            def ok(x: Decimal, filed: Decimal | None = filed) -> bool:
                return filed is not None and abs(x - filed) <= TOLERANCE * max(abs(filed), Decimal(1))

            v = (
                "no companyfacts figure"
                if filed is None
                else f"control {'ok' if ok(stored) else 'off'}, treatment {'ok' if ok(treat_ttm) else 'off'}"
            )
            verdict[v] += 1
            sym = str(symbols.get(iid))
            lines[sym] = f"   {sym}: net_income_ttm control {stored} treatment {treat_ttm} companyfacts {filed} ({v})"
    print(f"   rows {sum(verdict.values())}: {dict(verdict.most_common())}")
    for line in lines.values():
        print(line)

    print("\n4. the ticket's candidates")
    for sym in CANDIDATES:
        print(lines.get(sym, f"   {sym}: no changed Q4 in the current window"))

    print("\nRESULT:", "PASS" if not failures else "FAIL " + "; ".join(failures))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
