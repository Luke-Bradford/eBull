"""#3920 A/B: every count-based column of ``instrument_valuation`` carries pb_ratio's USD guard and 18-month bound.

Spec: ``docs/specs/fundamentals/2026-12-01-3920-count-based-guards.md``. The control is sql/524's
``instrument_valuation`` body and the treatment is sql/525's. Each is created from its file as a TEMPORARY view, because
the pre-push smoke applies sql/525 to the dev database before merge. Everything runs in one REPEATABLE READ transaction
that is rolled back: nothing is written.

Prints, and exits non-zero on any failure:

1. wiring: both arms' ordered columns and types and their ``instrument_id`` sets, and the deployed view against
   whichever arm ``schema_migrations`` says is applied;
2. the oracle, derived here from ``instruments.currency``, ``financial_periods_ttm`` and
   ``financial_periods_ttm_history``
   rather than from the view: a cap column keeps control's value when the currency is USD and the session is on or
   before the month-end 18 months after the flows' period end, else it is NULL; roe and roa keep control's value
   inside their bound, else NULL; every other column equals control;
3. counts per guard and per column, and the refused rows by currency and by age;
4. latency: a bulk read and 50 per-instrument reads of each arm, the treatment within 2x the control;
5. the normaliser's unit check: stored facts whose concept fills a monetary or per-share column in a unit that column
   does not take (``app.services.fundamentals._fact_unit_fits_column``), by concept and unit;
6. the AAPL/GME/MSFT/JPM/HD panel.

    PYTHONPATH=. uv run python scripts/ab_3920_count_based_guards.py
"""

from __future__ import annotations

import calendar
import re
import statistics
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Final, LiteralString, cast

import psycopg
from psycopg.rows import dict_row

from app.config import settings
from app.providers.implementations.sec_fundamentals import RAW_ONLY_CONCEPTS
from app.services.fundamentals import _TAG_TO_COLUMN, FactRow, _fact_unit_fits_column

SQL_DIR: Final = Path(__file__).resolve().parents[1] / "sql"
CONTROL: Final = SQL_DIR / "524_financial_periods_book_equity.sql"
TREATMENT: Final = SQL_DIR / "525_instrument_valuation_count_based_guards.sql"
CAP_COLUMNS: Final = (
    "enterprise_value",
    "pe_ratio",
    "price_sales",
    "p_fcf_ratio",
    "fcf_yield",
    "ev_revenue",
    "ev_ebitda",
    "dividend_yield",
)
RETURN_COLUMNS: Final = ("roe", "roa")
PANEL: Final = ("AAPL", "GME", "MSFT", "JPM", "HD")


def iv_body(path: Path) -> str:
    m = re.search(r"VIEW instrument_valuation AS\n(.*?);\n\nCOMMENT", path.read_text(), re.S)
    if m is None:
        raise RuntimeError(f"no instrument_valuation body in {path}")
    return m.group(1)


def bound(end: date) -> date:
    """The month-end 18 months after ``end`` (Postgres: date_trunc('month', end + 18 months) + 1 month - 1 day)."""
    months = end.year * 12 + end.month - 1 + 18
    year, month = divmod(months, 12)
    return date(year, month + 1, calendar.monthrange(year, month + 1)[1])


def _columns(conn: psycopg.Connection[Any], view: str) -> list[tuple[str, str]]:
    return [
        (str(r[0]), str(r[1]))
        for r in conn.execute(
            "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
            (view,),
        ).fetchall()
    ]


def _rows(conn: psycopg.Connection[Any], sql: str) -> dict[int, dict[str, Any]]:
    with conn.cursor(row_factory=dict_row) as cur:
        return {int(r["instrument_id"]): r for r in cur.execute(cast(LiteralString, sql)).fetchall()}


def _median(conn: psycopg.Connection[Any], sql: str, params: list[dict[str, Any]]) -> float:
    """One warm-up pass, then the median of 5 timed passes."""
    for p in params:
        conn.execute(cast(LiteralString, sql), p).fetchall()
    passes = []
    for _ in range(5):
        start = time.perf_counter()
        for p in params:
            conn.execute(cast(LiteralString, sql), p).fetchall()
        passes.append(time.perf_counter() - start)
    return statistics.median(passes)


def _within(session: date | None, end: date | None) -> bool:
    return session is not None and end is not None and session <= bound(end)


def main() -> int:
    failures: list[str] = []
    head = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=False).stdout.strip()
    print("as of", datetime.now(UTC).isoformat(timespec="seconds"), "| code", head)
    with psycopg.connect(settings.database_url) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.execute("SELECT 1")
        conn.execute("SET LOCAL statement_timeout = '900s'")
        conn.execute(cast(LiteralString, f"CREATE TEMP VIEW iv_control AS {iv_body(CONTROL)}"))
        conn.execute(cast(LiteralString, f"CREATE TEMP VIEW iv_treatment AS {iv_body(TREATMENT)}"))

        # 1. Wiring.
        if _columns(conn, "pg_temp.iv_control") != _columns(conn, "pg_temp.iv_treatment"):
            failures.append("wiring: column lists differ")
        ctl, trt = _rows(conn, "SELECT * FROM iv_control"), _rows(conn, "SELECT * FROM iv_treatment")
        if set(ctl) != set(trt):
            failures.append(f"wiring: id sets differ by {len(set(ctl) ^ set(trt))}")
        applied_row = conn.execute(
            "SELECT count(*) FROM schema_migrations WHERE filename = %s", (TREATMENT.name,)
        ).fetchone()
        applied = bool(applied_row and applied_row[0])
        deployed = _rows(conn, "SELECT * FROM public.instrument_valuation")
        if deployed != (trt if applied else ctl):
            failures.append(f"wiring: deployed view differs from the {'treatment' if applied else 'control'} arm")
        print(f"1. ids {len(trt)} | sql/525 applied {applied}")

        # 2. The oracle, from the sources.
        currency = {int(r[0]): r[1] for r in conn.execute("SELECT instrument_id, currency FROM instruments")}
        ttm = {
            int(r[0]): (r[1], r[2])
            for r in conn.execute("SELECT instrument_id, ttm_end, shareholders_equity_end FROM financial_periods_ttm")
        }
        snapshot = {
            int(r[0]): r[1]
            for r in conn.execute(
                "SELECT DISTINCT ON (instrument_id) instrument_id, as_of_date FROM financial_periods_ttm_history "
                "ORDER BY instrument_id, as_of_date DESC"
            )
        }
        refused: dict[str, Counter[str]] = {"usd": Counter(), "age": Counter()}
        rows_by: dict[str, set[int]] = {"usd": set(), "age": set(), "returns": set()}
        for iid, c in ctl.items():
            t = trt.get(iid)
            if t is None:
                continue
            flow_end = ttm.get(iid, (None, None))[0] if c["is_complete_ttm"] else snapshot.get(iid)
            usd = currency.get(iid) == "USD"
            fresh = _within(c["session"], flow_end)
            expected = dict(c)
            for col in CAP_COLUMNS:
                if not (usd and fresh):
                    expected[col] = None
                    if c[col] is not None:
                        guard = "usd" if not usd else "age"
                        refused[guard][col] += 1
                        rows_by[guard].add(iid)
            equity_end = ttm.get(iid, (None, None))[1]
            if not fresh:
                expected["roa"] = None
            if not (fresh and _within(c["session"], equity_end)):
                expected["roe"] = None
            for col in RETURN_COLUMNS:
                if c[col] is not None and expected[col] is None:
                    refused["age"][col] += 1
                    rows_by["returns"].add(iid)
            diff = [k for k in c if expected[k] != t[k]]
            if diff:
                failures.append(f"oracle: {iid} differs from the oracle on {diff}")
        changed = {iid for iid in ctl if ctl[iid] != trt.get(iid)}
        print(
            f"2. rows changed {len(changed)} | refused by currency {len(rows_by['usd'])}, by age "
            f"{len(rows_by['age'])}, roe/roa by age {len(rows_by['returns'])}"
        )

        # 3. Counts.
        published = sum(1 for r in ctl.values() if r["market_cap_live"] is not None)
        by_currency = Counter(str(currency.get(i)) for i, r in ctl.items() if r["market_cap_live"] is not None)
        print(f"3. control rows with a published cap {published}; their trading currency: {dict(by_currency)}")
        for guard in ("usd", "age"):
            print(f"   cells refused by {guard}: {dict(refused[guard]) or 'none'}")
        ages = sorted(
            (c["session"] - (ttm.get(i, (None, None))[0] if c["is_complete_ttm"] else snapshot.get(i))).days
            for i, c in ctl.items()
            if c["market_cap_live"] is not None
            and c["session"] is not None
            and (ttm.get(i, (None, None))[0] if c["is_complete_ttm"] else snapshot.get(i)) is not None
        )
        if ages:
            print(f"   cap-published rows: flows' period end to session, days: min {ages[0]}, max {ages[-1]}")
        for iid in sorted(changed)[:40]:
            c = ctl[iid]
            sym = conn.execute("SELECT symbol FROM instruments WHERE instrument_id = %s", (iid,)).fetchone()
            flow_end = ttm.get(iid, (None, None))[0] if c["is_complete_ttm"] else snapshot.get(iid)
            print(
                f"   {sym[0] if sym else iid:<10} {currency.get(iid)!s:<5} session {c['session']} flow end {flow_end} "
                f"equity end {ttm.get(iid, (None, None))[1]} arm {'complete' if c['is_complete_ttm'] else 'legacy'}"
            )

        # 4. Latency.
        ids = sorted(trt)[:: max(1, len(trt) // 50)][:50]
        params = [{"id": i} for i in ids]
        one = {
            arm: _median(conn, f"SELECT * FROM iv_{arm} WHERE instrument_id = %(id)s", params)
            for arm in ("control", "treatment")
        }
        bulk = {arm: _median(conn, f"SELECT * FROM iv_{arm}", [{}]) for arm in ("control", "treatment")}
        for name, m in (("50 single reads", one), ("bulk read", bulk)):
            print(f"4. {name}: control {m['control']:.3f}s, treatment {m['treatment']:.3f}s")
            if m["treatment"] > 2 * m["control"]:
                failures.append(f"latency: {name} treatment over 2x control")
        plan = conn.execute("EXPLAIN (ANALYZE) SELECT * FROM iv_treatment WHERE instrument_id = %(id)s", params[0])
        print("  ", [str(r[0]).strip() for r in plan.fetchall() if "JIT" in str(r[0]) or "Execution" in str(r[0])])

        # 5. The unit check.
        mapped = sorted(set(_TAG_TO_COLUMN) | RAW_ONLY_CONCEPTS)
        groups = conn.execute(
            "SELECT concept, unit, count(*), count(DISTINCT instrument_id) FROM financial_facts_raw "
            "WHERE concept = ANY(%s) GROUP BY concept, unit ORDER BY concept, unit",
            (mapped,),
        ).fetchall()
        day = date(2000, 1, 1)
        misfit = [
            g
            for g in groups
            if not _fact_unit_fits_column(
                FactRow(g[0], g[1], None, day, Decimal(0), None, "10-K", 2000, "FY", "x", day), "USD"
            )
        ]
        total = sum(int(g[2]) for g in groups)
        print(f"5. mapped facts {total} in {len(groups)} (concept, unit) groups; refused by the unit check:")
        for g in misfit:
            print(f"   {g[0]} [{g[1]}]: {g[2]} facts, {g[3]} instruments")
        if not misfit:
            print("   none")

        # 6. Panel.
        with conn.cursor(row_factory=dict_row) as cur:
            panel = cur.execute(
                "SELECT instrument_id, symbol FROM instruments WHERE symbol = ANY(%s) ORDER BY symbol", (list(PANEL),)
            ).fetchall()
        print("6. panel (symbol, session, pe/ev_ebitda/roe control -> treatment):")
        for p in panel:
            c, t = ctl.get(p["instrument_id"]), trt.get(p["instrument_id"])
            if c is None or t is None:
                print(f"   {p['symbol']}: no valuation row")
                continue
            print(
                f"   {p['symbol']:<5} {c['session']} {c['pe_ratio']}/{c['ev_ebitda']}/{c['roe']} -> "
                f"{t['pe_ratio']}/{t['ev_ebitda']}/{t['roe']}"
            )
        conn.rollback()

    for f in failures[:50]:
        print("FAIL", f)
    print("RESULT", "FAIL" if failures else "PASS", f"({len(failures)} failures)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
