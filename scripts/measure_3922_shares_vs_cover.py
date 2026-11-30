"""#3922: balance-sheet ``CommonStockSharesOutstanding`` against the cover-page count, full population.

Read-only, one REPEATABLE READ snapshot over ``financial_facts_raw``.

For every filing, the "balance count" is the filing's own ``CommonStockSharesOutstanding`` instant, unit ``shares``,
at the latest period end that filing tags on the concept (P). The "cover count" is the same filing's
``EntityCommonStockSharesOutstanding`` (date C). The "previous cover" is the issuer's cover count from the latest
earlier-filed accession whose cover date is on or before P.

Shares outstanding move only by issuance and buyback. Between the previous cover date and C, the net of those moves is
the difference of the two cover counts, and P lies between those two dates, so a count that moved one way across the
window sits inside the bracket [min, max] of the two cover counts. A count can leave the bracket only if the issuer
both issued and bought back inside the window. "Excess" is how far the balance count sits outside that bracket, as a
fraction of the nearer bracket bound (``cover_bracket_excess``). The normaliser (``_share_counts_contradicting_cover``)
drops a count whose excess passes ``COVER_BRACKET_EXCESS_BOUND``; section 3 checks that the code drops exactly the
filings this script counts past it.

A filing whose count at P is the only mapped fact it tags at P is left out, as the normaliser leaves it (dropping it
would move the filing's period). Filings with more than one cover value (several classes) or more than one balance
value at P are counted and left out.

Prints:

1. filings by outcome: no balance count, no cover, several cover values, several balance values, no previous cover,
   compared;
2. compared filings by excess band (inside, <= 0.5%, <= 1%, <= 2%, <= 5%, > 5%), and how many in each band repeat a
   balance count the issuer filed at a different, earlier period end (the stale-copy signature MTD shows);
3. issuers with at least one filing past each excess threshold, and issuers whose latest normalized quarter row
   (the row ``financial_periods_ttm`` reads) stores a refuted balance count; the code's own refutation count;
4. in the > 1% band, how often the cover is dated at P itself (C == P);
5. the 40 largest-excess filings, with MTD's filings in full;
6. every 20th filing (by symbol, filed date) in each band from 0.5% to 5%.

    PYTHONPATH=. uv run python scripts/measure_3922_shares_vs_cover.py
"""

from __future__ import annotations

import subprocess
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import psycopg
from psycopg.rows import dict_row

from app.config import settings
from app.services.fundamentals import (
    _TAG_TO_COLUMN,
    COVER_BRACKET_EXCESS_BOUND,
    FactRow,
    _share_counts_contradicting_cover,
    cover_bracket_excess,
)

_FACTS_SQL = """
SELECT f.instrument_id, i.symbol, f.concept, f.unit, f.period_start, f.period_end, f.val, f.frame,
       f.accession_number, f.filed_date, f.form_type, f.fiscal_year, f.fiscal_period
FROM financial_facts_raw f
JOIN instruments i USING (instrument_id)
WHERE f.concept IN ('CommonStockSharesOutstanding', 'EntityCommonStockSharesOutstanding')
  AND f.unit = 'shares' AND f.period_start IS NULL AND f.fiscal_year IS NOT NULL AND f.fiscal_period IS NOT NULL
"""

# One mapped fact per (filing, date) where the filing also tags a balance count: the normaliser's "another mapped fact
# at P" gate, fed to the code's check as real facts.
_OTHER_SQL = """
SELECT DISTINCT ON (o.instrument_id, o.accession_number, o.period_end)
       o.instrument_id, o.concept, o.unit, o.period_start, o.period_end, o.val, o.frame, o.accession_number,
       o.filed_date, o.form_type, o.fiscal_year, o.fiscal_period
FROM financial_facts_raw o
WHERE o.concept = ANY(%(concepts)s) AND o.fiscal_year IS NOT NULL AND o.fiscal_period IS NOT NULL
  AND EXISTS (SELECT 1 FROM financial_facts_raw b
              WHERE b.instrument_id = o.instrument_id AND b.accession_number = o.accession_number
                AND b.period_end = o.period_end AND b.concept = 'CommonStockSharesOutstanding')
ORDER BY o.instrument_id, o.accession_number, o.period_end, o.concept
"""

# The latest normalized quarter per instrument, under financial_periods_ttm's dedup (latest filed wins per end).
_LATEST_Q_SQL = """
SELECT DISTINCT ON (instrument_id) instrument_id, period_end_date, shares_outstanding, source_ref
FROM financial_periods
WHERE period_type IN ('Q1','Q2','Q3','Q4') AND superseded_at IS NULL AND normalization_status = 'normalized'
ORDER BY instrument_id, period_end_date DESC, filed_date DESC NULLS LAST
"""

_BANDS = (Decimal(0), Decimal("0.005"), Decimal("0.01"), Decimal("0.02"), Decimal("0.05"))


def band(x: Decimal) -> str:
    if x == 0:
        return "inside"
    for b in _BANDS[1:]:
        if x <= b:
            return f"<={b * 100}%"
    return ">5%"


def main() -> None:
    head = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    print(f"#3922 balance count vs cover count; {datetime.now(UTC):%Y-%m-%d %H:%MZ}; code {head}")
    with psycopg.connect(settings.database_url) as conn:
        conn.read_only = True
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SET LOCAL statement_timeout = '1800s'")
            facts = cur.execute(_FACTS_SQL).fetchall()
            mapped = sorted(c for c in _TAG_TO_COLUMN if c != "CommonStockSharesOutstanding")
            others = cur.execute(_OTHER_SQL, {"concepts": mapped}).fetchall()
            latest_q = {r["instrument_id"]: r for r in cur.execute(_LATEST_Q_SQL).fetchall()}
    print(f"facts read: {len(facts)}; other mapped facts at a count's date: {len(others)}")
    other_ends = {(o["instrument_id"], o["accession_number"], o["period_end"]) for o in others}

    # (instrument, accession) -> filing; balance values by period end, cover values with dates.
    filings: dict[tuple[int, str], dict[str, Any]] = {}
    for f in facts:
        key = (f["instrument_id"], f["accession_number"])
        rec = filings.setdefault(
            key,
            {
                "symbol": f["symbol"],
                "filed": f["filed_date"],
                "form": f["form_type"],
                "bal": defaultdict(set),
                "cov": [],
            },
        )
        if f["concept"] == "CommonStockSharesOutstanding":
            rec["bal"][f["period_end"]].add(f["val"])
        else:
            rec["cov"].append((f["period_end"], f["val"]))

    by_issuer: dict[int, list[tuple[str, dict[str, Any]]]] = defaultdict(list)
    for (iid, acc), rec in filings.items():
        by_issuer[iid].append((acc, rec))

    outcome: Counter[str] = Counter()
    compared: list[dict[str, Any]] = []
    for iid, recs in by_issuer.items():
        recs.sort(key=lambda t: (t[1]["filed"], t[0]))
        # Every single-valued cover with its filed date and accession, for the previous-cover lookup.
        covers = [(rec["filed"], acc, *max(rec["cov"])) for acc, rec in recs if len({v for _, v in rec["cov"]}) == 1]
        # Balance values the issuer filed, by value -> earliest (filed, period end), for the stale-copy signature.
        seen: dict[Decimal, list[tuple[date, date]]] = defaultdict(list)
        for acc, rec in recs:
            for end, vals in rec["bal"].items():
                for v in vals:
                    seen[v].append((rec["filed"], end))
        for acc, rec in recs:
            if not rec["bal"]:
                outcome["no balance count"] += 1
                continue
            p = max(rec["bal"])
            if len(rec["bal"][p]) > 1:
                outcome["several balance values at P"] += 1
                continue
            [v] = rec["bal"][p]
            if (iid, acc, p) not in other_ends:
                outcome["no other mapped fact at P"] += 1
                continue
            cov_vals = {val for _, val in rec["cov"]}
            if not cov_vals:
                outcome["no cover"] += 1
                continue
            if len(cov_vals) > 1:
                outcome["several cover values"] += 1
                continue
            c_date, c = max(rec["cov"])
            prev = [x for x in covers if (x[0], x[1]) < (rec["filed"], acc) and x[2] <= p]
            if not prev:
                outcome["no previous cover"] += 1
                continue
            _, _, prev_date, prev_c = max(prev, key=lambda x: (x[2], x[0], x[1]))
            if c <= 0 or v <= 0 or prev_c <= 0:
                outcome["non-positive count"] += 1
                continue
            excess = cover_bracket_excess(v, prev_c, c)
            stale = any(fd < rec["filed"] and end != p for fd, end in seen[v])
            outcome["compared"] += 1
            compared.append(
                {
                    "iid": iid,
                    "symbol": rec["symbol"],
                    "acc": acc,
                    "form": rec["form"],
                    "filed": rec["filed"],
                    "p": p,
                    "v": v,
                    "c_date": c_date,
                    "c": c,
                    "prev_date": prev_date,
                    "prev_c": prev_c,
                    "excess": excess,
                    "stale": stale,
                }
            )

    print("\n1. filings by outcome:")
    for k, n in sorted(outcome.items()):
        print(f"   {k:30} {n}")

    print("\n2. compared filings by excess band (all; repeating an earlier-filed count at another period end):")
    bands: Counter[str] = Counter()
    stale_bands: Counter[str] = Counter()
    for r in compared:
        bands[band(r["excess"])] += 1
        stale_bands[band(r["excess"])] += r["stale"]
    for k in ["inside", "<=0.500%", "<=1.00%", "<=2.00%", "<=5.00%", ">5%"]:
        print(f"   {k:10} {bands[k]:7} stale {stale_bands[k]}")

    print("\n3. issuers past each threshold (any filing; latest stored quarter row carrying the refuted count):")
    for t in _BANDS[1:]:
        hit = [r for r in compared if r["excess"] > t]
        issuers = {r["iid"] for r in hit}
        stored = set()
        for r in hit:
            q = latest_q.get(r["iid"])
            if (
                q
                and q["period_end_date"] == r["p"]
                and q["shares_outstanding"] == r["v"]
                and r["acc"] in (q["source_ref"] or "")
            ):
                stored.add(r["iid"])
        print(
            f"   excess > {t * 100}%: filings {len(hit)}, issuers {len(issuers)},"
            f" latest quarter stores it {len(stored)}"
        )
    print(f"   issuers compared: {len({r['iid'] for r in compared})}")
    by_iid: dict[int, list[FactRow]] = defaultdict(list)
    for f in [*facts, *others]:
        by_iid[f["instrument_id"]].append(
            FactRow(
                concept=f["concept"],
                unit=f["unit"],
                period_start=f["period_start"],
                period_end=f["period_end"],
                val=f["val"],
                frame=f["frame"],
                form_type=f["form_type"],
                fiscal_year=f["fiscal_year"],
                fiscal_period=f["fiscal_period"],
                accession_number=f["accession_number"],
                filed_date=f["filed_date"],
            )
        )
    code_hits = {
        (iid, rows[i].accession_number) for iid, rows in by_iid.items() for i in _share_counts_contradicting_cover(rows)
    }
    script_hits = {(r["iid"], r["acc"]) for r in compared if r["excess"] > COVER_BRACKET_EXCESS_BOUND}
    print(
        f"   the normaliser drops {len(code_hits)} filings' counts (bound {COVER_BRACKET_EXCESS_BOUND});"
        f" equal to this script's set: {code_hits == script_hits}"
    )

    print("\n4. excess > 1%: cover dated at P:")
    big = [r for r in compared if r["excess"] > Decimal("0.01")]
    print(f"   {dict(Counter(r['c_date'] == r['p'] for r in big))}")

    print(
        "\n5. largest excess (symbol, form, accession, filed, P, balance, cover date, cover, prev date, prev, excess,"
        " stale):"
    )

    def line(r: dict[str, Any]) -> str:
        return (
            f"   {r['symbol']:8} {r['form']:6} {r['acc']} {r['filed']} {r['p']} {r['v']:.0f} {r['c_date']} {r['c']:.0f}"
            f" {r['prev_date']} {r['prev_c']:.0f} {r['excess']:.4f} {r['stale']}"
        )

    for r in sorted(compared, key=lambda r: r["excess"], reverse=True)[:40]:
        print(line(r))
    print("   MTD:")
    for r in sorted((r for r in compared if r["symbol"] == "MTD"), key=lambda r: r["filed"]):
        print(line(r))

    print("\n6. every 20th filing per band:")
    for k in ["<=1.00%", "<=2.00%", "<=5.00%"]:
        print(f"   {k}:")
        for r in sorted((r for r in compared if band(r["excess"]) == k), key=lambda r: (r["symbol"], r["filed"]))[::20]:
            print(line(r))


if __name__ == "__main__":
    main()
