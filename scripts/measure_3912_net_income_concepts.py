"""#3912 premise: which concept each NULL-``net_income`` window quarter's filer used for the quarter's net income.

Read-only. The population is every complete-TTM row of ``financial_periods_ttm`` whose ``net_income_ttm`` is NULL;
"the window" is sql/512's (latest four deduplicated normalized quarters, adjacent within 330 days). For every window
quarter whose stored ``net_income`` is NULL, the filer's ``CIK##########.json`` in ``companyfacts.zip`` is read and each
candidate concept is classified at that quarter's period end, over USD duration facts in a
``FUNDAMENTALS_FORMS`` filing only (DEF 14A pay-versus-performance facts excluded):

- ``discrete``: a fact ending on the period end with a 80..100-day duration;
- ``ytd``: no discrete fact, but one ending on the period end with a longer duration (decumulable);
- absent otherwise.

Also reported: whether ``financial_facts_raw`` holds a ``NetIncomeLoss`` row ending on the period end (so a NULL beside
a stored raw fact is a normalizer drop, not a concept gap), and every other us-gaap concept whose name contains
``NetIncome``/``ProfitLoss`` with a fact at that end, by quarter count (the discovery list).

    PYTHONPATH=. uv run python scripts/measure_3912_net_income_concepts.py \\
        --companyfacts ~/Library/Application\\ Support/eBull/sec/bulk/companyfacts.zip > .scratch/m3912.txt
"""

from __future__ import annotations

import argparse
import hashlib
import json
import zipfile
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

from app.config import settings
from app.services.fundamentals import FUNDAMENTALS_FORMS

#: Candidate replacements, in the order the ticket names them, then the IFRS pair foreign filers use.
CANDIDATES: tuple[tuple[str, str], ...] = (
    ("us-gaap", "NetIncomeLoss"),
    ("us-gaap", "ProfitLoss"),
    ("us-gaap", "NetIncomeLossAvailableToCommonStockholdersBasic"),
    ("us-gaap", "NetIncomeLossAvailableToCommonStockholdersDiluted"),
    ("us-gaap", "IncomeLossFromContinuingOperations"),
    ("us-gaap", "NetIncomeLossAttributableToParentDiluted"),
    ("ifrs-full", "ProfitLoss"),
    ("ifrs-full", "ProfitLossAttributableToOwnersOfParent"),
)

_POPULATION = """
WITH deduped AS (
    SELECT DISTINCT ON (instrument_id, period_end_date) *
    FROM financial_periods
    WHERE period_type IN ('Q1','Q2','Q3','Q4') AND superseded_at IS NULL AND normalization_status = 'normalized'
    ORDER BY instrument_id, period_end_date, filed_date DESC NULLS LAST
), ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY instrument_id ORDER BY period_end_date DESC) AS rn FROM deduped
)
SELECT t.instrument_id, i.symbol, ei.identifier_value AS cik, r.period_end_date, r.period_type, r.net_income,
       r.eps_diluted, r.shares_diluted
FROM financial_periods_ttm t
JOIN instruments i USING (instrument_id)
LEFT JOIN LATERAL (
    SELECT MIN(e.identifier_value) AS identifier_value FROM external_identifiers e
    WHERE e.instrument_id = t.instrument_id AND e.provider = 'sec' AND e.identifier_type = 'cik'
) ei ON TRUE
JOIN ranked r ON r.instrument_id = t.instrument_id AND r.rn <= 4
WHERE t.is_complete_ttm AND t.net_income_ttm IS NULL
ORDER BY i.symbol, r.period_end_date
"""

_RAW_NI = """
SELECT DISTINCT instrument_id, period_end FROM financial_facts_raw
WHERE concept = 'NetIncomeLoss' AND taxonomy = 'us-gaap' AND instrument_id = ANY(%s)
"""


def _sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _duration_facts(payload: dict[str, Any]) -> dict[tuple[str, str], dict[str, int]]:
    """``(taxonomy, concept) -> {end_iso: longest-wins duration class}``; 1 = discrete, 2 = ytd."""
    out: dict[tuple[str, str], dict[str, int]] = defaultdict(dict)
    for taxonomy, concepts in (payload.get("facts") or {}).items():
        for concept, body in concepts.items():
            for unit, facts in (body.get("units") or {}).items():
                if unit != "USD":
                    continue
                for f in facts:
                    if f.get("form") not in FUNDAMENTALS_FORMS or not f.get("start") or not f.get("end"):
                        continue
                    days = (date.fromisoformat(f["end"]) - date.fromisoformat(f["start"])).days
                    cls = 1 if 80 <= days <= 100 else 2 if days > 100 else 0
                    if cls:
                        prev = out[(taxonomy, concept)].get(f["end"])
                        out[(taxonomy, concept)][f["end"]] = cls if prev is None else min(prev, cls)
    return out


def _discrete_values(payload: dict[str, Any]) -> dict[tuple[str, str], dict[str, Decimal]]:
    """``(taxonomy, concept) -> {end_iso: value}`` over 80..100-day USD facts; the latest filed wins."""
    best: dict[tuple[str, str, str], tuple[str, Decimal]] = {}
    for taxonomy, concepts in (payload.get("facts") or {}).items():
        for concept, body in concepts.items():
            for f in (body.get("units") or {}).get("USD", []):
                if f.get("form") not in FUNDAMENTALS_FORMS or not f.get("start") or not f.get("end"):
                    continue
                if not 80 <= (date.fromisoformat(f["end"]) - date.fromisoformat(f["start"])).days <= 100:
                    continue
                key = (taxonomy, concept, f["end"])
                if key not in best or f.get("filed", "") >= best[key][0]:
                    best[key] = (f.get("filed", ""), Decimal(str(f["val"])))
    out: dict[tuple[str, str], dict[str, Decimal]] = defaultdict(dict)
    for (t, c, end), (_, v) in best.items():
        out[(t, c)][end] = v
    return out


#: Value candidates checked against the quarter's own ``eps_diluted × shares_diluted`` (the per-share proxy).
_NCI = ("us-gaap", "NetIncomeLossAttributableToNoncontrollingInterest")
VALUE_CANDIDATES: tuple[str, ...] = (
    "ProfitLoss",
    "ProfitLoss - NCI",
    "NetIncomeLossAvailableToCommonStockholdersBasic",
    "NetIncomeLossAvailableToCommonStockholdersDiluted",
)


#: The chain the findings evaluate: parent NI, then NI to common (basic), then consolidated (NCI to subtract).
CHAIN: tuple[str, ...] = ("NetIncomeLoss", "NetIncomeLossAvailableToCommonStockholdersBasic", "ProfitLoss")


def _candidate_value(name: str, vals: dict[tuple[str, str], dict[str, Decimal]], end: str) -> Decimal | None:
    if name == "ProfitLoss - NCI":
        pl = vals.get(("us-gaap", "ProfitLoss"), {}).get(end)
        return None if pl is None else pl - vals.get(_NCI, {}).get(end, Decimal(0))
    return vals.get(("us-gaap", name), {}).get(end)


def _agreement(value: Decimal, proxy: Decimal) -> str:
    if proxy == 0:
        return "proxy 0"
    err = abs(value / proxy - 1)
    return "within 2%" if err <= Decimal("0.02") else "within 10%" if err <= Decimal("0.10") else "outside 10%"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--companyfacts", type=Path, help="omit to print the DB-only half")
    args = parser.parse_args()

    with psycopg.connect(settings.database_url) as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SET statement_timeout = '120s'")
        rows = cur.execute(_POPULATION).fetchall()
        ids = sorted({r["instrument_id"] for r in rows})
        raw_ni = {(r["instrument_id"], r["period_end"]) for r in cur.execute(_RAW_NI, (ids,)).fetchall()}

    by_inst: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_inst[r["instrument_id"]].append(r)
    null_q = [r for r in rows if r["net_income"] is None]
    print(f"population: {len(by_inst)} instruments, {len(rows)} window quarters, {len(null_q)} with net_income NULL")
    per_inst = Counter(sum(1 for q in v if q["net_income"] is None) for v in by_inst.values())
    print(f"NULL quarters per instrument: {dict(sorted(per_inst.items()))}")
    print(f"instruments with no SEC CIK: {sum(1 for v in by_inst.values() if not v[0]['cik'])}")
    stored = [q for q in null_q if (q["instrument_id"], q["period_end_date"]) in raw_ni]
    print(f"NULL quarters with a NetIncomeLoss row in financial_facts_raw at that end: {len(stored)}")
    stored_symbols = sorted({q["symbol"] for q in stored})
    print(f"   instruments: {len({q['instrument_id'] for q in stored})}; e.g. {stored_symbols[:20]}")
    print(f"NULL quarters by period_type: {dict(Counter(q['period_type'] for q in null_q))}")
    print(
        f"NULL quarters with eps_diluted and shares_diluted populated: "
        f"{sum(1 for q in null_q if q['eps_diluted'] is not None and q['shares_diluted'])}"
    )
    if args.companyfacts is None:
        return
    print(f"companyfacts.zip sha256 {_sha256(args.companyfacts)}")

    per_quarter: Counter[str] = Counter()
    cand_cls: dict[str, Counter[str]] = {f"{t}:{c}": Counter() for t, c in CANDIDATES}
    discovery: Counter[str] = Counter()
    first_hit: Counter[str] = Counter()
    inst_cover: Counter[str] = Counter()
    examples: dict[str, list[str]] = defaultdict(list)
    agree: dict[str, Counter[str]] = {n: Counter() for n in VALUE_CANDIDATES}
    nci_nonzero = 0
    none_years: Counter[int] = Counter()
    outliers: dict[str, list[str]] = defaultdict(list)
    chain_cover: Counter[str] = Counter()

    with zipfile.ZipFile(args.companyfacts) as zf:
        names = set(zf.namelist())
        for iid, quarters in sorted(by_inst.items(), key=lambda kv: kv[1][0]["symbol"]):
            nulls = [q for q in quarters if q["net_income"] is None]
            cik = quarters[0]["cik"]
            entry = f"CIK{int(cik):010d}.json" if cik and cik.isdigit() else None
            if entry is None or entry not in names:
                per_quarter["no companyfacts entry"] += len(nulls)
                inst_cover["no companyfacts entry"] += 1
                continue
            payload = json.loads(zf.read(entry))
            facts = _duration_facts(payload)
            vals = _discrete_values(payload)
            inst_first: set[str] = set()
            for q in nulls:
                end = q["period_end_date"].isoformat()
                if (iid, q["period_end_date"]) in raw_ni:
                    per_quarter["NetIncomeLoss stored raw at this end"] += 1
                hit = None
                for t, c in CANDIDATES:
                    cls = facts.get((t, c), {}).get(end)
                    key = f"{t}:{c}"
                    cand_cls[key]["discrete" if cls == 1 else "ytd" if cls == 2 else "absent"] += 1
                    if cls and hit is None:
                        hit = key
                first_hit[hit or "none of the candidates"] += 1
                if hit is None:
                    none_years[q["period_end_date"].year] += 1
                if vals.get(_NCI, {}).get(end):
                    nci_nonzero += 1
                if q["eps_diluted"] is not None and q["shares_diluted"]:
                    proxy = q["eps_diluted"] * q["shares_diluted"]
                    for n in VALUE_CANDIDATES:
                        v = _candidate_value(n, vals, end)
                        verdict = "no discrete fact" if v is None else _agreement(v, proxy)
                        agree[n][verdict] += 1
                        if verdict == "outside 10%" and len(outliers[n]) < 10:
                            outliers[n].append(f"{q['symbol']} {end} {v / proxy if proxy else None:.3f}")
                inst_first.add(hit or "none")
                if len(examples[hit or "none"]) < 8:
                    examples[hit or "none"].append(f"{q['symbol']} {end} {q['period_type']}")
                for (t, c), ends in facts.items():
                    if end in ends and ("NetIncome" in c or "ProfitLoss" in c):
                        discovery[f"{t}:{c}"] += 1
            inst_cover[" + ".join(sorted(inst_first))] += 1
            covered = [
                any(facts.get(("us-gaap", c), {}).get(q["period_end_date"].isoformat()) for c in CHAIN) for q in nulls
            ]
            chain_cover["every NULL quarter" if all(covered) else "some" if any(covered) else "none"] += 1

    print("\nper NULL quarter:")
    for k, n in per_quarter.most_common():
        print(f"   {k}: {n}")
    print("\ncandidate concept at the NULL quarter's end (discrete / ytd / absent):")
    for k, c in cand_cls.items():
        print(f"   {k}: discrete {c['discrete']} ytd {c['ytd']} absent {c['absent']}")
    print("\nfirst candidate present (in list order), per NULL quarter:")
    for k, n in first_hit.most_common():
        print(f"   {k}: {n}   e.g. {', '.join(examples[k if k != 'none of the candidates' else 'none'])}")
    print("\nper instrument, the set of first hits over its NULL quarters:")
    for k, n in inst_cover.most_common():
        print(f"   {k}: {n}")
    print("\nNULL quarters with a non-zero discrete NetIncomeLossAttributableToNoncontrollingInterest:", nci_nonzero)
    print(f"'none of the candidates' quarters by period-end year: {dict(sorted(none_years.items()))}")
    print("\nvalue agreement with eps_diluted x shares_diluted (NULL quarters with both populated):")
    for n, c in agree.items():
        print(f"   {n}: {dict(c.most_common())}")
        if outliers[n]:
            print(f"      outside 10% e.g. (value / proxy): {', '.join(outliers[n])}")
    print(f"\ninstruments whose NULL quarters carry a CHAIN fact (discrete or ytd): {dict(chain_cover.most_common())}")
    print("\ndiscovery: every NetIncome/ProfitLoss concept with a fact at a NULL quarter's end, by quarter count:")
    for k, n in discovery.most_common(40):
        print(f"   {k}: {n}")


if __name__ == "__main__":
    main()
