"""Full-population A/B for #3854: Form 3/4/5 an instrument's company filed as reporting owner of ANOTHER issuer.

Read-only.

Runs the real insider writer router (``resolve_insider_writer_routing``) on EVERY live ``insider_filings`` row with an
issuer CIK, inside one REPEATABLE READ snapshot, with the row's stored instrument as the discovery instrument, which
is what a ``sec_rebuild`` re-drain passes. Base arm = the pre-#3854 router: identical except ``is_foreign`` is never
set, so such a row kept its discovery linkage. A foreign row is what the re-drain retires
(``retire_foreign_insider_filing``): its child rows, live observations and ownership filing_events bindings go.

Gates (non-zero exit on any failure):
  * errors = 0;
  * on every row, the new router's entity instrument and mislink verdict equal the base arm's (only ``is_foreign``
    may change);
  * independent check of every foreign row in SQL: the issuer CIK is on no ``external_identifiers`` sec/cik row, the
    stored instrument has an SEC CIK of its own, and the issuer CIK is not in its ``instrument_cik_history``.

Reported: foreign filings by form and by stored instrument, with the transactions, holdings, live observations and
filing_events bindings the re-drain removes; the default panel (AAPL GME MSFT JPM HD) and the ticket's symbols; and
the ticket's mismatch query (issuer CIK vs the instrument's primary CIK on Form 4/4A transactions) now and after.

Usage: ``PYTHONPATH=. uv run python -m scripts.ab_3854_foreign_issuer_routing [--out PATH]``
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from typing import Any, LiteralString

import psycopg

from app.config import settings
from app.db.snapshot import snapshot_read
from app.services.sec_identity import resolve_insider_writer_routing
from scripts._dev_guard import assert_dev_environment

_PANEL = ("AAPL", "GME", "MSFT", "JPM", "HD", "BAC", "KKR", "HOOD", "BX", "BLK", "PLTR", "AGO", "XOM", "CLBK", "XPRO")

_INDEPENDENT_FOREIGN = """
SELECT f.accession_number
FROM insider_filings f
WHERE NOT f.is_tombstone
  AND f.issuer_cik ~ '^\\s*[0-9]{1,10}\\s*$'
  AND NOT EXISTS (SELECT 1 FROM external_identifiers x
                  WHERE x.provider = 'sec' AND x.identifier_type = 'cik'
                    AND x.identifier_value = lpad(btrim(f.issuer_cik), 10, '0'))
  AND EXISTS (SELECT 1 FROM external_identifiers x
              WHERE x.provider = 'sec' AND x.identifier_type = 'cik' AND x.instrument_id = f.instrument_id)
  AND NOT EXISTS (SELECT 1 FROM instrument_cik_history h
                  WHERE h.instrument_id = f.instrument_id
                    AND lpad(btrim(h.cik), 10, '0') = lpad(btrim(f.issuer_cik), 10, '0'))
"""

_TICKET_MISMATCH = """
SELECT count(*) FILTER (WHERE ltrim(f.issuer_cik, '0') <> ltrim(x.identifier_value, '0')
                          AND NOT (f.accession_number = ANY(%(foreign)s))),
       count(*) FILTER (WHERE ltrim(f.issuer_cik, '0') <> ltrim(x.identifier_value, '0')),
       count(DISTINCT t.instrument_id) FILTER (WHERE ltrim(f.issuer_cik, '0') <> ltrim(x.identifier_value, '0')
                                                AND NOT (f.accession_number = ANY(%(foreign)s)))
FROM insider_transactions t JOIN insider_filings f USING (accession_number)
JOIN external_identifiers x ON x.instrument_id = t.instrument_id AND x.provider = 'sec'
 AND x.identifier_type = 'cik' AND x.is_primary
WHERE f.document_type IN ('4', '4/A') AND NOT f.is_tombstone
"""

_REMAINING_BY_SYMBOL = """
SELECT i.symbol, count(*)
FROM insider_transactions t JOIN insider_filings f USING (accession_number)
JOIN instruments i ON i.instrument_id = t.instrument_id
JOIN external_identifiers x ON x.instrument_id = t.instrument_id AND x.provider = 'sec'
 AND x.identifier_type = 'cik' AND x.is_primary
WHERE f.document_type IN ('4', '4/A') AND NOT f.is_tombstone
  AND ltrim(f.issuer_cik, '0') <> ltrim(x.identifier_value, '0')
  AND NOT (f.accession_number = ANY(%(foreign)s))
GROUP BY 1 ORDER BY 2 DESC
"""


def _per_accession_counts(conn: psycopg.Connection[Any], sql: LiteralString, accs: list[str]) -> dict[str, int]:
    return {str(a): int(n) for a, n in conn.execute(sql, {"accs": accs})}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/tmp/ab_3854.json")
    args = ap.parse_args()
    assert_dev_environment()
    st: Counter[str] = Counter()
    fails: list[str] = []
    foreign: dict[str, tuple[int, str, str]] = {}
    with psycopg.connect(settings.database_url) as conn, snapshot_read(conn):
        rows = conn.execute(
            """SELECT accession_number, instrument_id, document_type, issuer_cik
               FROM insider_filings WHERE NOT is_tombstone AND issuer_cik IS NOT NULL ORDER BY 1"""
        ).fetchall()
        st["live rows with an issuer CIK"] = len(rows)
        for n, (acc, iid, doc, cik) in enumerate(rows):
            if n % 50000 == 0:
                print("progress", n, len(rows), flush=True)
            try:
                new = resolve_insider_writer_routing(conn, discovery_instrument_id=int(iid), issuer_cik=cik)
            except Exception as exc:  # noqa: BLE001 — counted and gated
                st["errors"] += 1
                fails.append(f"{acc}: {type(exc).__name__}: {exc}")
                continue
            # Base arm: the pre-#3854 router returned the same entity and mislink verdict, never is_foreign.
            moved = new.entity_instrument_id != int(iid) or new.is_mislink or bool(new.sibling_instrument_ids)
            if new.is_foreign and moved:
                fails.append(f"{acc}: foreign verdict moved the entity or carried siblings")
            st[f"mislink (unchanged arm) {new.is_mislink}"] += 1
            if new.is_foreign:
                foreign[str(acc)] = (int(iid), str(doc), str(cik))

        independent = {str(a) for (a,) in conn.execute(_INDEPENDENT_FOREIGN)}
        st["foreign (router)"] = len(foreign)
        st["foreign (independent SQL)"] = len(independent)
        for acc in sorted(set(foreign) ^ independent):
            fails.append(f"{acc}: router and independent SQL disagree (router={acc in foreign})")

        accs = sorted(foreign)
        txns = _per_accession_counts(
            conn,
            """SELECT accession_number, count(*) FROM insider_transactions
               WHERE accession_number = ANY(%(accs)s) GROUP BY 1""",
            accs,
        )
        holds = _per_accession_counts(
            conn,
            """SELECT accession_number, count(*) FROM (
                   SELECT accession_number FROM insider_form4_holdings WHERE accession_number = ANY(%(accs)s)
                   UNION ALL
                   SELECT accession_number FROM insider_initial_holdings WHERE accession_number = ANY(%(accs)s)
               ) h GROUP BY 1""",
            accs,
        )
        obs = _per_accession_counts(
            conn,
            """SELECT source_accession, count(*) FROM ownership_insiders_observations
               WHERE source_accession = ANY(%(accs)s) AND known_to IS NULL GROUP BY 1""",
            accs,
        )
        fes = _per_accession_counts(
            conn,
            """SELECT provider_filing_id, count(*) FROM filing_events
               WHERE provider = 'sec' AND provider_filing_id = ANY(%(accs)s) GROUP BY 1""",
            accs,
        )
        symbols = {int(i): str(s) for i, s in conn.execute("SELECT instrument_id, symbol FROM instruments")}

        by_form: Counter[str] = Counter()
        by_symbol: dict[str, Counter[str]] = defaultdict(Counter)
        for acc, (iid, doc, _cik) in foreign.items():
            by_form[doc] += 1
            c = by_symbol[symbols.get(iid, str(iid))]
            c["filings"] += 1
            c["transactions"] += txns.get(acc, 0)
            c["holdings"] += holds.get(acc, 0)
            c["live observations"] += obs.get(acc, 0)
            c["filing_events"] += fes.get(acc, 0)
        totals: Counter[str] = Counter()
        for c in by_symbol.values():
            totals.update(c)

        now_left, now_all, now_instruments = conn.execute(_TICKET_MISMATCH, {"foreign": accs}).fetchone() or (0, 0, 0)
        remaining = [(str(s), int(n)) for s, n in conn.execute(_REMAINING_BY_SYMBOL, {"foreign": accs})]

    out = {
        "stats": dict(st),
        "foreign by form": dict(by_form),
        "removed totals": dict(totals),
        "panel": {s: dict(by_symbol.get(s, Counter())) for s in _PANEL},
        "by instrument (top 40 by filings)": {
            s: dict(c) for s, c in sorted(by_symbol.items(), key=lambda kv: -kv[1]["filings"])[:40]
        },
        "ticket mismatch query": {
            "transactions now": now_all,
            "transactions after": now_left,
            "instruments after": now_instruments,
            "remaining by symbol": remaining,
        },
        "fails": fails[:50],
    }
    with open(args.out, "w") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(json.dumps(out, indent=2, default=str))
    gates_ok = st["errors"] == 0 and not fails
    print("GATES", "PASS" if gates_ok else "FAIL")
    return 0 if gates_ok else 1


if __name__ == "__main__":
    sys.exit(main())
