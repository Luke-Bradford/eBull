"""#2419 — A/B of option-class recovery in one rolled-back REPEATABLE READ transaction.

Control: ``institutional_holdings`` as it stands. Treatment: derive the class -> underlying pairs from the latest
stored Official List, return the recoverable legacy ``option_pseudo_cusip`` rows to pending (the re-ask), and run the
production option-class sweep (promote + rewash). Nothing commits; ``SELECT 1`` runs first because
``conn.transaction()`` on an idle connection commits (#3893).

Prints, from that one run:

- the derivation population (classes, unique, ambiguous, resolving to an instrument);
- holdings rows lost (must be 0) and gained, by PUT/CALL/EQUITY (EQUITY gained must be 0), distinct filers and
  instruments gained, and the largest gaining instruments;
- the gain side's attribution check: each swept class row's filer-reported issuer name against the instrument it
  landed on, with the lowest-scoring rows listed for inspection.

    PYTHONPATH=. uv run python scripts/ab_2419_option_class_recovery.py [--limit 300]

``--limit`` caps the cusips the sweep promotes (it rewashes one accession each), so a first run stays short.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import psycopg

from app.config import settings
from app.services.cusip_resolver import _normalise_name, _similarity, sweep_resolvable_unresolved_cusips
from app.services.option_class_underlying import store_option_class_underlyings
from app.services.sec_13f_securities_list import (
    STATUS_OPTION_PSEUDO_CUSIP,
    _is_put_call,  # noqa: PLC2701 — the one class discriminator
    derive_option_class_underlyings,
    parse_13f_list,
)

_MIGRATION = Path(__file__).resolve().parent.parent / "sql" / "530_option_class_underlyings.sql"

_KEYS = "SELECT accession_number, instrument_id, COALESCE(is_put_call, 'EQUITY'), filer_id FROM institutional_holdings"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=300)
    args = parser.parse_args()

    with psycopg.connect(settings.database_url) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.execute("SELECT 1")
        conn.execute("SET statement_timeout = '900s'")
        try:
            if conn.execute("SELECT to_regclass('option_class_underlyings')").fetchone() == (None,):
                # The file wraps itself in BEGIN/COMMIT; a COMMIT here would persist the
                # table past the final rollback, so run only its body.
                body = "\n".join(
                    ln for ln in _MIGRATION.read_text().splitlines() if ln.strip().upper() not in ("BEGIN;", "COMMIT;")
                )
                conn.execute(body)  # type: ignore[arg-type] — a fixed repo file, not user input
            year, quarter, payload = conn.execute(
                "SELECT period_year, period_quarter, payload FROM sec_reference_documents "
                "WHERE document_kind='13f_securities_list' ORDER BY 1 DESC, 2 DESC LIMIT 1"
            ).fetchone()  # type: ignore[misc]
            securities = list(parse_13f_list(payload))
            classes = {s.cusip for s in securities if _is_put_call(s)}
            derived = derive_option_class_underlyings(securities)
            store_option_class_underlyings(conn, derived.values(), year=year, quarter=quarter)
            resolving = conn.execute(
                "SELECT count(*) FROM option_class_underlyings o WHERE EXISTS (SELECT 1 FROM external_identifiers x "
                "WHERE x.identifier_value = o.underlying_cusip AND x.identifier_type='cusip' "
                "AND x.provider IN ('sec','openfigi'))"
            ).fetchone()
            print(
                f"list {year}q{quarter}: classes={len(classes)} unique={len(derived)} "
                f"ambiguous_or_unplaced={len(classes) - len(derived)} "
                f"resolving_to_instrument={resolving[0] if resolving else 0}"
            )

            before = set(conn.execute(_KEYS).fetchall())  # type: ignore[arg-type]
            reset = conn.execute(
                """
                UPDATE unresolved_13f_cusips u SET resolution_status = NULL
                 WHERE u.source IS NULL AND u.resolution_status = %s
                   AND EXISTS (SELECT 1 FROM option_class_underlyings o
                                 JOIN external_identifiers x ON x.identifier_value = o.underlying_cusip
                                  AND x.identifier_type='cusip' AND x.provider IN ('sec','openfigi')
                                WHERE o.option_cusip = u.cusip AND NOT o.disputed)
                """,
                (STATUS_OPTION_PSEUDO_CUSIP,),
            ).rowcount
            report = sweep_resolvable_unresolved_cusips(conn, limit=args.limit, via_option_class=True)
            print(f"reset to pending: {reset}; sweep: {report}")
            after = set(conn.execute(_KEYS).fetchall())  # type: ignore[arg-type]

            lost, gained = before - after, after - before
            print(f"holdings rows: before={len(before)} after={len(after)} lost={len(lost)} gained={len(gained)}")
            print("gained by exposure:", dict(Counter(k[2] for k in gained)), "(EQUITY must be 0)")
            print(
                "distinct filers gained:",
                len({k[3] for k in gained}),
                "distinct instruments gained:",
                len({k[1] for k in gained}),
            )
            per_instrument = Counter(k[1] for k in gained)
            names = dict(
                conn.execute(
                    "SELECT instrument_id, symbol FROM instruments WHERE instrument_id = ANY(%s)",
                    (list(per_instrument),),
                ).fetchall()
            )
            print("top gaining instruments:", [(names.get(i), n) for i, n in per_instrument.most_common(10)])

            # The rewash defers an accession while ANY of its CUSIPs is unresolved, so the sweep above can land
            # nothing on a filing with other gaps. This arm measures what the recovered rows ARE: every option-class
            # row in the stored bodies of the accessions the legacy rows came from, through the production resolver.
            from app.providers.implementations.sec_13f import parse_infotable_with_controls
            from app.services import raw_filings
            from app.services.institutional_holdings import _resolve_cusip_to_instrument_id, _resolve_holding
            from app.services.thirteen_f_normalise import normalise_13f_holdings

            accessions = [
                r[0]
                for r in conn.execute(
                    "SELECT DISTINCT last_accession_number FROM unresolved_13f_cusips u "
                    "JOIN option_class_underlyings o ON o.option_cusip = u.cusip "
                    "WHERE u.source IS NULL AND u.last_accession_number IS NOT NULL"
                ).fetchall()
            ]
            would: Counter = Counter()
            wf: set = set()
            wi: set = set()
            contradicted = 0
            for acc in accessions:
                doc = raw_filings.read_raw(conn, accession_number=acc, document_kind="infotable_13f")
                if doc is None or doc.payload is None:
                    continue
                holdings, _ = parse_infotable_with_controls(doc.payload)
                for h in normalise_13f_holdings(holdings, filed_at=datetime(2026, 1, 1, tzinfo=UTC)):
                    if _resolve_cusip_to_instrument_id(conn, h.cusip) is not None:
                        continue
                    hit = _resolve_holding(conn, h)
                    if hit is None:
                        contradicted += 1 if h.cusip in derived else 0
                        continue
                    would[hit[1].put_call or "EQUITY"] += 1
                    wf.add(acc)
                    wi.add(hit[0])
            print(
                f"would-land rows over {len(accessions)} source accessions: {dict(would)} "
                f"(EQUITY must be 0) accessions={len(wf)} instruments={len(wi)} "
                f"class-vs-filer PUTCALL contradictions={contradicted}"
            )

            swept = conn.execute(
                """
                SELECT u.cusip, u.name_of_issuer, i.symbol, i.company_name
                  FROM unresolved_13f_cusips u
                  JOIN option_class_underlyings o ON o.option_cusip = u.cusip
                  JOIN LATERAL (SELECT instrument_id FROM external_identifiers x
                                 WHERE x.identifier_value = o.underlying_cusip AND x.identifier_type='cusip'
                                   AND x.provider IN ('sec','openfigi')
                                 ORDER BY CASE x.provider WHEN 'sec' THEN 0 ELSE 1 END,
                                          x.is_primary DESC LIMIT 1) e ON TRUE
                  JOIN instruments i ON i.instrument_id = e.instrument_id
                 WHERE u.resolution_status = 'resolved_via_option_class'
                """
            ).fetchall()
            scored = sorted(
                ((_similarity(_normalise_name(n or ""), _normalise_name(c or "")), cu, n, s) for cu, n, s, c in swept),
            )
            print(f"attribution check over {len(scored)} swept class rows (filer issuer name vs instrument name):")
            print(
                "  score<0.5:",
                sum(1 for x in scored if x[0] < 0.5),
                " score>=0.8:",
                sum(1 for x in scored if x[0] >= 0.8),
            )
            for sc, cu, n, s in scored[:15]:
                print(f"  {sc:.2f} {cu} filer-name={n!r} -> {s}")
        finally:
            conn.rollback()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
