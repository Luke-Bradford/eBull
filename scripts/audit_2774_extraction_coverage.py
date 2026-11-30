"""#2774 — stratified extraction-coverage audit for contracted raw-body kinds.

Spec: ``docs/specs/etl/2026-11-27-2774-process-then-compact.md`` §6. Read-only.

For each sampled ``infotable_13f`` accession, re-parse the STORED body with the
production parser and normaliser, resolve CUSIPs the way ingest does, and
compare the expected holdings with ``institutional_holdings``. Coverage is
reported with both numbers at each step, per stratum:

* ``source_rows``       — every ``<infoTable>`` element in the body (first denominator);
* ``parsed_rows``       — rows the production parser returns; below ``source_rows`` is a parser loss;
* ``kept_rows``         — rows left after the declared exclusions (PRN, bad quantity, sub-manager SUM);
* ``resolved_rows``     — kept rows whose CUSIP resolves to an instrument;
* ``matched_rows``      — resolved rows present in the typed table with equal shares and value;
* ``mismatched`` / ``missing`` / ``extra`` — each listed with its accession.

Strata: form (13F-HR / 13F-HR/A), filing year, size band (by body bytes), and
ingest-log status (``success`` / ``partial`` / ``failed`` — the partial and
malformed strata). The sample is deterministic: ``md5(accession)`` order.

Run::

    PYTHONPATH=. uv run python scripts/audit_2774_extraction_coverage.py --per-stratum 20 \\
        --out docs/research/2774-extraction-coverage.json
"""

from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

from app.config import settings

_INFOTABLE_TAG = re.compile(r"<([A-Za-z0-9_]+:)?infoTable[\s>]")

HoldingKey = tuple[int, str]  # (instrument_id, exposure)
HoldingValue = tuple[Decimal, Decimal | None]  # (shares, market value)

_SIZE_BANDS: tuple[tuple[str, int], ...] = (("<50KB", 50_000), ("<500KB", 500_000), ("<5MB", 5_000_000))


def size_band(byte_count: int) -> str:
    for label, ceiling in _SIZE_BANDS:
        if byte_count < ceiling:
            return label
    return ">=5MB"


@dataclass
class Coverage:
    accessions: int = 0
    parse_errors: int = 0
    source_rows: int = 0
    parser_lost_accessions: int = 0
    parsed_rows: int = 0
    kept_rows: int = 0
    resolved_rows: int = 0
    matched_rows: int = 0
    mismatched_rows: int = 0
    missing_rows: int = 0
    extra_rows: int = 0
    findings: list[str] = field(default_factory=list)


def compare_holdings(
    expected: Mapping[HoldingKey, HoldingValue], actual: Mapping[HoldingKey, HoldingValue]
) -> tuple[int, int, int, int]:
    """``(matched, mismatched, missing, extra)`` between the re-parse and the typed table."""
    matched = mismatched = missing = 0
    for key, value in expected.items():
        if key not in actual:
            missing += 1
        elif _same(actual[key], value):
            matched += 1
        else:
            mismatched += 1
    extra = sum(1 for key in actual if key not in expected)
    return matched, mismatched, missing, extra


def _same(a: HoldingValue, b: HoldingValue) -> bool:
    shares_a, value_a = a
    shares_b, value_b = b
    if Decimal(shares_a) != Decimal(shares_b):
        return False
    if value_a is None or value_b is None:
        return value_a is value_b
    return Decimal(value_a).quantize(Decimal("0.01")) == Decimal(value_b).quantize(Decimal("0.01"))


_SAMPLE_SQL = """
WITH base AS (
    SELECT r.accession_number, r.payload, r.byte_count,
           COALESCE(m.form, '13F-HR') AS form,
           EXTRACT(YEAR FROM COALESCE(m.filed_at, log.fetched_at))::int AS year,
           COALESCE(log.status, 'no_log') AS log_status,
           m.filed_at
    FROM filing_raw_documents r
    LEFT JOIN sec_filing_manifest m ON m.accession_number = r.accession_number
    LEFT JOIN institutional_holdings_ingest_log log ON log.accession_number = r.accession_number
    WHERE r.document_kind = 'infotable_13f' AND r.payload IS NOT NULL
),
ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY form, year, log_status,
                     CASE WHEN byte_count < 50000 THEN 0 WHEN byte_count < 500000 THEN 1
                          WHEN byte_count < 5000000 THEN 2 ELSE 3 END
        ORDER BY md5(accession_number)
    ) AS rn
    FROM base
)
SELECT accession_number, payload, byte_count, form, year, log_status, filed_at
FROM ranked
WHERE rn <= %(per_stratum)s
ORDER BY accession_number
"""


def _typed(conn: psycopg.Connection[Any], accession: str) -> tuple[dict[HoldingKey, HoldingValue], Any]:
    rows = conn.execute(
        """
        SELECT instrument_id, COALESCE(is_put_call, 'EQUITY'), shares, market_value_usd, filed_at
        FROM institutional_holdings WHERE accession_number = %s
        """,
        (accession,),
    ).fetchall()
    filed_at = rows[0][4] if rows else None
    return {(int(r[0]), str(r[1])): (r[2], r[3]) for r in rows}, filed_at


def audit_13f(conn: psycopg.Connection[Any], *, per_stratum: int) -> dict[str, Coverage]:
    from app.providers.implementations.sec_13f import parse_infotable_with_controls
    from app.services.institutional_holdings import _resolve_cusip_to_instrument_id
    from app.services.thirteen_f_normalise import merge_resolved_by_instrument, normalise_13f_holdings

    strata: dict[str, Coverage] = defaultdict(Coverage)
    for accession, payload, byte_count, form, year, log_status, manifest_filed_at in conn.execute(
        _SAMPLE_SQL, {"per_stratum": per_stratum}
    ).fetchall():
        cov = strata[f"{form}|{year}|{log_status}|{size_band(int(byte_count))}"]
        cov.accessions += 1
        source = len(_INFOTABLE_TAG.findall(payload))
        cov.source_rows += source
        try:
            holdings, _controls = parse_infotable_with_controls(payload)
        except Exception as exc:  # noqa: BLE001 — a malformed body is a finding, not a crash
            cov.parse_errors += 1
            cov.findings.append(f"{accession}: parse error {type(exc).__name__}")
            continue
        actual, typed_filed_at = _typed(conn, accession)
        kept = normalise_13f_holdings(holdings, filed_at=typed_filed_at or manifest_filed_at)
        resolved = []
        for h in kept:
            iid = _resolve_cusip_to_instrument_id(conn, h.cusip)
            if iid is not None:
                resolved.append((iid, h))
        merged = merge_resolved_by_instrument(resolved)
        expected = {(iid, h.put_call or "EQUITY"): (h.shares_or_principal, h.value_usd) for iid, h in merged}
        matched, mismatched, missing, extra = compare_holdings(expected, actual)
        cov.parsed_rows += len(holdings)
        if len(holdings) < source:
            # The parser drops empty-CUSIP and zero/zero rows, so a small shortfall can be
            # declared; nothing parsed from a body with rows is a loss.
            if not holdings:
                cov.parser_lost_accessions += 1
            cov.findings.append(f"{accession}: parsed {len(holdings)} of {source} infoTable rows")
        cov.kept_rows += len(kept)
        cov.resolved_rows += len(expected)
        cov.matched_rows += matched
        cov.mismatched_rows += mismatched
        cov.missing_rows += missing
        cov.extra_rows += extra
        if mismatched or missing or extra:
            cov.findings.append(f"{accession}: mismatched={mismatched} missing={missing} extra={extra}")
    return dict(strata)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--per-stratum", type=int, default=20)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)
    with psycopg.connect(settings.database_url, autocommit=True) as conn:
        strata = audit_13f(conn, per_stratum=args.per_stratum)
    report = {"infotable_13f": {key: asdict(cov) for key, cov in sorted(strata.items())}}
    text = json.dumps(report, indent=2, default=str)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
