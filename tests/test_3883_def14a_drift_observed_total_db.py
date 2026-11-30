"""#3883 — DEF 14A drift compares a holder's shares to the filer's observed total, not one Form 4 line.

Each filing goes through the live writer (``upsert_filing``), so ``ownership_insiders_current``
holds exactly what the observation layer computes per (filer, D/I). Shapes:

* WOOF ``0000950170-25-048788``: a direct line beside two trusts, each trust line carrying its own
  balance. The observation layer sums the trusts; the drift total is direct + trusts.
* A running total across forms (the vehicle sum refuses, condition 5b): the indirect observation
  is one line of several, so the comparison is not evaluable.
* UMH ``0000752642-26-000124``: holdings-only ``D`` lines of two classes, the last a preferred class.
  The holding group refuses and writes nothing, so the comparison is not evaluable.
* Hagedorn Partnership at SMG: one block reported ``D`` in one filing and ``I`` in another, neither
  filing reporting the other nature. The rows would double the stake, so it is not evaluable.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

import psycopg

from app.services.def14a_drift import _filer_observed_total, _InstrumentInsiders, detect_drift, iter_alerts
from app.services.insider_transactions import parse_form_4_xml, upsert_filing
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 — fixture re-export

_IID = 3_883_001
_CIK = "0003883001"
_ACCESSION = "0003883001-26-000001"
_SIG = (datetime.now(UTC) - timedelta(days=30)).date()
_TXN_DATE = _SIG - timedelta(days=2)
_FILED = datetime.combine(_SIG, time(21, 30), tzinfo=UTC)


def _txn(shares: str, post: str, di: str, nature: str | None = None) -> str:
    nature_el = f"<natureOfOwnership><value>{nature}</value></natureOfOwnership>" if nature else ""
    return f"""
    <nonDerivativeTransaction>
      <securityTitle><value>Common Stock</value></securityTitle>
      <transactionDate><value>{_TXN_DATE}</value></transactionDate>
      <transactionCoding><transactionFormType>4</transactionFormType><transactionCode>P</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>{shares}</value></transactionShares>
        <transactionAcquiredDisposedCode><value>A</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
      <postTransactionAmounts>
        <sharesOwnedFollowingTransaction><value>{post}</value></sharesOwnedFollowingTransaction>
      </postTransactionAmounts>
      <ownershipNature>
        <directOrIndirectOwnership><value>{di}</value></directOrIndirectOwnership>{nature_el}
      </ownershipNature>
    </nonDerivativeTransaction>"""


def _holding(shares: str, title: str) -> str:
    return f"""
    <nonDerivativeHolding>
      <securityTitle><value>{title}</value></securityTitle>
      <postTransactionAmounts>
        <sharesOwnedFollowingTransaction><value>{shares}</value></sharesOwnedFollowingTransaction>
      </postTransactionAmounts>
      <ownershipNature><directOrIndirectOwnership><value>D</value></directOrIndirectOwnership></ownershipNature>
    </nonDerivativeHolding>"""


def _xml(table: str) -> str:
    return f"""<?xml version="1.0"?>
<ownershipDocument>
  <documentType>4</documentType>
  <periodOfReport>{_TXN_DATE}</periodOfReport>
  <issuer><issuerCik>0009999999</issuerCik><issuerName>T</issuerName></issuer>
  <reportingOwner>
    <reportingOwnerId><rptOwnerCik>{_CIK}</rptOwnerCik><rptOwnerName>Holder Jane</rptOwnerName></reportingOwnerId>
    <reportingOwnerRelationship><isDirector>1</isDirector></reportingOwnerRelationship>
  </reportingOwner>
  <nonDerivativeTable>{table}
  </nonDerivativeTable>
  <ownerSignature><signatureName>A</signatureName><signatureDate>{_SIG}</signatureDate></ownerSignature>
</ownershipDocument>
"""


def _seed(conn: psycopg.Connection[Any], xml: str, *, def14a_shares: str) -> None:
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) VALUES (%s, 'T3883', 'T', TRUE)",
        (_IID,),
    )
    conn.execute(
        "INSERT INTO sec_filing_manifest (accession_number, cik, form, source, subject_type, subject_id,"
        " instrument_id, filed_at, ingest_status)"
        " VALUES (%s, %s, '4', 'sec_form4', 'issuer', %s, %s, %s, 'parsed')",
        (_ACCESSION, _CIK, str(_IID), _IID, _FILED),
    )
    parsed = parse_form_4_xml(xml)
    assert parsed is not None
    upsert_filing(
        conn,
        instrument_id=_IID,
        accession_number=_ACCESSION,
        primary_document_url="https://example.test/f4.xml",
        parsed=parsed,
        filed_at=_FILED,
    )
    conn.execute(
        "INSERT INTO def14a_beneficial_holdings (instrument_id, accession_number, issuer_cik, holder_name,"
        " holder_role, shares, percent_of_class, as_of_date)"
        " VALUES (%s, 'DEF-3883-001', '0009999999', 'Holder Jane', 'director', %s, 1.0, %s)",
        (_IID, Decimal(def14a_shares), date(2026, 3, 1)),
    )
    conn.commit()


def _current(conn: psycopg.Connection[Any]) -> dict[str, Decimal]:
    rows = conn.execute(
        "SELECT ownership_nature, shares FROM ownership_insiders_current WHERE instrument_id = %s", (_IID,)
    ).fetchall()
    return {str(n): Decimal(s) for n, s in rows}


def test_direct_line_plus_summed_trusts_reconciles_with_the_proxy(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    """WOOF shape: direct 1,000, trusts 500 + 300. The proxy's 1,800 is the filer's total."""
    conn = ebull_test_conn
    _seed(
        conn,
        _xml(_txn("100", "1000", "D") + _txn("500", "500", "I", "By Trust A") + _txn("300", "300", "I", "By Trust B")),
        def14a_shares="1800",
    )
    assert _current(conn) == {"direct": Decimal("1000"), "indirect": Decimal("800")}

    report = detect_drift(conn, instrument_id=_IID)
    conn.commit()

    assert report.holders_evaluated == 1
    assert report.alerts_emitted == 0
    assert list(iter_alerts(conn, instrument_id=_IID)) == []


def test_direct_line_plus_summed_trusts_drifts_on_the_total(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    """Same filer, proxy 2,000: the drift is measured against 1,800, not one trust line."""
    conn = ebull_test_conn
    _seed(
        conn,
        _xml(_txn("100", "1000", "D") + _txn("500", "500", "I", "By Trust A") + _txn("300", "300", "I", "By Trust B")),
        def14a_shares="2000",
    )

    detect_drift(conn, instrument_id=_IID)
    conn.commit()

    [alert] = list(iter_alerts(conn, instrument_id=_IID))
    assert alert["severity"] == "warning"
    assert alert["matched_filer_cik"] == _CIK
    assert alert["form4_cumulative"] == Decimal("1800")
    assert alert["drift_pct"] == Decimal("0.1")


def test_refused_vehicle_sum_is_not_evaluable(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    """Running total across forms: each trust line opens at the previous form's balance, so the
    vehicle sum refuses and the indirect observation keeps its latest line. Adding it to the direct
    row would double-count, so no drift is measured and no alert is written."""
    conn = ebull_test_conn
    _seed(
        conn,
        _xml(
            _txn("100", "1000", "D") + _txn("500", "1500", "I", "By Trust A") + _txn("300", "1800", "I", "By Trust B")
        ),
        def14a_shares="1800",
    )
    assert _current(conn) == {"direct": Decimal("1000"), "indirect": Decimal("1800")}

    report = detect_drift(conn, instrument_id=_IID)
    conn.commit()

    assert report.alerts_emitted == 0
    assert list(iter_alerts(conn, instrument_id=_IID)) == []


def test_a_dera_beneficial_row_restates_rather_than_adds() -> None:
    """XOS / Emerald Green Trust on dev: an XML ``direct`` 1,161,229 beside a DERA ``beneficial``
    1,561,229 (the proxy's figure). The rollup's rule: the larger of the D/I sum and the overlap."""
    insiders = _InstrumentInsiders(
        rows=[
            {
                "holder_cik": _CIK,
                "holder_name": "Holder Jane",
                "ownership_nature": "direct",
                "source_accession": _ACCESSION,
                "shares": Decimal("1161229"),
                "nature_from_table_i": True,
            },
            {
                "holder_cik": _CIK,
                "holder_name": "Holder Jane",
                "ownership_nature": "beneficial",
                "source_accession": "0003883001-25-000001",
                "shares": Decimal("1561229"),
                "nature_from_table_i": False,
            },
        ],
        line_balances={},
    )
    assert _filer_observed_total(insiders, matched_cik=_CIK, holder_name="Holder Jane") == Decimal("1561229")
    assert _filer_observed_total(insiders, matched_cik="0000000001", holder_name="Holder Jane") is None


def test_refused_multi_class_holding_group_is_not_evaluable(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
) -> None:
    """UMH shape: holdings-only ``D`` lines of common and preferred. The group refuses and writes
    no observation; the last ``D`` line (the preferred class) is not the holder's common stake."""
    conn = ebull_test_conn
    _seed(
        conn,
        _xml(_holding("1000", "Common Stock") + _holding("50", "Series B Preferred Stock")),
        def14a_shares="1000",
    )
    assert _current(conn) == {}

    report = detect_drift(conn, instrument_id=_IID)
    conn.commit()

    assert report.alerts_emitted == 0
    assert list(iter_alerts(conn, instrument_id=_IID)) == []


def _row(nature: str, accession: str, shares: str) -> dict[str, Any]:
    return {
        "holder_cik": _CIK,
        "holder_name": "Holder Jane",
        "ownership_nature": nature,
        "source_accession": accession,
        "shares": Decimal(shares),
        "nature_from_table_i": True,
    }


_OLD_ACCESSION = "0003883001-24-000001"


def test_one_block_labelled_d_in_one_filing_and_i_in_another_is_not_evaluable() -> None:
    """Hagedorn Partnership at SMG on dev: a 2026 Form 4 reports the block as ``D`` 13,137,641, a
    2024 one as ``I`` 13,444,724, and neither filing reports the other nature. The two rows are one
    stake under two labels; adding them doubles it (proxy 13,217,641), so no drift is measured."""
    insiders = _InstrumentInsiders(
        rows=[_row("direct", _ACCESSION, "13137641"), _row("indirect", _OLD_ACCESSION, "13444724")],
        line_balances={
            (_ACCESSION, _CIK, "D"): [("T", Decimal("13137641"), True, True)],
            (_OLD_ACCESSION, _CIK, "I"): [("T", Decimal("13444724"), True, True)],
        },
    )
    assert _filer_observed_total(insiders, matched_cik=_CIK, holder_name="Holder Jane") is None


def test_d_and_i_from_different_filings_sum_when_one_filing_reports_both() -> None:
    """The newer filing reports only a direct line; the indirect row is an older filing's that
    reported both natures. The labels are the filer's own split, so the rows add."""
    insiders = _InstrumentInsiders(
        rows=[_row("direct", _ACCESSION, "1000"), _row("indirect", _OLD_ACCESSION, "800")],
        line_balances={
            (_ACCESSION, _CIK, "D"): [("T", Decimal("1000"), True, True)],
            (_OLD_ACCESSION, _CIK, "D"): [("T", Decimal("900"), True, True)],
            (_OLD_ACCESSION, _CIK, "I"): [("T", Decimal("800"), True, True)],
        },
    )
    assert _filer_observed_total(insiders, matched_cik=_CIK, holder_name="Holder Jane") == Decimal("1800")
