"""#3981 — an earlier I-marked ``:NDH:`` line is not counted beside a later indirect total.

A DERA ``:NDH:`` holdings line sits on the holder's relationship key (``direct`` for an officer or
director), not on its Table I D/I. MNSO's founder filed a Form 3 whose five lines are all I; with an
``indirect`` row on file the line sum refuses, so one I line (314,290,482 "by Mini Investment
Limited") won the ``direct`` key and the rollup added it to the later Form 4 indirect total
(791,641,061), which already holds that vehicle. ``_INSIDER_SUPERSEDED_INDIRECT_LINE_DROP`` drops
that line when the later filing names its entity, and keeps it when it does not.

The fixture is MNSO as filed: Form 3 ``0001104659-26-030863`` and Form 4 ``0001104659-26-069242``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

import psycopg
import pytest

from app.services import ownership_observations as oo

_IID = 939_810
_CIK = "0001842281"
_NAME = "Ye Guofu"
_F3 = "0001104659-26-030863"
_F4 = "0001104659-26-069242"
_F3_FILED = datetime(2026, 3, 18, tzinfo=UTC)
_F4_FILED = datetime(2026, 6, 2, tzinfo=UTC)
_TITLE = "Ordinary shares"

# Form 3 Table I as filed: (D/I, nature, shares). The first line is the one that won ``direct``.
_F3_LINES = (
    ("I", "by Mini Investment Limited", "314290482"),
    ("I", "by Mini Investments SP1 Limited", "14000000"),
    ("I", "by YGF MC LIMITED", "8936000"),
    ("I", "by YGF MN LIMITED", "194465382"),
    ("I", "by YYY MC LIMITED", "257849197"),
)
# Form 4: transactions (nature, post-transaction balance) and holding lines (nature, shares).
_F4_TXNS = (
    ("by Mini Investment Limited", "315590482"),
    ("by Mini Investment Limited", "315740482"),
    ("by YGF MN LIMITED", "195115382"),
)
_F4_HOLDINGS = (
    ("by Mini Investments SP1 Limited", "14000000"),
    ("by YGF MC LIMITED", "8936000"),
    ("by YYY MC LIMITED", "257849197"),
)
_F4_TOTAL = Decimal("791641061")


@pytest.fixture
def conn(ebull_test_conn):
    return ebull_test_conn


def _observe(
    conn: psycopg.Connection[Any],
    *,
    nature: str,
    source: str,
    doc_id: str,
    accession: str,
    filed_at: datetime,
    shares: Decimal,
    di: str | None = None,
    line_nature: str | None = None,
) -> None:
    oo.record_insider_observation(
        conn,
        instrument_id=_IID,
        holder_cik=_CIK,
        holder_name=_NAME,
        ownership_nature=nature,  # type: ignore[arg-type]
        source=source,  # type: ignore[arg-type]
        source_document_id=doc_id,
        source_accession=accession,
        source_field=None,
        source_url=None,
        filed_at=filed_at,
        period_start=None,
        period_end=filed_at.date(),
        ingest_run_id=uuid4(),
        shares=shares,
        security_title=_TITLE if di else None,
        direct_indirect=di,
        nature_of_ownership=line_nature,
    )


def _seed(
    conn: psycopg.Connection[Any],
    *,
    f3_lines: tuple[tuple[str, str | None, str], ...] = _F3_LINES,
    f4_txns: tuple[tuple[str, str], ...] = _F4_TXNS,
    f4_holdings: tuple[tuple[str, str], ...] = _F4_HOLDINGS,
    f4_filed: datetime = _F4_FILED,
    f3_xml: bool = True,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable)"
            " VALUES (%s, 'T3981', 'MNSO', TRUE)",
            (_IID,),
        )
        for accn, doc_type in ((_F3, "3"), (_F4, "4")):
            cur.execute(
                "INSERT INTO insider_filings (accession_number, instrument_id, document_type) VALUES (%s, %s, %s)",
                (accn, _IID, doc_type),
            )
            cur.execute(
                "INSERT INTO insider_filers (accession_number, filer_cik, filer_name) VALUES (%s, %s, %s)",
                (accn, _CIK, _NAME),
            )
        if f3_xml:
            for row, (di, nature, shares) in enumerate(f3_lines):
                cur.execute(
                    "INSERT INTO insider_initial_holdings (instrument_id, accession_number, row_num, filer_cik,"
                    " filer_name, as_of_date, security_title, shares, is_derivative, direct_indirect,"
                    " nature_of_ownership) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, FALSE, %s, %s)",
                    (_IID, _F3, row, _CIK, _NAME, _F3_FILED.date(), _TITLE, Decimal(shares), di, nature),
                )
        for row, (nature, post) in enumerate(f4_txns):
            cur.execute(
                "INSERT INTO insider_transactions (accession_number, txn_row_num, instrument_id, filer_cik,"
                " filer_name, txn_date, txn_code, shares, direct_indirect, nature_of_ownership, is_derivative,"
                " post_transaction_shares, acquired_disposed_code, security_title)"
                " VALUES (%s, %s, %s, %s, %s, %s, 'P', 1, 'I', %s, FALSE, %s, 'A', %s)",
                (_F4, row, _IID, _CIK, _NAME, f4_filed.date(), nature, Decimal(post), _TITLE),
            )
        for row, (nature, shares) in enumerate(f4_holdings):
            cur.execute(
                "INSERT INTO insider_form4_holdings (instrument_id, accession_number, row_num, filer_cik, filer_name,"
                " security_title, shares, is_derivative, direct_indirect, nature_of_ownership)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, FALSE, 'I', %s)",
                (_IID, _F4, row, _CIK, _NAME, _TITLE, Decimal(shares), nature),
            )
    # The XML Form 3 writer's indirect total (the line sum), and the dataset's ``:NDH:`` lines under
    # the relationship key ``direct`` (an officer and director).
    f3_indirect = sum((Decimal(s) for di, _, s in f3_lines if di == "I"), Decimal(0))
    if f3_xml and f3_indirect:
        _observe(
            conn, nature="indirect", source="form3", doc_id=_F3, accession=_F3, filed_at=_F3_FILED, shares=f3_indirect
        )
    for sk, (di, nature, shares) in enumerate(f3_lines):
        _observe(
            conn,
            nature="direct",
            source="form3",
            doc_id=f"{_F3}:NDH:{2880240 + sk}",
            accession=_F3,
            filed_at=_F3_FILED,
            shares=Decimal(shares),
            di=di,
            line_nature=nature,
        )
    _observe(conn, nature="indirect", source="form4", doc_id=_F4, accession=_F4, filed_at=f4_filed, shares=_F4_TOTAL)
    conn.commit()


def _current(conn: psycopg.Connection[Any], batch: bool) -> dict[str, Decimal]:
    if batch:
        oo.refresh_insiders_current_batch(conn, instrument_ids=[_IID])
    else:
        oo.refresh_insiders_current(conn, instrument_id=_IID)
    with conn.cursor() as cur:
        cur.execute("SELECT ownership_nature, shares FROM ownership_insiders_current WHERE instrument_id = %s", (_IID,))
        return {str(n): Decimal(s) for n, s in cur.fetchall()}


_BATCH = pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])


@_BATCH
def test_mnso_shape_keeps_only_the_later_indirect_total(conn: psycopg.Connection[Any], batch: bool) -> None:
    _seed(conn)
    assert _current(conn, batch) == {"indirect": _F4_TOTAL}


@_BATCH
def test_i_line_superseded_by_later_indirect_total_is_dropped(conn: psycopg.Connection[Any], batch: bool) -> None:
    """With no XML Form 3 on file the line's entity is read off the dataset's own nature column."""
    _seed(conn, f3_xml=False)
    assert _current(conn, batch) == {"indirect": _F4_TOTAL}


@_BATCH
def test_i_line_for_separate_entity_is_kept(conn: psycopg.Connection[Any], batch: bool) -> None:
    """The later Form 4 never names Mini Investment Limited, so its total does not hold that line."""
    _seed(
        conn,
        f4_txns=(("by YGF MN LIMITED", "195115382"),),
        f4_holdings=(("by Mini Investments SP1 Limited", "14000000"),),
    )
    assert _current(conn, batch) == {"direct": Decimal("314290482"), "indirect": _F4_TOTAL}


@_BATCH
def test_d_line_is_unchanged(conn: psycopg.Connection[Any], batch: bool) -> None:
    _seed(conn, f3_lines=(("D", None, "5000"),))
    assert _current(conn, batch) == {"direct": Decimal("5000"), "indirect": _F4_TOTAL}


@_BATCH
def test_i_line_beside_a_d_line_of_its_accession_is_kept(conn: psycopg.Connection[Any], batch: bool) -> None:
    """Dropping the key would also drop the D line it stands for."""
    _seed(conn, f3_lines=(_F3_LINES[0], ("D", None, "5000")))
    assert _current(conn, batch)["direct"] == Decimal("314290482")


@_BATCH
def test_earlier_indirect_total_keeps_the_line(conn: psycopg.Connection[Any], batch: bool) -> None:
    """Only a LATER total can supersede the line."""
    _seed(conn, f4_filed=datetime(2026, 1, 5, tzinfo=UTC))
    assert _current(conn, batch)["direct"] == Decimal("314290482")


@_BATCH
def test_blank_entity_is_kept(conn: psycopg.Connection[Any], batch: bool) -> None:
    _seed(conn, f3_lines=(("I", None, "314290482"),), f3_xml=False)
    assert _current(conn, batch)["direct"] == Decimal("314290482")


@pytest.mark.parametrize(
    ("raw", "key"),
    [
        ("by Mini Investment Limited", "miniinvestmentlimited"),
        ("By MINI Investment Limited.", "miniinvestmentlimited"),
        ("Held by Mini Investment Limited", "miniinvestmentlimited"),
        ("Directly held by BK LC Lux MidCo S.a r.l.", "bklcluxmidcosarl"),
        ("Held through Funtery Holding Limited", "funteryholdinglimited"),
        ("Mini Investments SP1 Limited", "miniinvestmentssp1limited"),
        ("by", "by"),
    ],
)
def test_entity_key(conn: psycopg.Connection[Any], raw: str, key: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {oo.insider_entity_key('%s')}", (raw,))  # noqa: S608 — fixed SQL fragment
        row = cur.fetchone()
    assert row is not None and row[0] == key
