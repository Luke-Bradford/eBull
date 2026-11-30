"""#2328 — recover 13F holdings dropped at ingest whose CUSIP has since resolved.

The extid sweep rewashes one accession per CUSIP (``last_accession_number``), and
``_apply_13f_infotable`` defers any filing that still holds one unresolved CUSIP, which
is nearly every 13F-HR. These tests pin the additive backfill that walks every partial
accession instead.
"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import psycopg
import pytest

from app.providers.implementations.sec_13f import ThirteenFHolding
from app.services import raw_filings
from app.services.institutional_holdings import thirteen_f_retention_cutoff
from app.services.thirteen_f_cusip_backfill import (
    OUTCOME_NO_BODY,
    OUTCOME_NO_TARGET_HOLDING,
    OUTCOME_OUT_OF_RETENTION,
    OUTCOME_WRITTEN,
    backfill_accession,
    backfill_resolved_cusip_holdings,
)
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 — fixture re-export
from tests.fixtures.thirteen_f import with_controls

_IID_NEW = 952_801  # resolved after ingest (the GOOGL case)
_IID_OLD = 952_802  # resolved at ingest; its row must not move
_FILER_CIK = "0000952800"
_PARSE = "app.providers.implementations.sec_13f.parse_infotable_with_controls"


def _holding(cusip: str, shares: int, value: int) -> ThirteenFHolding:
    return ThirteenFHolding(
        cusip=cusip,
        name_of_issuer=cusip,
        title_of_class="COM",
        value_usd=Decimal(value),
        shares_or_principal=Decimal(shares),
        shares_or_principal_type="SH",
        put_call=None,
        investment_discretion=None,
        voting_sole=Decimal(shares),
        voting_shared=Decimal("0"),
        voting_none=Decimal("0"),
    )


def _in_retention() -> date:
    return thirteen_f_retention_cutoff()


def _seed_world(conn: psycopg.Connection[tuple]) -> int:
    """Two instruments, CUSIP mappings, one filer. NEWCUSIP1/NEWCUSIP2 map to _IID_NEW;
    OLDCUSIP1 maps to _IID_OLD; NOMAPCUS1 maps to nothing. Returns filer_id."""
    conn.execute(
        """
        INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, is_tradable)
        VALUES (%s, 'BF2328N', 'New', '4', 'USD', TRUE), (%s, 'BF2328O', 'Old', '4', 'USD', TRUE)
        ON CONFLICT (instrument_id) DO NOTHING
        """,
        (_IID_NEW, _IID_OLD),
    )
    conn.execute(
        """
        INSERT INTO external_identifiers (instrument_id, provider, identifier_type, identifier_value, is_primary)
        VALUES (%s, 'openfigi', 'cusip', 'NEWCUSIP1', FALSE),
               (%s, 'openfigi', 'cusip', 'NEWCUSIP2', FALSE),
               (%s, 'sec', 'cusip', 'OLDCUSIP1', TRUE)
        """,
        (_IID_NEW, _IID_NEW, _IID_OLD),
    )
    # The legacy unresolved rows the ingest wrote. NEWCUSIP1/2 were promoted by the extid
    # sweep; NOMAPCUS1 is still pending with no mapping.
    conn.execute(
        """
        INSERT INTO unresolved_13f_cusips (cusip, name_of_issuer, last_accession_number, resolution_status)
        VALUES ('NEWCUSIP1', 'New', 'x', 'resolved_via_extid'),
               ('NEWCUSIP2', 'New', 'x', 'resolved_via_extid'),
               ('NOMAPCUS1', 'Nomap', 'x', NULL)
        """
    )
    conn.execute("INSERT INTO institutional_filers (cik, name) VALUES (%s, 'Filer 2328')", (_FILER_CIK,))
    row = conn.execute("SELECT filer_id FROM institutional_filers WHERE cik = %s", (_FILER_CIK,)).fetchone()
    assert row is not None
    conn.commit()
    return int(row[0])


def _seed_partial_accession(
    conn: psycopg.Connection[tuple],
    *,
    filer_id: int,
    accession: str,
    period: date,
    old_shares: int | None = 1000,
    with_body: bool = True,
) -> None:
    """A partial accession as the original ingest left it: OLDCUSIP1's row stored, the
    rest dropped, the log row 'partial'."""
    if old_shares is not None:
        conn.execute(
            """
            INSERT INTO institutional_holdings (
                filer_id, instrument_id, accession_number, period_of_report,
                shares, market_value_usd, voting_authority, filed_at
            ) VALUES (%s, %s, %s, %s, %s, 9999, 'SOLE', %s)
            """,
            (filer_id, _IID_OLD, accession, period, old_shares, period + timedelta(days=40)),
        )
    conn.execute(
        """
        INSERT INTO institutional_holdings_ingest_log (
            accession_number, filer_cik, period_of_report, status, holdings_inserted, holdings_skipped, error
        ) VALUES (%s, %s, %s, 'partial', 1, 2, '2 unresolved CUSIPs (gated by #740 backfill)')
        """,
        (accession, _FILER_CIK, period),
    )
    if with_body:
        raw_filings.store_raw(conn, accession_number=accession, document_kind="infotable_13f", payload="<x/>")
    conn.commit()


def _holdings(conn: psycopg.Connection[tuple], accession: str) -> dict[int, Decimal]:
    rows = conn.execute(
        "SELECT instrument_id, shares FROM institutional_holdings WHERE accession_number = %s",
        (accession,),
    ).fetchall()
    return {int(r[0]): Decimal(r[1]) for r in rows}


def _targets(conn: psycopg.Connection[tuple]) -> tuple[frozenset[str], dict[str, int]]:
    from app.services.cusip_resolver import load_bulk_cusip_map
    from app.services.thirteen_f_cusip_backfill import load_target_cusips

    cusip_map = load_bulk_cusip_map(conn)
    return load_target_cusips(conn, cusip_map), cusip_map


def test_backfill_adds_resolved_holding_despite_other_unresolved_cusip(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rewash defers this filing (NOMAPCUS1 is unresolved); the backfill must not."""
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    accession = "0000952800-26-000001"
    _seed_partial_accession(conn, filer_id=filer_id, accession=accession, period=_in_retention())
    monkeypatch.setattr(
        _PARSE,
        with_controls(
            lambda _x: [_holding("OLDCUSIP1", 1000, 50), _holding("NEWCUSIP1", 700, 30), _holding("NOMAPCUS1", 5, 1)]
        ),
    )
    targets, cusip_map = _targets(conn)

    outcome = backfill_accession(conn, accession_number=accession, target_cusips=targets, cusip_map=cusip_map)
    conn.commit()

    assert outcome.status == OUTCOME_WRITTEN
    assert outcome.instrument_ids == (_IID_NEW,)
    assert _holdings(conn, accession) == {_IID_OLD: Decimal(1000), _IID_NEW: Decimal(700)}
    obs = conn.execute(
        "SELECT shares FROM ownership_institutions_observations "
        "WHERE source = '13f' AND source_document_id = %s AND instrument_id = %s",
        (accession, _IID_NEW),
    ).fetchall()
    assert [Decimal(r[0]) for r in obs] == [Decimal(700)]
    current = conn.execute(
        "SELECT count(*) FROM ownership_institutions_current WHERE instrument_id = %s", (_IID_NEW,)
    ).fetchone()
    assert current is not None and current[0] == 1
    log = conn.execute(
        "SELECT status, holdings_inserted, holdings_skipped FROM institutional_holdings_ingest_log "
        "WHERE accession_number = %s",
        (accession,),
    ).fetchone()
    assert log == ("partial", 2, 1)


def test_backfill_leaves_non_target_instruments_untouched(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OLDCUSIP1's stored row says 1000 shares; a re-parse saying otherwise must not move it —
    the backfill writes target instruments only."""
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    accession = "0000952800-26-000002"
    _seed_partial_accession(conn, filer_id=filer_id, accession=accession, period=_in_retention())
    monkeypatch.setattr(
        _PARSE, with_controls(lambda _x: [_holding("OLDCUSIP1", 4444, 50), _holding("NEWCUSIP1", 700, 30)])
    )
    targets, cusip_map = _targets(conn)

    backfill_accession(conn, accession_number=accession, target_cusips=targets, cusip_map=cusip_map)
    conn.commit()

    assert _holdings(conn, accession)[_IID_OLD] == Decimal(1000)


def test_backfill_writes_merged_total_for_two_cusips_one_instrument(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    accession = "0000952800-26-000003"
    _seed_partial_accession(conn, filer_id=filer_id, accession=accession, period=_in_retention())
    monkeypatch.setattr(
        _PARSE,
        with_controls(lambda _x: [_holding("NEWCUSIP1", 700, 30), _holding("NEWCUSIP2", 300, 10)]),
    )
    targets, cusip_map = _targets(conn)

    backfill_accession(conn, accession_number=accession, target_cusips=targets, cusip_map=cusip_map)
    conn.commit()

    assert _holdings(conn, accession)[_IID_NEW] == Decimal(1000)


def test_backfill_skips_out_of_retention_and_missing_body(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    old = "0000952800-26-000004"
    bodyless = "0000952800-26-000005"
    no_target = "0000952800-26-000006"
    _seed_partial_accession(
        conn, filer_id=filer_id, accession=old, period=_in_retention() - timedelta(days=200), old_shares=None
    )
    _seed_partial_accession(conn, filer_id=filer_id, accession=bodyless, period=_in_retention(), with_body=False)
    _seed_partial_accession(conn, filer_id=filer_id, accession=no_target, period=_in_retention())
    parsed: list[str] = []

    def parse(xml: str) -> list[ThirteenFHolding]:
        parsed.append(xml)
        return [_holding("OLDCUSIP1", 1000, 50), _holding("NOMAPCUS1", 5, 1)]

    monkeypatch.setattr(_PARSE, with_controls(parse))
    targets, cusip_map = _targets(conn)

    outcomes = [
        backfill_accession(conn, accession_number=a, target_cusips=targets, cusip_map=cusip_map).status
        for a in (old, bodyless, no_target)
    ]
    conn.commit()

    assert outcomes == [OUTCOME_OUT_OF_RETENTION, OUTCOME_NO_BODY, OUTCOME_NO_TARGET_HOLDING]
    assert len(parsed) == 1  # only no_target was parsed
    assert _holdings(conn, old) == {}
    assert _holdings(conn, bodyless) == {_IID_OLD: Decimal(1000)}
    assert _holdings(conn, no_target) == {_IID_OLD: Decimal(1000)}


def test_backfill_is_idempotent(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    accession = "0000952800-26-000007"
    _seed_partial_accession(conn, filer_id=filer_id, accession=accession, period=_in_retention())
    monkeypatch.setattr(
        _PARSE, with_controls(lambda _x: [_holding("OLDCUSIP1", 1000, 50), _holding("NEWCUSIP1", 700, 30)])
    )
    targets, cusip_map = _targets(conn)

    for _ in range(2):
        backfill_accession(conn, accession_number=accession, target_cusips=targets, cusip_map=cusip_map)
        conn.commit()

    assert _holdings(conn, accession) == {_IID_OLD: Decimal(1000), _IID_NEW: Decimal(700)}
    n_obs = conn.execute(
        "SELECT count(*) FROM ownership_institutions_observations WHERE source = '13f' AND source_document_id = %s",
        (accession,),
    ).fetchone()
    assert n_obs is not None and n_obs[0] == 1


def test_driver_walks_every_partial_accession_with_keyset_resume(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three partial accessions hold NEWCUSIP1; the extid sweep would rewash only the one
    named in ``last_accession_number``. The driver reaches all three, honours ``limit`` and
    resumes from ``start_after``."""
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    accessions = [f"0000952800-26-00001{i}" for i in range(3)]
    periods = [_in_retention() + timedelta(days=d) for d in (0, 91, 182)]
    for accession, period in zip(accessions, periods, strict=True):
        _seed_partial_accession(conn, filer_id=filer_id, accession=accession, period=period)
    monkeypatch.setattr(
        _PARSE, with_controls(lambda _x: [_holding("OLDCUSIP1", 1000, 50), _holding("NEWCUSIP1", 700, 30)])
    )

    first = backfill_resolved_cusip_holdings(conn, limit=2)
    assert first.accessions_seen == 2
    assert first.written == 2
    assert first.last_accession == accessions[1]

    second = backfill_resolved_cusip_holdings(conn, start_after=first.last_accession)
    assert second.accessions_seen == 1
    assert second.written == 1
    assert second.rows_by_instrument == {_IID_NEW: 1}

    for accession in accessions:
        assert _holdings(conn, accession)[_IID_NEW] == Decimal(700)
    # The driver defers the _current refresh to the end of each page; it must still run.
    current = conn.execute(
        "SELECT count(*) FROM ownership_institutions_current WHERE instrument_id = %s", (_IID_NEW,)
    ).fetchone()
    assert current is not None and current[0] >= 1


def test_driver_lists_failed_accessions_and_retries_exactly_those(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed accession sits behind ``last_accession``, so ``start_after`` would skip it
    for good. The report names it, and ``accessions=`` retries exactly that one."""
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    accessions = [f"0000952800-26-00003{i}" for i in range(2)]
    for accession in accessions:
        _seed_partial_accession(conn, filer_id=filer_id, accession=accession, period=_in_retention())
    calls: list[int] = []

    def parse(_x: str) -> list[ThirteenFHolding]:
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("bad body")
        return [_holding("OLDCUSIP1", 1000, 50), _holding("NEWCUSIP1", 700, 30)]

    monkeypatch.setattr(_PARSE, with_controls(parse))

    first = backfill_resolved_cusip_holdings(conn, start_after="0000952800-26-000029")
    assert first.failed_accessions == [accessions[0]]
    assert first.last_accession == accessions[1]
    assert _IID_NEW not in _holdings(conn, accessions[0])

    retry = backfill_resolved_cusip_holdings(conn, accessions=first.failed_accessions)
    assert retry.accessions_seen == 1
    assert retry.written == 1
    assert retry.failed_accessions == []
    assert _holdings(conn, accessions[0])[_IID_NEW] == Decimal(700)


def test_driver_stops_cleanly_when_page_refresh_times_out(
    ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A statement timeout in the page's _current refresh ends the walk: the page rolls
    back, the resume point stays at the last committed page, and the connection is usable."""
    conn = ebull_test_conn
    filer_id = _seed_world(conn)
    accession = "0000952800-26-000020"
    _seed_partial_accession(conn, filer_id=filer_id, accession=accession, period=_in_retention())
    monkeypatch.setattr(
        _PARSE, with_controls(lambda _x: [_holding("OLDCUSIP1", 1000, 50), _holding("NEWCUSIP1", 700, 30)])
    )

    def timed_out(*_a: object, **_k: object) -> int:
        raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")

    monkeypatch.setattr("app.services.thirteen_f_cusip_backfill.refresh_institutions_current_batch", timed_out)

    report = backfill_resolved_cusip_holdings(conn, start_after="0000952800-26-000019")

    assert report.stopped is not None and "timeout" in report.stopped
    assert report.last_accession == "0000952800-26-000019"
    assert report.written == 0
    assert _holdings(conn, accession) == {_IID_OLD: Decimal(1000)}
