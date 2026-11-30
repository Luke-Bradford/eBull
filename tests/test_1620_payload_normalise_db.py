"""#1620: store only the retention window in ``financial_facts_raw`` and normalise from the payload.

Before #1620 every companyfacts refresh wrote the whole payload to raw so normalisation could read it back,
and the 02:45 retention sweep deleted ~98% of it again. Now the callers that hold the fetched payload go
through ``store_and_normalise_payload``: raw keeps what the sweep would keep, and periods are derived from
the full payload in memory, so financial history is not cut to the window.
"""

from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import cast

import psycopg
import pytest

from app.providers.fundamentals import XbrlFact
from app.providers.implementations.sec_edgar import SecFilingsProvider
from app.providers.implementations.sec_fundamentals import SecFundamentalsProvider
from app.services import fundamentals
from app.services.dps_inline_scale_scan import refill_and_normalise
from app.services.financial_facts_retention import KEEP_10K, sweep_retention_for_instrument
from app.services.fundamentals import (
    NormaliseFailed,
    RefreshPlan,
    execute_refresh,
    force_refresh,
    refresh_financial_facts,
    start_ingestion_run,
    store_and_normalise_payload,
    upsert_facts_for_instrument,
)
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 (fixture re-export)
from tests.fixtures.ebull_test_db import test_db_available as _test_db_available

__all__ = ["ebull_test_conn"]

pytestmark = pytest.mark.skipif(not _test_db_available(), reason="ebull_test DB unavailable")

_IID = 1620
_CIK = "0000001620"
_YEARS = range(2019, 2025)  # six annual filings: twice the 10-K window


def _annual_revenue(fy: int, *, form: str = "10-K", accession: str | None = None) -> XbrlFact:
    return XbrlFact(
        concept="Revenues",
        taxonomy="us-gaap",
        unit="USD",
        period_start=date(fy, 1, 1),
        period_end=date(fy, 12, 31),
        val=Decimal(1000 + fy),
        frame=None,
        accession_number=accession or f"10K-{fy}",
        form_type=form,
        filed_date=date(fy + 1, 3, 1),
        fiscal_year=fy,
        fiscal_period="FY",
        decimals="-3",
    )


def _payload() -> list[XbrlFact]:
    return [_annual_revenue(fy) for fy in _YEARS]


def _seed(conn: psycopg.Connection[tuple]) -> int:
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, is_tradable) VALUES (%s, 'PAY', 'Pay', TRUE)",
        (_IID,),
    )
    conn.execute(
        "INSERT INTO external_identifiers (instrument_id, provider, identifier_type, identifier_value, is_primary)"
        " VALUES (%s, 'sec', 'cik', %s, TRUE)",
        (_IID, _CIK),
    )
    run_id = start_ingestion_run(conn, source="sec_edgar", endpoint="/test", instrument_count=1)
    conn.commit()
    return run_id


def _raw_accessions(conn: psycopg.Connection[tuple]) -> set[str]:
    rows = conn.execute(
        "SELECT DISTINCT accession_number FROM financial_facts_raw WHERE instrument_id = %s", (_IID,)
    ).fetchall()
    return {r[0] for r in rows}


def _canonical_fy_revenue(conn: psycopg.Connection[tuple]) -> dict[int, Decimal]:
    rows = conn.execute(
        "SELECT fiscal_year, revenue FROM financial_periods"
        " WHERE instrument_id = %s AND period_type = 'FY' AND source = 'sec_edgar'",
        (_IID,),
    ).fetchall()
    return {int(r[0]): r[1] for r in rows}


def _latest_annual(n: int) -> set[str]:
    return {f"10K-{fy}" for fy in sorted(_YEARS)[-n:]}


def test_raw_keeps_the_window_and_periods_come_from_the_whole_payload(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    run_id = _seed(ebull_test_conn)
    with ebull_test_conn.transaction():
        upserted, _skipped, summary = store_and_normalise_payload(
            ebull_test_conn, instrument_id=_IID, facts=_payload(), ingestion_run_id=run_id
        )
    ebull_test_conn.commit()

    assert _raw_accessions(ebull_test_conn) == _latest_annual(KEEP_10K)
    assert upserted == KEEP_10K
    assert summary.instruments_failed == 0
    # Every year in the payload is derived, not only the three still in raw.
    assert _canonical_fy_revenue(ebull_test_conn) == {fy: Decimal(1000 + fy) for fy in _YEARS}
    # The sweep finds nothing left to delete.
    assert sweep_retention_for_instrument(ebull_test_conn, instrument_id=_IID) == 0


def test_window_ranks_the_payload_with_what_raw_already_holds(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    run_id = _seed(ebull_test_conn)
    newer = [_annual_revenue(fy) for fy in (2030, 2031, 2032)]
    upsert_facts_for_instrument(ebull_test_conn, instrument_id=_IID, facts=newer, ingestion_run_id=run_id)
    ebull_test_conn.commit()

    upserted, _skipped = upsert_facts_for_instrument(
        ebull_test_conn, instrument_id=_IID, facts=_payload(), ingestion_run_id=run_id, retention_window=True
    )
    ebull_test_conn.commit()

    assert upserted == 0
    assert _raw_accessions(ebull_test_conn) == {"10K-2030", "10K-2031", "10K-2032"}


def test_forms_the_sweep_does_not_touch_are_stored(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    run_id = _seed(ebull_test_conn)
    old_8k = _annual_revenue(2001, form="8-K", accession="8K-2001")
    upsert_facts_for_instrument(
        ebull_test_conn,
        instrument_id=_IID,
        facts=[*_payload(), old_8k],
        ingestion_run_id=run_id,
        retention_window=True,
    )
    ebull_test_conn.commit()

    assert _raw_accessions(ebull_test_conn) == _latest_annual(KEEP_10K) | {"8K-2001"}


def test_without_the_window_every_accession_is_stored(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    # The bulk archive ingest keeps this: the bootstrap's derivation-only stage reads raw after it.
    run_id = _seed(ebull_test_conn)
    upsert_facts_for_instrument(ebull_test_conn, instrument_id=_IID, facts=_payload(), ingestion_run_id=run_id)
    ebull_test_conn.commit()

    assert _raw_accessions(ebull_test_conn) == {f"10K-{fy}" for fy in _YEARS}


@dataclass
class _Filings:
    def fetch_submissions(self, cik: str) -> dict[str, object]:
        return {"filings": {"recent": {"accessionNumber": ["10K-2024"], "form": ["10-K"]}}}


@dataclass
class _Facts:
    def extract_facts(self, symbol: str, cik: str) -> list[XbrlFact]:
        return _payload()

    def extract_facts_and_catalog(self, symbol: str, cik: str) -> tuple[list[XbrlFact], list[object]]:
        return _payload(), []


def test_daily_refresh_stores_the_window_and_normalises_the_payload(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    _seed(ebull_test_conn)
    outcome = execute_refresh(
        ebull_test_conn,
        filings_provider=cast(SecFilingsProvider, _Filings()),
        fundamentals_provider=cast(SecFundamentalsProvider, _Facts()),
        plan=RefreshPlan(seeds=[_CIK]),
    )

    assert outcome.seeded == 1
    assert outcome.periods_canonical_upserted == len(_YEARS)
    assert _raw_accessions(ebull_test_conn) == _latest_annual(KEEP_10K)
    assert set(_canonical_fy_revenue(ebull_test_conn)) == set(_YEARS)


def test_force_refresh_path_stores_the_window_and_normalises_the_payload(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    _seed(ebull_test_conn)
    summary = refresh_financial_facts(
        cast(SecFundamentalsProvider, _Facts()), ebull_test_conn, [("PAY", _IID, _CIK)], fetch_workers=1
    )
    ebull_test_conn.commit()

    assert summary.symbols_failed == 0
    assert summary.periods.periods_canonical_upserted == len(_YEARS)
    assert _raw_accessions(ebull_test_conn) == _latest_annual(KEEP_10K)
    assert set(_canonical_fy_revenue(ebull_test_conn)) == set(_YEARS)


def test_dps_refill_stores_the_window_and_normalises_the_payload(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    run_id = _seed(ebull_test_conn)
    with ebull_test_conn.transaction():
        refill_and_normalise(ebull_test_conn, _IID, _payload(), ingestion_run_id=run_id, dps_inline_scale=False)
    ebull_test_conn.commit()

    assert _raw_accessions(ebull_test_conn) == _latest_annual(KEEP_10K)
    assert set(_canonical_fy_revenue(ebull_test_conn)) == set(_YEARS)


def _fail_canonical_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(conn: psycopg.Connection[tuple], instrument_id: int) -> int:
        raise RuntimeError("canonical merge failed")

    monkeypatch.setattr(fundamentals, "_canonical_merge_instrument", _boom)


def test_a_failed_normalisation_rolls_the_window_write_back(
    ebull_test_conn: psycopg.Connection[tuple], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Raw holds only the window, so a write whose payload never reached the canonical store must not commit:
    # nothing could re-derive the older periods from raw later.
    run_id = _seed(ebull_test_conn)
    _fail_canonical_merge(monkeypatch)
    with pytest.raises(NormaliseFailed):
        with ebull_test_conn.transaction():
            store_and_normalise_payload(ebull_test_conn, instrument_id=_IID, facts=_payload(), ingestion_run_id=run_id)
    ebull_test_conn.commit()

    assert _raw_accessions(ebull_test_conn) == set()


def test_daily_refresh_reports_a_failed_normalisation_and_keeps_nothing(
    ebull_test_conn: psycopg.Connection[tuple], monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed(ebull_test_conn)
    _fail_canonical_merge(monkeypatch)
    outcome = execute_refresh(
        ebull_test_conn,
        filings_provider=cast(SecFilingsProvider, _Filings()),
        fundamentals_provider=cast(SecFundamentalsProvider, _Facts()),
        plan=RefreshPlan(seeds=[_CIK]),
    )

    assert outcome.seeded == 0
    assert outcome.failed == [(_CIK, "NormaliseFailed")]
    assert _raw_accessions(ebull_test_conn) == set()


def test_force_refresh_path_counts_a_failed_normalisation_as_a_failed_symbol(
    ebull_test_conn: psycopg.Connection[tuple], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _seed(ebull_test_conn)
    _fail_canonical_merge(monkeypatch)
    with caplog.at_level(logging.WARNING, logger="app.services.fundamentals"):
        summary = refresh_financial_facts(
            cast(SecFundamentalsProvider, _Facts()), ebull_test_conn, [("PAY", _IID, _CIK)], fetch_workers=1
        )
    ebull_test_conn.commit()

    assert summary.symbols_failed == 1
    assert "SEC facts for PAY: normalisation failed; write rolled back" in caplog.messages
    assert _raw_accessions(ebull_test_conn) == set()


class _ProviderContext(_Facts):
    def __init__(self, *, user_agent: str) -> None:
        pass

    def __enter__(self) -> _ProviderContext:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


@pytest.mark.parametrize("normalisation_fails", [False, True])
def test_force_refresh_summary_covers_every_fetched_instrument(
    ebull_test_conn: psycopg.Connection[tuple], monkeypatch: pytest.MonkeyPatch, normalisation_fails: bool
) -> None:
    _seed(ebull_test_conn)
    monkeypatch.setattr(force_refresh, "SecFundamentalsProvider", _ProviderContext)
    if normalisation_fails:
        _fail_canonical_merge(monkeypatch)

    result = force_refresh.run_force_refresh(ebull_test_conn, ["PAY"])

    assert result.periods.instruments_processed == 1
    assert result.periods.instruments_failed == (1 if normalisation_fails else 0)


def test_a_changed_filed_date_is_rewritten_so_raw_ranks_as_the_payload_does(
    ebull_test_conn: psycopg.Connection[tuple],
) -> None:
    # The window ranks payload filed dates; the sweep ranks raw's. A filed date the upsert left stale
    # would let the two disagree on which accessions are inside the window.
    run_id = _seed(ebull_test_conn)
    fact = _annual_revenue(2024)
    upsert_facts_for_instrument(ebull_test_conn, instrument_id=_IID, facts=[fact], ingestion_run_id=run_id)
    ebull_test_conn.commit()
    moved = dataclasses.replace(fact, filed_date=date(2025, 4, 1))
    upserted, _ = upsert_facts_for_instrument(
        ebull_test_conn, instrument_id=_IID, facts=[moved], ingestion_run_id=run_id
    )
    ebull_test_conn.commit()

    row = ebull_test_conn.execute(
        "SELECT filed_date FROM financial_facts_raw WHERE instrument_id = %s", (_IID,)
    ).fetchone()
    assert upserted == 1
    assert row is not None and row[0] == date(2025, 4, 1)
