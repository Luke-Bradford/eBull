"""#2273 — the per-row ``conn.transaction()`` loops the audit found defective.

Each site wraps one row's writes in ``with conn.transaction()`` and depends on
that being a real commit (a resume watermark, a monotone frontier, a stated
bounded transaction). Each also reads on the same connection before the
loop, so on a non-autocommit connection every block is a SAVEPOINT and the
whole walk commits once at the end — lost whole to a restart or an operator
cancel. ``tests/test_2273_transaction_loop_semantics.py`` asserts that rule on a
real server; these tests pin that each defective site now gets a real commit
boundary. The failure is invisible in-process, so the cheap guard is the
connection's ``autocommit`` flag (or the commit itself).
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any
from unittest.mock import MagicMock

import pytest

from app.services import companies_house_seed as ch_seed
from app.services import filings as filings_mod
from app.services import sec_13f_securities_list as cusip_list
from app.services import sec_submissions_files_walk as files_walk
from app.services.cusip_resolver import SweepReport
from app.workers import scheduler


class _ConnRecorder:
    """Stands in for ``connect_job`` / ``psycopg.connect``.

    Every call returns a context manager over a fresh mock connection whose
    ``autocommit`` attribute is the kwarg the caller passed, so a test can ask
    of the connection a service received: was it opened autocommit?
    """

    def __init__(self, fetchall: list[Any] | None = None) -> None:
        self._fetchall = fetchall if fetchall is not None else []
        self.conns: list[MagicMock] = []

    def __call__(self, *_args: Any, **kwargs: Any) -> MagicMock:
        conn = MagicMock()
        conn.autocommit = bool(kwargs.get("autocommit", False))
        conn.execute.return_value.fetchall.return_value = self._fetchall
        conn.cursor.return_value.__enter__.return_value.fetchone.return_value = None
        self.conns.append(conn)
        cm = MagicMock()
        cm.__enter__.return_value = conn
        cm.__exit__.return_value = False
        return cm


def _cm(value: Any) -> MagicMock:
    cm = MagicMock()
    cm.__enter__.return_value = value
    cm.__exit__.return_value = False
    return cm


def _stub_tracked_job(monkeypatch: pytest.MonkeyPatch) -> None:
    tracker = MagicMock()
    monkeypatch.setattr(scheduler, "_tracked_job", MagicMock(return_value=_cm(tracker)))


def _summary() -> MagicMock:
    return MagicMock(instruments_attempted=1, filings_upserted=0, instruments_skipped=0)


def test_daily_research_refresh_uses_autocommit_for_rest_backfill(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_tracked_job(monkeypatch)
    stub_settings = MagicMock()
    stub_settings.companies_house_api_key = "key"
    stub_settings.companies_house_stream_api_key = None
    stub_settings.enable_filings_fetch_dedupe = False
    monkeypatch.setattr(scheduler, "settings", stub_settings)
    monkeypatch.setattr(scheduler, "connect_job", _ConnRecorder(fetchall=[("AAPL", "1")]))
    monkeypatch.setattr(scheduler, "SecFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    monkeypatch.setattr(scheduler, "CompaniesHouseFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    # #509: the seed has its own tests; this one only checks connection mode.
    monkeypatch.setattr(
        ch_seed,
        "seed_company_numbers",
        MagicMock(return_value=MagicMock(seeded_instrument_ids=("1",))),
    )
    monkeypatch.setattr(ch_seed, "find_instruments_needing_filing_backfill", MagicMock(return_value=[]))
    monkeypatch.setattr(ch_seed, "mark_filing_backfill_done", MagicMock())
    received: list[bool] = []

    def _refresh(**kwargs: Any) -> MagicMock:
        received.append(kwargs["conn"].autocommit)
        return _summary()

    monkeypatch.setattr(scheduler, "refresh_filings", _refresh)

    scheduler.daily_research_refresh()

    assert received == [True, True], "SEC and scoped Companies House REST backfill must use autocommit connections"


def test_filings_history_seed_walks_filings_on_an_autocommit_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_tracked_job(monkeypatch)
    monkeypatch.setattr(scheduler, "connect_job", _ConnRecorder(fetchall=[("AAPL", "1")]))
    monkeypatch.setattr(scheduler, "SecFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    received: list[bool] = []

    def _refresh(**kwargs: Any) -> MagicMock:
        received.append(kwargs["conn"].autocommit)
        return _summary()

    monkeypatch.setattr(scheduler, "refresh_filings", _refresh)

    scheduler.filings_history_seed({})

    assert received == [True]


def test_refresh_filings_warns_on_a_non_autocommit_connection(caplog: pytest.LogCaptureFixture) -> None:
    conn = MagicMock()
    conn.autocommit = False
    conn.execute.return_value.fetchall.return_value = []
    with caplog.at_level(logging.WARNING, logger=filings_mod.logger.name):
        filings_mod.refresh_filings(
            provider=MagicMock(),
            provider_name="sec",
            identifier_type="cik",
            conn=conn,
            instrument_ids=["1"],
        )
    assert any("NON-AUTOCOMMIT" in r.getMessage() for r in caplog.records)


def test_drs_disclosure_refresh_uses_an_autocommit_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.providers.implementations import sec_edgar
    from app.services import drs_disclosure

    _stub_tracked_job(monkeypatch)
    monkeypatch.setattr(scheduler, "connect_job", _ConnRecorder())
    monkeypatch.setattr(sec_edgar, "SecFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    received: list[bool] = []

    def _refresh(conn: Any, _provider: Any) -> MagicMock:
        received.append(conn.autocommit)
        return MagicMock(filings_extracted=0)

    monkeypatch.setattr(drs_disclosure, "refresh_drs_disclosures", _refresh)

    scheduler.drs_disclosure_refresh()

    assert received == [True]


def test_files_walk_job_walks_on_an_autocommit_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(files_walk.psycopg, "connect", _ConnRecorder())
    received: list[bool] = []

    def _walk(*, conn: Any) -> files_walk.FilesWalkResult:
        received.append(conn.autocommit)
        return files_walk.FilesWalkResult()

    monkeypatch.setattr(files_walk, "walk_files_pages", _walk)

    files_walk.sec_submissions_files_walk_job()

    assert received == [True]


def test_backfill_cusip_coverage_commits_each_sweep_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each sweep pass is capped at 1000 rows "to keep individual transactions
    bounded" — so each pass must end in a commit, not ride one transaction."""
    conn = MagicMock()
    monkeypatch.setattr(cusip_list, "_store_raw_list", MagicMock())
    monkeypatch.setattr(cusip_list, "tombstone_option_pseudo_cusips", MagicMock(return_value=0))
    monkeypatch.setattr(cusip_list, "_select_unmapped_instruments", MagicMock(return_value=[]))
    passes = [
        SweepReport(candidates_seen=2, promoted=2, rewashed=2, rewash_deferred=0, rewash_failed=0),
        SweepReport(candidates_seen=2, promoted=2, rewashed=2, rewash_deferred=0, rewash_failed=0),
        SweepReport(candidates_seen=0, promoted=0, rewashed=0, rewash_deferred=0, rewash_failed=0),
    ]
    commits_before_pass: list[int] = []

    def _sweep(c: Any, *, via_option_class: bool = False) -> SweepReport:
        if via_option_class:  # #2419 — the option-class loop: nothing pending here
            return SweepReport(candidates_seen=0, promoted=0, rewashed=0, rewash_deferred=0, rewash_failed=0)
        commits_before_pass.append(c.commit.call_count)
        return passes[len(commits_before_pass) - 1]

    monkeypatch.setattr(cusip_list, "sweep_resolvable_unresolved_cusips", _sweep)

    result = cusip_list.backfill_cusip_coverage(
        conn,
        year=2025,
        quarter=4,
        today=date(2026, 5, 5),
        fetch=lambda *_: ("", "test://13flist"),
    )

    assert result.sweep.promoted == 4
    # Pass 2 starts only after pass 1 committed, and pass 3 after pass 2.
    assert commits_before_pass[1] > commits_before_pass[0]
    assert commits_before_pass[2] > commits_before_pass[1]


def test_daily_research_refresh_skips_ch_rest_backfill_when_seed_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_tracked_job(monkeypatch)
    stub_settings = MagicMock()
    stub_settings.companies_house_api_key = "key"
    stub_settings.companies_house_stream_api_key = None
    stub_settings.enable_filings_fetch_dedupe = True
    monkeypatch.setattr(scheduler, "settings", stub_settings)
    monkeypatch.setattr(scheduler, "connect_job", _ConnRecorder(fetchall=[("AAPL", "1")]))
    monkeypatch.setattr(scheduler, "CompaniesHouseFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    monkeypatch.setattr(ch_seed, "seed_company_numbers", MagicMock(side_effect=RuntimeError("db down")))
    providers: list[str] = []

    def _refresh(**kwargs: Any) -> MagicMock:
        providers.append(kwargs["provider_name"])
        return _summary()

    monkeypatch.setattr(scheduler, "refresh_filings", _refresh)

    scheduler.daily_research_refresh()

    assert providers == []


def test_daily_research_refresh_backfills_seeded_and_unbackfilled_companies_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _stub_tracked_job(monkeypatch)
    stub_settings = MagicMock()
    stub_settings.companies_house_api_key = "key"
    stub_settings.companies_house_stream_api_key = None
    stub_settings.enable_filings_fetch_dedupe = True
    monkeypatch.setattr(scheduler, "settings", stub_settings)
    monkeypatch.setattr(scheduler, "connect_job", _ConnRecorder(fetchall=[("AAPL", "1")]))
    monkeypatch.setattr(scheduler, "CompaniesHouseFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    monkeypatch.setattr(
        ch_seed, "seed_company_numbers", MagicMock(return_value=MagicMock(seeded_instrument_ids=("1", "2")))
    )
    monkeypatch.setattr(ch_seed, "find_instruments_needing_filing_backfill", MagicMock(return_value=["2", "3"]))
    monkeypatch.setattr(ch_seed, "mark_filing_backfill_done", MagicMock())
    ids: list[Any] = []

    def _refresh(**kwargs: Any) -> MagicMock:
        ids.append(kwargs["instrument_ids"])
        return _summary()

    monkeypatch.setattr(scheduler, "refresh_filings", _refresh)

    scheduler.daily_research_refresh()

    assert ids == [["1"], ["2"], ["3"]]


def test_daily_research_refresh_survives_a_stream_failure_and_still_backfills(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.services import companies_house_stream as stream_mod

    _stub_tracked_job(monkeypatch)
    stub_settings = MagicMock()
    stub_settings.companies_house_api_key = "key"
    stub_settings.companies_house_stream_api_key = "stream-key"
    stub_settings.enable_filings_fetch_dedupe = True
    monkeypatch.setattr(scheduler, "settings", stub_settings)
    monkeypatch.setattr(scheduler, "connect_job", _ConnRecorder(fetchall=[("AAPL", "1")]))
    monkeypatch.setattr(scheduler, "CompaniesHouseFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    monkeypatch.setattr(stream_mod, "consume_filing_stream", MagicMock(side_effect=RuntimeError("boom")))
    monkeypatch.setattr(
        ch_seed, "seed_company_numbers", MagicMock(return_value=MagicMock(seeded_instrument_ids=("1",)))
    )
    monkeypatch.setattr(ch_seed, "find_instruments_needing_filing_backfill", MagicMock(return_value=[]))
    monkeypatch.setattr(ch_seed, "mark_filing_backfill_done", MagicMock())
    providers: list[str] = []

    def _refresh(**kwargs: Any) -> MagicMock:
        providers.append(kwargs["provider_name"])
        return _summary()

    monkeypatch.setattr(scheduler, "refresh_filings", _refresh)

    scheduler.daily_research_refresh()

    assert providers == ["companies_house"]


def test_backfill_marks_done_only_instruments_that_were_not_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_tracked_job(monkeypatch)
    stub_settings = MagicMock()
    stub_settings.companies_house_api_key = "key"
    stub_settings.companies_house_stream_api_key = None
    stub_settings.enable_filings_fetch_dedupe = True
    monkeypatch.setattr(scheduler, "settings", stub_settings)
    monkeypatch.setattr(scheduler, "connect_job", _ConnRecorder(fetchall=[("AAPL", "1")]))
    monkeypatch.setattr(scheduler, "CompaniesHouseFilingsProvider", MagicMock(return_value=_cm(MagicMock())))
    monkeypatch.setattr(
        ch_seed, "seed_company_numbers", MagicMock(return_value=MagicMock(seeded_instrument_ids=("1", "2")))
    )
    monkeypatch.setattr(ch_seed, "find_instruments_needing_filing_backfill", MagicMock(return_value=[]))
    marked = MagicMock()
    monkeypatch.setattr(ch_seed, "mark_filing_backfill_done", marked)

    def _refresh(**kwargs: Any) -> MagicMock:
        skipped = 1 if kwargs["instrument_ids"] == ["2"] else 0
        return MagicMock(instruments_attempted=1, filings_upserted=0, instruments_skipped=skipped)

    monkeypatch.setattr(scheduler, "refresh_filings", _refresh)

    scheduler.daily_research_refresh()

    assert [c.args[1] for c in marked.call_args_list] == [["1"]]
