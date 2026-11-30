"""Pure tests for the ingest-side retention window (#1620).

``accessions_outside_retention`` must pick exactly the accessions the SQL sweep
(``financial_facts_retention._DELETE_SQL``) would delete, so that
``upsert_facts_for_instrument(retention_window=True)`` skips them instead of writing
rows the 02:45 sweep deletes again. The DB-side parity check against the real SQL lives
in ``tests/test_financial_facts_retention.py``.
"""

from __future__ import annotations

from datetime import date, timedelta

from app.services.financial_facts_retention import accessions_outside_retention


def _annual(n: int) -> list[tuple[str, str, date]]:
    return [(f"10K-{i:02d}", "10-K", date(2025, 1, 1) - timedelta(days=365 * i)) for i in range(n)]


def test_keeps_latest_three_annual_accessions() -> None:
    assert accessions_outside_retention(_annual(5)) == {"10K-03", "10K-04"}


def test_keeps_latest_eight_quarterly_accessions() -> None:
    rows = [(f"10Q-{i:02d}", "10-Q", date(2025, 1, 1) - timedelta(days=91 * i)) for i in range(10)]
    assert accessions_outside_retention(rows) == {"10Q-08", "10Q-09"}


def test_amendments_share_their_family_budget() -> None:
    rows = [*_annual(3), ("10KA-old", "10-K/A", date(2020, 6, 1))]
    assert accessions_outside_retention(rows) == {"10KA-old"}


def test_forms_the_sweep_does_not_rank_are_never_evicted() -> None:
    rows = [*_annual(3), ("8K-old", "8-K", date(2001, 1, 1)), ("20F-old", "20-F", date(2001, 1, 1))]
    assert accessions_outside_retention(rows) == set()


def test_ranking_counts_each_accession_once_however_many_rows() -> None:
    rows = [row for row in _annual(4) for _ in range(12)]
    assert accessions_outside_retention(rows) == {"10K-03"}


def test_accession_takes_its_latest_filed_date() -> None:
    # The SQL ranks on MAX(filed_date) per accession.
    rows = [*_annual(3), ("10K-late", "10-K", date(2010, 1, 1)), ("10K-late", "10-K", date(2030, 1, 1))]
    assert accessions_outside_retention(rows) == {"10K-02"}


def test_filed_date_tie_breaks_on_accession_descending() -> None:
    same_day = date(2025, 1, 1)
    rows = [(f"A-{i}", "10-K", same_day) for i in range(4)]
    assert accessions_outside_retention(rows) == {"A-0"}


def test_mixed_form_accession_ranks_as_quarterly() -> None:
    # The SQL's MAX('ANNUAL', 'QUARTERLY') is 'QUARTERLY', so a mixed accession
    # takes a quarterly slot and leaves the annual family alone.
    rows = [*_annual(3), ("MIX", "10-K", date(2026, 1, 1)), ("MIX", "10-Q", date(2026, 1, 1))]
    assert accessions_outside_retention(rows) == set()
    quarterly = [(f"10Q-{i}", "10-Q", date(2025, 1, 1) - timedelta(days=91 * i)) for i in range(8)]
    assert accessions_outside_retention([*quarterly, *rows]) == {"10Q-7"}


def test_custom_horizons() -> None:
    assert accessions_outside_retention(_annual(3), keep_10k=1) == {"10K-01", "10K-02"}
