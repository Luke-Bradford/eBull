"""#3869: ``filing_date`` is EDGAR's published Date Filed, carried beside ``filed_at`` by every discovery parser.

Pure tests: the parsers and the shock reader's knowledge time. The DB half is ``test_3869_filing_date_db.py``.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

from app.providers.implementations.sec_daily_index import parse_daily_index
from app.providers.implementations.sec_getcurrent import parse_getcurrent_atom
from app.providers.implementations.sec_submissions import parse_submissions_page
from app.services.strategy_shock_mechanism import DEFINITION, sec_knowledge_at


def _submissions(accepted: str | None) -> dict[str, object]:
    return {
        "filings": {
            "recent": {
                "accessionNumber": ["0000320193-26-000042"],
                "filingDate": ["2026-11-30"],
                "form": ["8-K"],
                "acceptanceDateTime": [accepted] if accepted is not None else [],
                "primaryDocument": ["a.htm"],
            }
        }
    }


def test_submissions_filing_date_is_filing_date_while_filed_at_keeps_acceptance() -> None:
    rows, _ = parse_submissions_page(_submissions("2026-12-01T02:56:15.000Z"), cik="320193")
    assert rows[0].filing_date == date(2026, 11, 30)
    # filed_at is unchanged by #3869: still the JSON acceptance value.
    assert rows[0].filed_at == datetime(2026, 12, 1, 2, 56, 15, tzinfo=UTC)


def test_submissions_without_acceptance_still_carries_filing_date() -> None:
    rows, _ = parse_submissions_page(_submissions(None), cik="320193")
    assert rows[0].filing_date == date(2026, 11, 30)
    assert rows[0].filed_at == datetime(2026, 11, 30, tzinfo=UTC)


_INDEX_HEAD = b"CIK|Company Name|Form Type|Date Filed|Filename\n-----------\n"


def test_daily_index_compact_date() -> None:
    body = _INDEX_HEAD + b"320193|Apple Inc.|8-K|20261130|edgar/data/320193/0000320193-26-000042.txt\n"
    (row,) = parse_daily_index(body, default_filed_at=date(2026, 11, 30))
    assert row.filing_date == date(2026, 11, 30)


def test_master_index_iso_date() -> None:
    body = _INDEX_HEAD + b"320193|Apple Inc.|8-K|2026-11-30|edgar/data/320193/0000320193-26-000042.txt\n"
    (row,) = parse_daily_index(body, default_filed_at=date(2026, 10, 1))
    assert row.filing_date == date(2026, 11, 30)


def test_unparseable_index_date_leaves_filing_date_null_and_filed_at_fallback_unchanged() -> None:
    body = _INDEX_HEAD + b"320193|Apple Inc.|8-K|not-a-date|edgar/data/320193/0000320193-26-000042.txt\n"
    (row,) = parse_daily_index(body, default_filed_at=date(2026, 10, 1))
    assert row.filing_date is None
    assert row.filed_at == datetime(2026, 10, 1, tzinfo=UTC)


def _atom(summary: str | None) -> bytes:
    summary_el = f'<summary type="html">{summary}</summary>' if summary is not None else ""
    return f"""<?xml version="1.0" encoding="ISO-8859-1" ?>
<feed xmlns="http://www.w3.org/2005/Atom">
<entry>
<title>4 - ALTERITY THERAPEUTICS LTD (0001131343) (Issuer)</title>
<link rel="alternate" type="text/html"
 href="https://www.sec.gov/Archives/edgar/data/1131343/000213020526000003/0002130205-26-000003-index.htm"/>
{summary_el}
<updated>2026-11-30T21:56:15-05:00</updated>
<category scheme="https://www.sec.gov/" label="form type" term="4"/>
<id>urn:tag:sec.gov,2008:accession-number=0002130205-26-000003</id>
</entry>
</feed>""".encode()


def test_atom_summary_filed_date_is_the_filing_date_not_the_utc_instant_date() -> None:
    # The live feed's shape (2026-12-01): accepted 21:56 ET, which is the next UTC day, dated 2026-11-30.
    summary = (
        " &lt;b&gt;Filed:&lt;/b&gt; 2026-11-30 &lt;b&gt;AccNo:&lt;/b&gt; 0002130205-26-000003"
        " &lt;b&gt;Size:&lt;/b&gt; 5 KB"
    )
    (row,) = parse_getcurrent_atom(_atom(summary))
    assert row.filing_date == date(2026, 11, 30)
    assert row.filed_at == datetime(2026, 12, 1, 2, 56, 15, tzinfo=UTC)


def test_atom_without_summary_has_no_filing_date() -> None:
    (row,) = parse_getcurrent_atom(_atom(None))
    assert row.filing_date is None


def test_shock_knowledge_time_uses_filing_date_not_the_instant_utc_date() -> None:
    # Accepted Thursday 2026-11-12 21:56 ET and dated that day; its UTC instant falls on Friday. The next
    # open after the filing date is Friday 09:30 ET; after the UTC date it would be Monday.
    assert sec_knowledge_at(
        filed_at=datetime(2026, 11, 13, 2, 56, tzinfo=UTC),  # Thursday 21:56 ET, Friday in UTC
        accepted_at=None,
        filing_date=date(2026, 11, 12),
    ) == datetime(2026, 11, 13, 14, 30, tzinfo=UTC)


def test_shock_knowledge_time_falls_back_to_filed_at_date_without_filing_date() -> None:
    assert sec_knowledge_at(
        filed_at=datetime(2026, 11, 13, 2, 56, tzinfo=UTC),
        accepted_at=None,
        filing_date=None,
    ) == datetime(2026, 11, 16, 14, 30, tzinfo=UTC)


def test_shock_definition_names_the_filing_date_policy() -> None:
    assert DEFINITION.version == 2
    assert DEFINITION.missing_sec_acceptance_policy == "next-regular-session-open-after-filing-date"
