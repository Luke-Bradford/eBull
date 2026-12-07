"""#509: Companies House company_number seeding for uk_equity instruments."""

from __future__ import annotations

from app.providers.implementations.companies_house import CompanySearchHit, _normalise_company_search
from app.services.companies_house_seed import normalise_company_name, pick_company_match, seed_company_numbers


def _hit(number: str, title: str, status: str | None = "active") -> CompanySearchHit:
    return CompanySearchHit(company_number=number, title=title, company_status=status, company_type="plc")


def test_normalise_strips_legal_form_and_punctuation() -> None:
    assert normalise_company_name("Marks & Spencer Group PLC") == "MARKS AND SPENCER GROUP"
    assert normalise_company_name("MARKS AND SPENCER GROUP P.L.C.") == "MARKS AND SPENCER GROUP"
    assert normalise_company_name("Foo Limited") == normalise_company_name("FOO LTD")


def test_pick_match_unambiguous_active() -> None:
    hits = [_hit("00102498", "BP P.L.C."), _hit("99999999", "BP PENSION TRUSTEES LTD")]
    assert pick_company_match("BP plc", hits) == "00102498"


def test_pick_match_rejects_ambiguous_and_inactive() -> None:
    assert pick_company_match("Foo plc", [_hit("1", "FOO PLC"), _hit("2", "FOO LIMITED")]) is None
    assert pick_company_match("Foo plc", [_hit("1", "FOO PLC", "dissolved")]) is None
    assert pick_company_match("Foo plc", []) is None
    assert pick_company_match("iShares Core S&P 500 UCITS ETF", [_hit("1", "ISHARES PLC")]) is None


def test_pick_match_same_number_twice_is_one_match() -> None:
    assert pick_company_match("Foo plc", [_hit("1", "FOO PLC"), _hit("1", "Foo plc")]) == "1"


def test_normalise_company_search_drops_incomplete_items() -> None:
    hits = _normalise_company_search(
        [{"company_number": "1", "title": "A", "company_status": "active"}, {"title": "no number"}, "junk"]
    )
    assert [h.company_number for h in hits] == ["1"]


class _FakeCursor:
    def __init__(self, rows: list[tuple[int, str, str]] | None = None, rowcount: int = 1) -> None:
        self._rows = rows or []
        self.rowcount = rowcount

    def fetchall(self) -> list[tuple[int, str, str]]:
        return self._rows


class _FakeConn:
    def __init__(self, rows: list[tuple[int, str, str]]) -> None:
        self._rows = rows
        self.inserted: list[tuple[int, str]] = []

    def execute(self, sql: str, params: dict[str, object]) -> _FakeCursor:
        if sql.lstrip().startswith("SELECT"):
            return _FakeCursor(self._rows)
        self.inserted.append((int(params["iid"]), str(params["value"])))  # type: ignore[call-overload]
        return _FakeCursor()


class _FakeProvider:
    def __init__(self, table: dict[str, list[CompanySearchHit]]) -> None:
        self._table = table

    def search_companies(self, query: str, *, items_per_page: int = 20) -> list[CompanySearchHit]:
        if query == "Boom plc":
            raise RuntimeError("boom")
        return self._table.get(query, [])


def test_seed_writes_matches_and_skips_unmatched() -> None:
    conn = _FakeConn([(1, "BP.L", "BP plc"), (2, "XYZ.L", "Unknown Co plc"), (3, "B.L", "Boom plc")])
    provider = _FakeProvider({"BP plc": [_hit("00102498", "BP P.L.C.")]})
    summary = seed_company_numbers(conn, provider)  # type: ignore[arg-type]
    assert conn.inserted == [(1, "00102498")]
    assert (summary.candidates, summary.seeded, summary.unmatched, summary.errors) == (3, 1, 1, 1)
    assert summary.seeded_instrument_ids == ("1",)


def test_normalise_only_strips_trailing_legal_words() -> None:
    assert normalise_company_name("Public Storage Co") == "PUBLIC STORAGE"
    assert normalise_company_name("Storage") != normalise_company_name("Public Storage Co")
    assert normalise_company_name("Foo Public Limited Company") == "FOO"


class _WriteFailConn(_FakeConn):
    def __init__(self, rows: list[tuple[int, str, str]], *, rowcount: int = 1, fail_on: int | None = None) -> None:
        super().__init__(rows)
        self._rowcount = rowcount
        self._fail_on = fail_on

    def execute(self, sql: str, params: dict[str, object]) -> _FakeCursor:
        if sql.lstrip().startswith("SELECT"):
            return _FakeCursor(self._rows)
        if params["iid"] == self._fail_on:
            raise RuntimeError("unique violation")
        return _FakeCursor(rowcount=self._rowcount)


def test_seed_counts_write_error_and_keeps_going() -> None:
    conn = _WriteFailConn([(1, "BP.L", "BP plc"), (2, "FOO.L", "Foo plc")], fail_on=1)
    provider = _FakeProvider({"BP plc": [_hit("1", "BP PLC")], "Foo plc": [_hit("2", "FOO PLC")]})
    summary = seed_company_numbers(conn, provider)  # type: ignore[arg-type]
    assert (summary.seeded, summary.errors) == (1, 1)


def test_seed_counts_conflicts_separately_from_unmatched() -> None:
    conn = _WriteFailConn([(1, "BP.L", "BP plc")], rowcount=0)
    provider = _FakeProvider({"BP plc": [_hit("1", "BP PLC")]})
    summary = seed_company_numbers(conn, provider)  # type: ignore[arg-type]
    assert (summary.seeded, summary.unmatched, summary.conflicts) == (0, 0, 1)


def test_pick_match_rejects_non_company_types() -> None:
    fund = CompanySearchHit(company_number="9", title="FOO", company_status="active", company_type="icvc")
    assert pick_company_match("Foo plc", [fund]) is None
