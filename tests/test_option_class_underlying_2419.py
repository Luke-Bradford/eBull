"""#2419 — derive an option class's underlying from SEC's Official List, failing closed.

The rule is derived by construction from the list itself (not a published SEC formulation): a CALL/PUT class
``C`` maps to the underlying ``U`` iff exactly one non-option row has ``U[:6] == C[:6]`` and ``U[8] == C[8]``.
"""

from __future__ import annotations

from decimal import Decimal

import psycopg
import pytest

from app.providers.implementations.sec_13f import ThirteenFHolding
from app.services.cusip_resolver import sweep_resolvable_unresolved_cusips
from app.services.option_class_underlying import (
    contradicts_class,
    load_option_class_map,
    recover_option_class_holding,
    resolve_option_class,
    store_option_class_underlyings,
)
from app.services.sec_13f_securities_list import (
    OptionClassUnderlying,
    ThirteenFSecurity,
    derive_option_class_underlyings,
    tombstone_option_pseudo_cusips,
)
from tests.fixtures.ebull_test_db import ebull_test_conn  # noqa: F401 — fixture re-export


def _sec(cusip: str, desc: str, *, name: str = "ISSUER", status: str = "E") -> ThirteenFSecurity:
    return ThirteenFSecurity(cusip=cusip, issuer_name=name, description=desc, is_added_since_last=False, status=status)


def test_alphabet_classes_split_on_char_nine() -> None:
    # The ticket's example: both share issuer6 02079K and both options are 90x/95x; char 9 separates them.
    secs = [
        _sec("02079K107", "CAP STK CL C", name="ALPHABET INC"),
        _sec("02079K305", "CAP STK CL A", name="ALPHABET INC"),
        _sec("02079K907", "CALL", name="ALPHABET INC"),
        _sec("02079K957", "PUT", name="ALPHABET INC"),
        _sec("02079K905", "CALL", name="ALPHABET INC"),
        _sec("02079K955", "PUT", name="ALPHABET INC"),
    ]
    got = derive_option_class_underlyings(secs)
    assert got == {
        "02079K907": OptionClassUnderlying("02079K907", "02079K107", "CALL"),
        "02079K957": OptionClassUnderlying("02079K957", "02079K107", "PUT"),
        "02079K905": OptionClassUnderlying("02079K905", "02079K305", "CALL"),
        "02079K955": OptionClassUnderlying("02079K955", "02079K305", "PUT"),
    }


def test_apple_single_underlying() -> None:
    secs = [_sec("037833100", "COM"), _sec("037833900", "CALL"), _sec("037833950", "PUT")]
    got = derive_option_class_underlyings(secs)
    assert got["037833900"].underlying_cusip == "037833100"
    assert got["037833950"].put_call == "PUT"


def test_two_candidates_sharing_issuer_and_check_char_fail_closed() -> None:
    # ETF trusts: 00162Q205 and 00162Q395 both end in 5 -> the class cannot be placed.
    secs = [_sec("00162Q205", "ETF"), _sec("00162Q395", "ETF"), _sec("00162Q905", "CALL"), _sec("00162Q955", "PUT")]
    assert derive_option_class_underlyings(secs) == {}


def test_no_candidate_is_no_derivation() -> None:
    assert derive_option_class_underlyings([_sec("037833900", "CALL")]) == {}


def test_a_warrant_is_a_candidate_so_it_makes_the_class_ambiguous() -> None:
    secs = [_sec("037833100", "COM"), _sec("037833110", "WTS"), _sec("037833900", "CALL")]
    # both end in 0 -> two candidates -> fail closed rather than guess the common share
    assert derive_option_class_underlyings(secs) == {}


def test_compound_call_description_is_not_an_option_class() -> None:
    # sql/274: BMO notes carry "CALL NRGU 45"; they are real securities, so they are candidates, not classes.
    secs = [_sec("063679427", "CALL NRGU 45"), _sec("063679907", "CALL")]
    got = derive_option_class_underlyings(secs)
    assert got["063679907"].underlying_cusip == "063679427"


def test_deleted_rows_still_count_as_candidates_and_as_classes() -> None:
    secs = [_sec("037833100", "COM", status="D"), _sec("037833900", "CALL", status="D")]
    assert derive_option_class_underlyings(secs)["037833900"].underlying_cusip == "037833100"


def test_class_and_filer_putcall_agreement() -> None:
    assert not contradicts_class("CALL", "CALL")
    assert not contradicts_class("CALL", None)
    assert not contradicts_class("PUT", "put")
    assert contradicts_class("CALL", "PUT")


_UNDER = "241900105"  # AAA-class underlying
_CALL = "241900905"
_PUT = "241900955"


def _seed(conn: psycopg.Connection[tuple], *, iid: int = 241_901) -> None:
    conn.execute("DELETE FROM option_class_underlyings WHERE option_cusip LIKE '2419%%'")
    conn.execute("DELETE FROM unresolved_13f_cusips WHERE cusip LIKE '2419%%'")
    conn.execute("DELETE FROM external_identifiers WHERE identifier_value LIKE '2419%%'")
    conn.execute(
        "INSERT INTO instruments (instrument_id, symbol, company_name, exchange, currency, is_tradable) "
        "VALUES (%s, 'T2419', 'T2419 Corp', '4', 'USD', TRUE) ON CONFLICT (instrument_id) DO NOTHING",
        (iid,),
    )
    conn.execute(
        "INSERT INTO external_identifiers (instrument_id, provider, identifier_type, identifier_value, is_primary) "
        "VALUES (%s, 'sec', 'cusip', %s, FALSE)",
        (iid, _UNDER),
    )
    store_option_class_underlyings(
        conn,
        [OptionClassUnderlying(_CALL, _UNDER, "CALL"), OptionClassUnderlying(_PUT, _UNDER, "PUT")],
        year=2026,
        quarter=3,
    )
    conn.commit()


def _holding(cusip: str, put_call: str | None) -> ThirteenFHolding:
    return ThirteenFHolding(
        cusip=cusip,
        name_of_issuer="T2419 CORP",
        title_of_class="COM",
        value_usd=Decimal(1000),
        shares_or_principal=Decimal(10),
        shares_or_principal_type="SH",
        put_call=put_call,  # type: ignore[arg-type]
        investment_discretion="SOLE",
        voting_sole=Decimal(10),
        voting_shared=Decimal(0),
        voting_none=Decimal(0),
    )


@pytest.mark.integration
class TestRecoveryDb:
    def test_class_resolves_to_underlying_without_minting_a_mapping(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed(conn)
        assert resolve_option_class(conn, _CALL) == (241_901, "CALL")
        assert load_option_class_map(conn)[_PUT] == (241_901, "PUT")
        n = conn.execute("SELECT count(*) FROM external_identifiers WHERE identifier_value = %s", (_CALL,)).fetchone()
        assert n == (0,)  # the class is never itself mapped

    def test_put_call_is_forced_from_the_class_and_a_contradiction_is_not_recovered(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed(conn)
        blank = recover_option_class_holding(conn, _holding(_CALL, None))
        assert blank is not None and blank[0] == 241_901 and blank[1].put_call == "CALL"  # never EQUITY
        assert recover_option_class_holding(conn, _holding(_CALL, "PUT")) is None
        assert recover_option_class_holding(conn, _holding("241900100", None)) is None  # not a class

    def test_conflicting_later_derivation_disputes_the_class(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed(conn)
        store_option_class_underlyings(conn, [OptionClassUnderlying(_CALL, "241900205", "CALL")], year=2026, quarter=4)
        conn.commit()
        assert resolve_option_class(conn, _CALL) is None
        assert resolve_option_class(conn, _PUT) == (241_901, "PUT")

    def test_tombstone_skips_a_recoverable_class_and_sweep_promotes_it(
        self,
        ebull_test_conn: psycopg.Connection[tuple],  # noqa: F811
    ) -> None:
        conn = ebull_test_conn
        _seed(conn)
        for cusip in (_CALL, "241900999"):  # recoverable class, and a class with no derivation
            conn.execute(
                "INSERT INTO unresolved_13f_cusips (cusip, name_of_issuer, last_accession_number)"
                " VALUES (%s, 'T', 'x')",
                (cusip,),
            )
        conn.commit()
        secs = [
            _sec(_CALL, "CALL"),
            _sec("241900999", "CALL"),
        ]
        assert tombstone_option_pseudo_cusips(conn, secs) == 1  # only the unrecoverable one
        report = sweep_resolvable_unresolved_cusips(conn, via_option_class=True)
        conn.commit()
        assert report.promoted == 1
        rows = dict(
            conn.execute(
                "SELECT cusip, resolution_status FROM unresolved_13f_cusips WHERE cusip LIKE '2419%%'"
            ).fetchall()
        )
        assert rows == {_CALL: "resolved_via_option_class", "241900999": "option_pseudo_cusip"}
