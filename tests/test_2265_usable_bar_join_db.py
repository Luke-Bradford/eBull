"""#2265 — the JOIN form of the usable-bar filter keeps its fail-closed semantics.

DB tier on purpose: the invariants are properties of the query plan (a missing
quarantine row is NULL, and ``NOT NULL`` is NULL), not of the Python.
"""

from __future__ import annotations

from datetime import date
from typing import Any, LiteralString, cast

import psycopg

from app.services.price_quarantine import RULE_SET_VERSION
from app.services.price_quarantine_store import (
    usable_bar_join_sql,
    usable_bar_params,
    usable_bar_where_sql,
)

_FIRST = date(2021, 1, 4)
_LAST = date(2021, 1, 8)
_DAYS = [date(2021, 1, d) for d in (1, 4, 5, 6, 7, 8, 11)]  # 1st and 11th are outside coverage


def _seed(conn: psycopg.Connection[Any], iid: int, *, version: str | None) -> None:
    conn.execute(
        "INSERT INTO instruments (instrument_id,symbol,company_name,is_tradable) VALUES (%s,%s,%s,TRUE)",
        (iid, f"T2265.{iid}", "t2265"),
    )
    for d in _DAYS:
        conn.execute("INSERT INTO price_daily (instrument_id, price_date, close) VALUES (%s,%s,10)", (iid, d))
    if version is not None:
        conn.execute(
            "INSERT INTO price_quarantine_coverage (instrument_id, rule_set_version, first_bar, last_bar,"
            " bars_evaluated, transitions_evaluated) VALUES (%s,%s,%s,%s,5,4)",
            (iid, version, _FIRST, _LAST),
        )


def _usable(conn: psycopg.Connection[Any], iid: int) -> list[date]:
    sql = cast(
        "LiteralString",
        f"SELECT p.price_date FROM price_daily p {usable_bar_join_sql('p')} "
        f"WHERE p.instrument_id = %(iid)s AND {usable_bar_where_sql()} ORDER BY 1",
    )
    rows = conn.execute(
        sql,
        {**usable_bar_params(), "iid": iid},
    ).fetchall()
    return [r[0] for r in rows]


def test_clean_bars_inside_coverage_are_usable_and_quarantined_or_outside_are_not(
    ebull_test_conn: psycopg.Connection[Any],
) -> None:
    _seed(ebull_test_conn, 926501, version=RULE_SET_VERSION)
    ebull_test_conn.execute(
        "INSERT INTO price_bar_quarantine (instrument_id, price_date, return_usable, range_usable,"
        " provisional, rules, rule_set_version) VALUES (926501,%s,FALSE,TRUE,FALSE,ARRAY['B1'],%s)",
        (date(2021, 1, 6), RULE_SET_VERSION),
    )
    # A range-only verdict does not gate: this filter reads return_usable alone.
    ebull_test_conn.execute(
        "INSERT INTO price_bar_quarantine (instrument_id, price_date, return_usable, range_usable,"
        " provisional, rules, rule_set_version) VALUES (926501,%s,TRUE,FALSE,FALSE,ARRAY['B2'],%s)",
        (date(2021, 1, 7), RULE_SET_VERSION),
    )
    # 1/6 quarantined; 1/1 and 1/11 outside the evaluated range; the sparse-absence
    # bars (NULL verdict) inside the range are clean.
    assert _usable(ebull_test_conn, 926501) == [date(2021, 1, d) for d in (4, 5, 7, 8)]


def test_an_instrument_never_evaluated_is_not_usable(ebull_test_conn: psycopg.Connection[Any]) -> None:
    _seed(ebull_test_conn, 926502, version=None)
    assert _usable(ebull_test_conn, 926502) == []


def test_an_instrument_evaluated_at_another_rule_set_is_not_usable(
    ebull_test_conn: psycopg.Connection[Any],
) -> None:
    _seed(ebull_test_conn, 926503, version="stale-rule-set")
    assert _usable(ebull_test_conn, 926503) == []
