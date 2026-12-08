"""Universe heat map rules (#1912): day-change fallback, row assembly and scope selection. No database."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from app.services import universe_heatmap as uh
from app.services.market_data import DayChange

_NOW = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)


def _dc(
    *, last: str = "110", prior: str = "100", as_of: date = date(2026, 12, 4), pct: str | None = "0.1"
) -> DayChange:
    return DayChange(
        as_of=as_of,
        prior_date=as_of - timedelta(days=1),
        last_close=Decimal(last),
        prior_close=Decimal(prior),
        change_abs=None if pct is None else Decimal(last) - Decimal(prior),
        change_pct=None if pct is None else Decimal(pct),
        verdict="ok" if pct is not None else "quarantined",
        reasons=(),
    )


class TestResolvePctChange:
    def test_no_quote_falls_back_to_last_two_closes(self) -> None:
        price, pct, source = uh.resolve_pct_change(quote_price=None, quoted_at=None, day_change=_dc(), now=_NOW)
        assert (price, pct, source) == (110.0, 0.1, "close")

    def test_stale_quote_falls_back_to_closes(self) -> None:
        price, pct, source = uh.resolve_pct_change(
            quote_price=999.0, quoted_at=_NOW - timedelta(days=3), day_change=_dc(), now=_NOW
        )
        assert (price, pct, source) == (110.0, 0.1, "close")

    def test_fresh_quote_after_last_session_compares_with_last_close(self) -> None:
        # Last close is yesterday's session; the quote is today's.
        dc = _dc(last="100", prior="90", as_of=date(2026, 12, 3), pct="0.111")
        price, pct, source = uh.resolve_pct_change(quote_price=105.0, quoted_at=_NOW, day_change=dc, now=_NOW)
        assert source == "quote"
        assert price == 105.0
        assert pct == pytest.approx(0.05)

    def test_fresh_quote_on_last_session_compares_with_prior_close(self) -> None:
        # The latest close is already today's, so the day's base is the one before it.
        price, pct, source = uh.resolve_pct_change(quote_price=105.0, quoted_at=_NOW, day_change=_dc(), now=_NOW)
        assert source == "quote"
        assert pct == pytest.approx(0.05)

    def test_quarantined_window_gives_no_change_even_with_a_quote(self) -> None:
        price, pct, source = uh.resolve_pct_change(
            quote_price=105.0, quoted_at=_NOW, day_change=_dc(pct=None), now=_NOW
        )
        assert (pct, source) == (None, None)
        assert price == 110.0

    def test_no_closes_gives_no_change(self) -> None:
        assert uh.resolve_pct_change(quote_price=105.0, quoted_at=_NOW, day_change=None, now=_NOW) == (
            None,
            None,
            None,
        )


def _cand(iid: int, symbol: str, **extra: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "instrument_id": iid,
        "symbol": symbol,
        "company_name": f"{symbol} Inc",
        "currency": "USD",
        "sic": None,
        "total_score": None,
        "data_completeness": None,
        "last": None,
        "bid": None,
        "ask": None,
        "quoted_at": None,
        "scored_at": None,
    }
    base.update(extra)
    return base


class TestAssembleRows:
    def test_orders_by_market_cap_with_capless_last_and_resolves_sector(self) -> None:
        cands = [_cand(1, "SML"), _cand(2, "NOCAP"), _cand(3, "BIG", sic="3571", total_score=0.8)]
        rows = uh.assemble_rows(cands, {1: Decimal("5"), 3: Decimal("50")}, {3: _dc()}, now=_NOW)
        assert [r.symbol for r in rows] == ["BIG", "SML", "NOCAP"]
        big = rows[0]
        assert big.gics_sector == "Information Technology"
        assert big.market_cap == 50.0
        assert big.pct_change == 0.1
        assert big.total_score == 0.8
        # No closes: grey, not zero.
        assert rows[1].pct_change is None
        assert rows[2].market_cap is None

    def test_unmapped_sic_has_no_sector(self) -> None:
        rows = uh.assemble_rows([_cand(1, "X", sic=None)], {1: Decimal("1")}, {}, now=_NOW)
        assert rows[0].gics_sector is None

    def test_live_quote_price_is_native_and_used(self) -> None:
        cands = [_cand(1, "Q", last=105.0, quoted_at=_NOW)]
        rows = uh.assemble_rows(cands, {1: Decimal("1")}, {1: _dc()}, now=_NOW)
        assert rows[0].price == 105.0
        assert rows[0].pct_source == "quote"


def _conn(candidates: list[dict[str, Any]], tradable: int = 0) -> MagicMock:
    cur = MagicMock()
    cur.__enter__.return_value = cur
    cur.__exit__.return_value = False
    cur.fetchall.return_value = candidates
    cur.fetchone.return_value = {"n": tradable}
    conn = MagicMock()
    conn.cursor.return_value = cur
    return conn


class TestLoadHeatmap:
    def _run(self, conn: MagicMock, caps: dict[int, Decimal], **kw: Any) -> uh.HeatmapResult:
        args: dict[str, Any] = {
            "scope": "universe",
            "model_version": "m",
            "limit": 10,
            "top_n": 5,
            "operator_id": None,
            "now": _NOW,
        }
        args.update(kw)
        with (
            patch.object(uh, "load_market_caps", return_value=caps),
            patch.object(uh, "load_day_changes", return_value={}) as ldc,
        ):
            result = uh.load_heatmap(conn, **args)
        self.ldc = ldc
        return result

    def test_limit_keeps_largest_and_counts_omitted(self) -> None:
        cands = [_cand(i, f"S{i}") for i in (1, 2, 3)]
        conn = _conn(cands, tradable=10)
        res = self._run(conn, {1: Decimal("1"), 2: Decimal("3"), 3: Decimal("2")}, limit=2)
        assert [r.symbol for r in res.rows] == ["S2", "S3"]
        assert res.total_in_scope == 3
        assert res.omitted_count == 1
        # Day changes are loaded only for the kept rows.
        assert sorted(self.ldc.call_args.args[1]) == [2, 3]

    def test_universe_reports_tradable_without_a_cap(self) -> None:
        conn = _conn([_cand(1, "A")], tradable=4)
        res = self._run(conn, {1: Decimal("1")})
        assert res.without_market_cap == 3

    @pytest.mark.parametrize(
        ("scope", "needle"),
        [
            ("universe", "ANY(%(cap_ids)s)"),
            ("portfolio", "broker_positions"),
            ("watchlist", "FROM watchlist"),
            ("top_score", "s.rank <= %(top_n)s"),
        ],
    )
    def test_scope_selects_its_where_clause(self, scope: str, needle: str) -> None:
        conn = _conn([])
        self._run(conn, {}, scope=scope)
        sql = conn.cursor.return_value.execute.call_args_list[0].args[0]
        assert needle in sql

    def test_non_universe_scope_keeps_capless_rows_and_counts_them(self) -> None:
        conn = _conn([_cand(1, "A"), _cand(2, "B")])
        res = self._run(conn, {1: Decimal("1")}, scope="portfolio")
        assert [r.symbol for r in res.rows] == ["A", "B"]
        assert res.without_market_cap == 1
