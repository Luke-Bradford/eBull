"""#189 Track 2: discovery sweep, snapshots, gain history and ranking against a real database."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import httpx
import psycopg
import pytest

from app.providers.implementations.etoro_social import SocialResponse
from app.services.copy_trader_discovery import DISCOVERY_PERIOD, DiscoveryPartial, run_discovery
from app.services.copy_trader_scoring import rank_traders

T0 = datetime(2026, 12, 6, 22, 37, tzinfo=UTC)


def _item(cid: int, **extra: Any) -> dict[str, Any]:
    return {
        "customerId": cid,
        "userName": f"u{cid}",
        "riskScore": 3,
        "maxMonthlyRiskScore": 3,
        "copiers": 100 * cid,
        "copiersGain": 10.0,
        "profitableMonthsPct": 70.0,
        "peakToValley": -10.0,
        "countryId": 219,
        "popularInvestor": True,
        **extra,
    }


class _Source:
    def __init__(self, items: list[dict[str, Any]], gain: dict[str, SocialResponse | Exception] | None = None) -> None:
        self.items, self.gain = items, gain or {}

    def search_people(self, params: dict[str, str | int | bool], page: int) -> SocialResponse:
        items = self.items if page == 1 else []
        return SocialResponse(200, {"totalItems": len(self.items), "items": items}, T0)

    def get_gain(self, username: str) -> SocialResponse:
        out = self.gain.get(
            username,
            SocialResponse(
                200,
                {
                    "monthly": [{"timestamp": "2026-10-01T00:00:00Z", "gain": 2.5}],
                    "yearly": [{"timestamp": "2025-01-01T00:00:00Z", "gain": 20.0}],
                },
                T0,
            ),
        )
        if isinstance(out, Exception):
            raise out
        return out


def _count(conn: psycopg.Connection[Any], table: str) -> int:
    return int(conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0])  # type: ignore[index]  # noqa: S608


def test_sweep_populates_unmirrored_traders_and_leaves_mirrored_identity(
    ebull_test_conn: psycopg.Connection[Any],
) -> None:
    conn = ebull_test_conn
    conn.execute(
        "INSERT INTO copy_traders (parent_cid, parent_username) VALUES (1, 'mirrored_name')",
    )
    result = run_discovery(conn, _Source([_item(1), _item(2)]), clock=lambda: T0)
    assert (result.traders_seen, result.traders_new) == (2, 1)
    names = dict(conn.execute("SELECT parent_cid, parent_username FROM copy_traders").fetchall())
    assert names == {1: "mirrored_name", 2: "u2"}
    row = conn.execute(
        "SELECT country_id, popular_investor, last_discovery_scan_at FROM copy_traders WHERE parent_cid=1"
    )
    assert row.fetchone() == (219, True, T0)
    assert _count(conn, "copy_mirrors") == 0


def test_rerun_is_idempotent_and_gain_history_populated(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    source = _Source([_item(1), _item(2)])
    run_discovery(conn, source, clock=lambda: T0)
    counts = {t: _count(conn, t) for t in ("copy_traders", "copy_trader_snapshots", "copy_trader_gain_history")}
    again = run_discovery(conn, source, clock=lambda: T0)
    assert again.traders_new == 0
    assert counts == {t: _count(conn, t) for t in counts}
    assert counts == {"copy_traders": 2, "copy_trader_snapshots": 2, "copy_trader_gain_history": 4}


def test_failed_gain_fetch_commits_sweep_then_raises(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    source = _Source([_item(1), _item(2)], gain={"u2": httpx.ConnectError("boom")})
    with pytest.raises(DiscoveryPartial):
        run_discovery(conn, source, clock=lambda: T0)
    assert _count(conn, "copy_trader_snapshots") == 2
    assert _count(conn, "copy_trader_gain_history") == 2


def test_rank_traders_orders_by_quality(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    items = [_item(1, copiers=10, riskScore=9, maxMonthlyRiskScore=9), _item(2, copiers=9000, riskScore=1)]
    run_discovery(conn, _Source(items), clock=lambda: T0)
    ranked = rank_traders(conn, DISCOVERY_PERIOD)
    assert [t.parent_cid for t in ranked] == [2, 1]


def test_full_gain_body_kept_once_per_fetch_even_when_empty(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    empty = SocialResponse(200, {"monthly": [], "yearly": [], "extra": "kept"}, T0)
    result = run_discovery(conn, _Source([_item(1), _item(2)], gain={"u2": empty}), clock=lambda: T0)
    assert result.snapshots_written == 2
    raws = dict(conn.execute("SELECT parent_cid, raw_payload FROM copy_trader_gain_fetches").fetchall())
    assert raws[2] == {"monthly": [], "yearly": [], "extra": "kept"}
    assert len(raws[1]["monthly"]) == 1 and len(raws) == 2
    assert _count(conn, "copy_trader_gain_history") == 2  # only u1 parsed rows; u2 body kept, zero rows


def test_malformed_search_row_is_skipped_not_fatal(ebull_test_conn: psycopg.Connection[Any]) -> None:
    conn = ebull_test_conn
    result = run_discovery(conn, _Source([_item(1), {"customerId": None}, _item(2)]), clock=lambda: T0)  # type: ignore[list-item]
    assert result.traders_seen == 2
    assert _count(conn, "copy_traders") == 2
