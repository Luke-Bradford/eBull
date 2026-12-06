"""Trader discovery sweep + historical gain snapshots (#189 Track 2).

Walks eToro's ``people/search`` for popular investors, upserts each into ``copy_traders``
(traders we are not copying included), records the served stats in ``copy_trader_snapshots``
with a deterministic quality score, then pulls the monthly/yearly gain series of the top
traders into ``copy_trader_gain_history``.

Read-only against the broker. Every write is an upsert, so a re-run on the same UTC day
overwrites that day's rows and nothing duplicates. Track 1a's identity columns
(``parent_username``, ``first_seen_at``) are never rewritten for a trader we already hold;
discovery only fills its own columns.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, Final, Protocol

import httpx
import psycopg

from app.providers.implementations.etoro_social import SocialResponse
from app.services.copy_trader_scoring import (
    QUALITY_SCORE_VERSION,
    TraderMetrics,
    trader_quality_score,
)

logger = logging.getLogger(__name__)

#: ``people/search`` period the snapshot stats describe.
DISCOVERY_PERIOD: Final = "OneYearAgo"
SEARCH_PAGE_SIZE: Final = 100
MAX_SEARCH_PAGES: Final = 50
#: How many of the best-scored traders get their gain series fetched each run.
GAIN_TOP_N: Final = 100

SEARCH_PARAMS: Final[Mapping[str, str | int | bool]] = {
    "period": DISCOVERY_PERIOD,
    "popularInvestor": True,
    "isTestAccount": False,
    "pageSize": SEARCH_PAGE_SIZE,
}

_UNAVAILABLE_STATUSES: Final = frozenset({403, 404})


class DiscoverySource(Protocol):
    def search_people(self, params: dict[str, str | int | bool], page: int) -> SocialResponse: ...

    def get_gain(self, username: str) -> SocialResponse: ...


@dataclass(frozen=True)
class DiscoveryResult:
    traders_seen: int
    traders_new: int
    snapshots_written: int
    gain_traders_fetched: int
    gain_traders_failed: int
    gain_rows_written: int


class DiscoveryPartial(RuntimeError):
    """Raised AFTER the sweep committed, when some gain fetches failed, so the job run records a failure."""

    def __init__(self, message: str, result: DiscoveryResult) -> None:
        super().__init__(message)
        self.result = result


def _num(value: object) -> float | None:
    if value is None or isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


def _int(value: object) -> int | None:
    if value is None or isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


@dataclass(frozen=True)
class Trader:
    cid: int
    username: str
    country_id: int | None
    popular_investor: bool | None
    metrics: TraderMetrics
    stats: Mapping[str, float | int | None]
    raw: Mapping[str, Any]


def parse_search_item(item: object) -> Trader:
    """One ``people/search`` row. ``ValueError`` when it lacks the identity fields."""
    if not isinstance(item, dict):
        raise ValueError("people/search row is not an object")
    cid = _int(item.get("customerId"))
    username = item.get("userName")
    if cid is None or not isinstance(username, str) or not username:
        raise ValueError(f"people/search row lacks customerId/userName: customerId={item.get('customerId')!r}")
    popular = item.get("popularInvestor")
    stats: dict[str, float | int | None] = {
        "gain": _num(item.get("gain")),
        "risk_score": _int(item.get("riskScore")),
        "max_daily_risk_score": _int(item.get("maxDailyRiskScore")),
        "max_monthly_risk_score": _int(item.get("maxMonthlyRiskScore")),
        "copiers": _int(item.get("copiers")),
        "copiers_gain": _num(item.get("copiersGain")),
        "win_ratio": _num(item.get("winRatio")),
        "profitable_weeks_pct": _num(item.get("profitableWeeksPct")),
        "profitable_months_pct": _num(item.get("profitableMonthsPct")),
        "peak_to_valley": _num(item.get("peakToValley")),
        "weeks_since_registration": _int(item.get("weeksSinceRegistration")),
    }
    return Trader(
        cid=cid,
        username=username,
        country_id=_int(item.get("countryId")),
        popular_investor=popular if isinstance(popular, bool) else None,
        metrics=TraderMetrics(
            risk_score=_int(stats["risk_score"]),
            max_monthly_risk_score=_int(stats["max_monthly_risk_score"]),
            copiers=_int(stats["copiers"]),
            copiers_gain=_num(stats["copiers_gain"]),
            profitable_weeks_pct=_num(stats["profitable_weeks_pct"]),
            profitable_months_pct=_num(stats["profitable_months_pct"]),
            peak_to_valley=_num(stats["peak_to_valley"]),
        ),
        stats=stats,
        raw=item,
    )


def walk_search(source: DiscoverySource) -> list[Trader]:
    """Every search page, deduplicated by customer id (first occurrence wins)."""
    traders: dict[int, Trader] = {}
    page = 1
    while True:
        if page > MAX_SEARCH_PAGES:
            raise ValueError(f"people/search still returning rows after {MAX_SEARCH_PAGES} pages")
        response = source.search_people(dict(SEARCH_PARAMS), page)
        body = response.body
        if not isinstance(body, dict) or not isinstance(body.get("items"), list):
            raise ValueError(f"people/search page {page} lacks an items list")
        items = body["items"]
        for item in items:
            try:
                trader = parse_search_item(item)
            except ValueError:
                logger.warning(
                    "copy_trader_discovery: skipping malformed people/search row on page %d", page, exc_info=True
                )
                continue
            traders.setdefault(trader.cid, trader)
        total = body.get("totalItems")
        if not items or not isinstance(total, int) or isinstance(total, bool) or page * SEARCH_PAGE_SIZE >= total:
            break
        page += 1
    return list(traders.values())


def _parse_series(body: object, key: str) -> list[tuple[datetime, float]]:
    series = body.get(key) if isinstance(body, dict) else None
    out: list[tuple[datetime, float]] = []
    if not isinstance(series, list):
        return out
    for entry in series:
        if not isinstance(entry, dict):
            continue
        ts, gain = entry.get("timestamp"), _num(entry.get("gain"))
        if not isinstance(ts, str) or gain is None:
            continue
        try:
            when = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except ValueError:
            continue
        out.append((when if when.tzinfo else when.replace(tzinfo=UTC), gain))
    return out


_UPSERT_TRADER_SQL = """
INSERT INTO copy_traders (parent_cid, parent_username, first_seen_at, updated_at,
                          country_id, popular_investor, last_discovery_scan_at)
VALUES (%(cid)s, %(username)s, %(now)s, %(now)s, %(country_id)s, %(popular)s, %(now)s)
ON CONFLICT (parent_cid) DO UPDATE SET
    country_id             = COALESCE(EXCLUDED.country_id, copy_traders.country_id),
    popular_investor       = COALESCE(EXCLUDED.popular_investor, copy_traders.popular_investor),
    last_discovery_scan_at = EXCLUDED.last_discovery_scan_at
RETURNING (xmax = 0) AS inserted
"""

_UPSERT_SNAPSHOT_SQL = """
INSERT INTO copy_trader_snapshots (
    parent_cid, captured_on, period, captured_at,
    gain, risk_score, max_daily_risk_score, max_monthly_risk_score, copiers, copiers_gain,
    win_ratio, profitable_weeks_pct, profitable_months_pct, peak_to_valley, weeks_since_registration,
    quality_score, quality_score_version, raw_payload
) VALUES (
    %(cid)s, %(captured_on)s, %(period)s, %(now)s,
    %(gain)s, %(risk_score)s, %(max_daily_risk_score)s, %(max_monthly_risk_score)s, %(copiers)s, %(copiers_gain)s,
    %(win_ratio)s, %(profitable_weeks_pct)s, %(profitable_months_pct)s, %(peak_to_valley)s,
    %(weeks_since_registration)s, %(quality_score)s, %(version)s, %(raw)s
)
ON CONFLICT (parent_cid, captured_on, period) DO UPDATE SET
    captured_at = EXCLUDED.captured_at,
    gain = EXCLUDED.gain, risk_score = EXCLUDED.risk_score,
    max_daily_risk_score = EXCLUDED.max_daily_risk_score,
    max_monthly_risk_score = EXCLUDED.max_monthly_risk_score,
    copiers = EXCLUDED.copiers, copiers_gain = EXCLUDED.copiers_gain,
    win_ratio = EXCLUDED.win_ratio, profitable_weeks_pct = EXCLUDED.profitable_weeks_pct,
    profitable_months_pct = EXCLUDED.profitable_months_pct, peak_to_valley = EXCLUDED.peak_to_valley,
    weeks_since_registration = EXCLUDED.weeks_since_registration,
    quality_score = EXCLUDED.quality_score, quality_score_version = EXCLUDED.quality_score_version,
    raw_payload = EXCLUDED.raw_payload
"""

_UPSERT_GAIN_SQL = """
INSERT INTO copy_trader_gain_history (parent_cid, granularity, period_start, gain, captured_at)
VALUES (%(cid)s, %(granularity)s, %(period_start)s, %(gain)s, %(now)s)
ON CONFLICT (parent_cid, granularity, period_start) DO UPDATE SET
    gain = EXCLUDED.gain, captured_at = EXCLUDED.captured_at
"""

_UPSERT_GAIN_FETCH_SQL = """
INSERT INTO copy_trader_gain_fetches (parent_cid, captured_on, captured_at, raw_payload)
VALUES (%(cid)s, %(captured_on)s, %(now)s, %(raw)s)
ON CONFLICT (parent_cid, captured_on) DO UPDATE SET
    captured_at = EXCLUDED.captured_at, raw_payload = EXCLUDED.raw_payload
"""


def run_discovery(
    conn: psycopg.Connection[Any],
    source: DiscoverySource,
    *,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    gain_top_n: int = GAIN_TOP_N,
) -> DiscoveryResult:
    """One discovery sweep. Commits once; raises ``DiscoveryPartial`` afterwards if any gain fetch failed."""
    traders = walk_search(source)
    now = clock()
    captured_on: date = now.astimezone(UTC).date()

    scored: list[tuple[Trader, float | None]] = [(t, trader_quality_score(t.metrics)) for t in traders]
    new = snapshots = 0
    with conn.transaction():
        for trader, score in scored:
            row = conn.execute(
                _UPSERT_TRADER_SQL,
                {
                    "cid": trader.cid,
                    "username": trader.username,
                    "now": now,
                    "country_id": trader.country_id,
                    "popular": trader.popular_investor,
                },
            ).fetchone()
            if row is not None and row[0]:
                new += 1
            snap = conn.execute(
                _UPSERT_SNAPSHOT_SQL,
                {
                    **trader.stats,
                    "cid": trader.cid,
                    "captured_on": captured_on,
                    "period": DISCOVERY_PERIOD,
                    "now": now,
                    "quality_score": score,
                    "version": QUALITY_SCORE_VERSION if score is not None else None,
                    "raw": json.dumps(trader.raw),
                },
            )
            snapshots += snap.rowcount

    top = sorted((p for p in scored if p[1] is not None), key=lambda p: (-(p[1] or 0.0), p[0].cid))[:gain_top_n]
    fetched = failed = gain_rows = 0
    for trader, _ in top:
        try:
            response = source.get_gain(trader.username)
        except httpx.HTTPError:
            logger.warning("copy_trader_discovery: gain fetch failed for cid %d", trader.cid, exc_info=True)
            failed += 1
            continue
        if response.status in _UNAVAILABLE_STATUSES:
            continue
        if not 200 <= response.status < 300:
            logger.warning("copy_trader_discovery: gain fetch for cid %d returned HTTP %d", trader.cid, response.status)
            failed += 1
            continue
        with conn.transaction():
            conn.execute(
                _UPSERT_GAIN_FETCH_SQL,
                {
                    "cid": trader.cid,
                    "captured_on": captured_on,
                    "now": response.observed_at,
                    "raw": json.dumps(response.body),
                },
            )
            for granularity, key in (("monthly", "monthly"), ("yearly", "yearly")):
                for when, gain in _parse_series(response.body, key):
                    conn.execute(
                        _UPSERT_GAIN_SQL,
                        {
                            "cid": trader.cid,
                            "granularity": granularity,
                            "period_start": when,
                            "gain": gain,
                            "now": response.observed_at,
                        },
                    )
                    gain_rows += 1
        fetched += 1

    result = DiscoveryResult(
        traders_seen=len(traders),
        traders_new=new,
        snapshots_written=snapshots,
        gain_traders_fetched=fetched,
        gain_traders_failed=failed,
        gain_rows_written=gain_rows,
    )
    if failed:
        raise DiscoveryPartial(f"{failed} of {len(top)} gain fetches failed; sweep committed ({result})", result)
    return result


__all__ = [
    "DISCOVERY_PERIOD",
    "GAIN_TOP_N",
    "DiscoveryPartial",
    "DiscoveryResult",
    "DiscoverySource",
    "Trader",
    "parse_search_item",
    "run_discovery",
    "walk_search",
]
