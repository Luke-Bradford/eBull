"""Universe heat map (#1912): one row per instrument for a treemap sized by market cap, coloured by day change.

Read-only. The pure rules (``resolve_pct_change``, ``assemble_rows``) do no I/O; ``load_heatmap`` reads the
candidates for a scope and wires them together.

Day change prefers a fresh live quote and falls back to the last two daily closes (``load_day_changes``), so the map
renders when no live quotes are reachable. ``load_day_changes`` is quarantine-aware: a window it refuses gives no
change here either (grey), never a substituted one.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Final, Literal
from uuid import UUID

import psycopg
import psycopg.rows

from app.services.market_data import DayChange, load_day_changes
from app.services.sector_classification import resolve_sector_spdr
from app.services.valuation import resolve_quote_price

HeatmapScope = Literal["universe", "portfolio", "watchlist", "top_score"]
PctSource = Literal["quote", "close"]

# A quote older than this is treated as absent. eToro quotes are unreachable in some environments and a stale mark
# must not be read as today's move.
QUOTE_FRESH_FOR: Final = timedelta(hours=24)

# The market-cap read goes through the ``instrument_valuation`` view, which costs seconds over the whole universe.
# The cap moves once a day, so one read is shared for a few minutes.
_MARKET_CAP_TTL_SECONDS: Final = 300.0
_cap_lock = threading.Lock()
_cap_cache: tuple[float, dict[int, Decimal]] | None = None


@dataclass(frozen=True)
class HeatmapRow:
    instrument_id: int
    symbol: str
    company_name: str
    gics_sector: str | None
    market_cap: float | None
    pct_change: float | None
    pct_source: PctSource | None
    price: float | None
    currency: str | None
    total_score: float | None
    data_completeness: float | None


@dataclass(frozen=True)
class HeatmapResult:
    rows: list[HeatmapRow]
    total_in_scope: int
    omitted_count: int
    without_market_cap: int
    scored_at: datetime | None


def resolve_pct_change(
    *,
    quote_price: float | None,
    quoted_at: datetime | None,
    day_change: DayChange | None,
    now: datetime,
) -> tuple[float | None, float | None, PctSource | None]:
    """``(price, fractional change, source)`` for one instrument.

    A fresh live quote is compared with the close it follows: the latest close when the quote was taken after that
    session, else the one before it (the latest close then already is today's). No quote, a stale quote, or a quote
    with no verified close to compare against falls back to the last two closes. With no usable day change the
    change is ``None`` (grey) and the price is whatever is known.
    """
    close_price = float(day_change.last_close) if day_change is not None else None
    # A suppressed (quarantined) window carries no change; a quote cannot rescue it because its prior close is the
    # operand the verdict condemned.
    if day_change is None or day_change.change_pct is None:
        return close_price, None, None
    fresh = (
        quote_price is not None
        and quote_price > 0
        and quoted_at is not None
        and timedelta(0) <= now - quoted_at <= QUOTE_FRESH_FOR
    )
    if fresh and quote_price is not None and quoted_at is not None:
        prior = day_change.last_close if quoted_at.date() > day_change.as_of else day_change.prior_close
        if prior > 0:
            return quote_price, quote_price / float(prior) - 1.0, "quote"
    return close_price, float(day_change.change_pct), "close"


def assemble_rows(
    candidates: Sequence[Mapping[str, object]],
    caps: Mapping[int, Decimal],
    day_changes: Mapping[int, DayChange],
    *,
    now: datetime,
) -> list[HeatmapRow]:
    """Join candidates with caps and day changes, largest market cap first (cap-less rows last, by symbol)."""
    rows: list[HeatmapRow] = []
    for c in candidates:
        iid = int(c["instrument_id"])  # type: ignore[call-overload]
        quote_price = resolve_quote_price(
            _opt_float(c.get("last")),
            _opt_float(c.get("bid")),
            _opt_float(c.get("ask")),
        )
        price, pct, source = resolve_pct_change(
            quote_price=quote_price,
            quoted_at=c.get("quoted_at"),  # type: ignore[arg-type]
            day_change=day_changes.get(iid),
            now=now,
        )
        cap = caps.get(iid)
        sector = resolve_sector_spdr(c.get("sic"))  # type: ignore[arg-type]
        rows.append(
            HeatmapRow(
                instrument_id=iid,
                symbol=str(c["symbol"]),
                company_name=str(c["company_name"]),
                gics_sector=sector.gics_sector if sector is not None else None,
                market_cap=float(cap) if cap is not None else None,
                pct_change=pct,
                pct_source=source,
                price=price,
                currency=c.get("currency"),  # type: ignore[arg-type]
                total_score=_opt_float(c.get("total_score")),
                data_completeness=_opt_float(c.get("data_completeness")),
            )
        )
    rows.sort(key=lambda r: (r.market_cap is None, -(r.market_cap or 0.0), r.symbol))
    return rows


def _opt_float(value: object) -> float | None:
    return None if value is None else float(value)  # type: ignore[arg-type]


def load_market_caps(conn: psycopg.Connection[object]) -> dict[int, Decimal]:
    """Live point-in-time market cap per instrument; instruments with no published cap are absent. Cached."""
    global _cap_cache
    with _cap_lock:  # held across the load so concurrent cold requests run the query once
        if _cap_cache is not None and time.monotonic() - _cap_cache[0] < _MARKET_CAP_TTL_SECONDS:
            return _cap_cache[1]
        with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
            cur.execute("SELECT instrument_id, market_cap_live FROM instrument_valuation WHERE market_cap_live > 0")
            caps = {int(iid): cap for iid, cap in cur.fetchall()}  # type: ignore[call-overload]
        _cap_cache = (time.monotonic(), caps)
    return caps


def clear_market_cap_cache() -> None:
    global _cap_cache
    with _cap_lock:
        _cap_cache = None


# Scope -> WHERE fragment. Hardcoded: the request value is only ever a dict key, never part of the SQL text.
_SCOPE_WHERE: Final[dict[str, str]] = {
    "universe": "i.is_tradable = TRUE AND i.instrument_id = ANY(%(cap_ids)s)",
    "portfolio": (
        "EXISTS (SELECT 1 FROM broker_positions bp WHERE bp.instrument_id = i.instrument_id AND bp.units > 0)"
    ),
    "watchlist": (
        "EXISTS (SELECT 1 FROM watchlist w WHERE w.instrument_id = i.instrument_id AND w.operator_id = %(op)s)"
    ),
    "top_score": (
        # coverage.filings_status (sql/036) and scores.rank (sql/007) both exist as migrated columns.
        "i.is_tradable = TRUE AND c.filings_status = 'analysable' AND s.rank IS NOT NULL AND s.rank <= %(top_n)s"
    ),
}


def load_heatmap(
    conn: psycopg.Connection[object],
    *,
    scope: HeatmapScope,
    model_version: str,
    limit: int,
    top_n: int,
    operator_id: UUID | None,
    now: datetime,
) -> HeatmapResult:
    caps = load_market_caps(conn)
    # instrument_sec_profile.instrument_id is its PRIMARY KEY (sql/051), so its LEFT JOIN cannot fan out rows.
    sql = f"""
        WITH latest AS (
            SELECT MAX(scored_at) AS scored_at FROM scores WHERE model_version = %(mv)s
        )
        SELECT i.instrument_id, i.symbol, i.company_name, i.currency, p.sic,
               s.total_score, s.data_completeness,
               q.last, q.bid, q.ask, q.quoted_at,
               (SELECT scored_at FROM latest) AS scored_at
        FROM instruments i
        LEFT JOIN instrument_sec_profile p USING (instrument_id)
        LEFT JOIN coverage c USING (instrument_id)
        LEFT JOIN scores s
               ON s.instrument_id = i.instrument_id
              AND s.model_version = %(mv)s
              AND s.scored_at = (SELECT scored_at FROM latest)
        LEFT JOIN quotes q ON q.instrument_id = i.instrument_id
        WHERE {_SCOPE_WHERE[scope]}
    """  # noqa: S608  — hardcoded fragment only
    params: dict[str, object] = {"mv": model_version, "cap_ids": list(caps), "top_n": top_n, "op": operator_id}
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(sql, params)  # type: ignore[arg-type]
        candidates = cur.fetchall()
        without_market_cap = 0
        if scope == "universe":
            cur.execute("SELECT COUNT(*) AS n FROM instruments WHERE is_tradable = TRUE")
            total_tradable = cur.fetchone()["n"]  # type: ignore[index]
            # Non-tradable ids are removed by the is_tradable filter, so candidates only holds tradable cap ids.
            without_market_cap = max(int(total_tradable) - len(candidates), 0)  # type: ignore[call-overload]
        else:
            without_market_cap = sum(1 for c in candidates if int(c["instrument_id"]) not in caps)  # type: ignore[call-overload]

    scored_at = candidates[0]["scored_at"] if candidates else None  # type: ignore[assignment]
    # Order and cap on market cap BEFORE loading day changes, so the price_daily read covers only the kept rows.
    ordered = sorted(
        candidates,
        key=lambda c: (
            int(c["instrument_id"]) not in caps,  # type: ignore[call-overload]
            -float(caps.get(int(c["instrument_id"]), 0)),  # type: ignore[call-overload]
            str(c["symbol"]),
        ),
    )
    kept = ordered[:limit]
    day_changes = load_day_changes(conn, [int(c["instrument_id"]) for c in kept])  # type: ignore[call-overload]
    rows = assemble_rows(kept, caps, day_changes, now=now)
    return HeatmapResult(
        rows=rows,
        total_in_scope=len(candidates),
        omitted_count=max(len(candidates) - len(kept), 0),
        without_market_cap=without_market_cap,
        scored_at=scored_at,
    )
