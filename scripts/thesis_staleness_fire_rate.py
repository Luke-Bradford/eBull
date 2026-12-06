"""#2063 — trailing-30d fire rate of the thesis staleness-v2 data-driven rules.

Spec: ``docs/specs/thesis/2026-07-16-thesis-staleness-v2.md`` (acceptance gate:
the PROVISIONAL ``price_move`` threshold must sit at ~2-8%/month on the real
corpus, else retune before the wide backfill).

``thesis_runs.trigger`` only records manual/cascade/scheduled (sql/218), so the
stale *reason* is never stored. The rate is therefore measured two ways, both
through the SAME helpers ``find_stale_instruments`` uses:

1. LIVE — one ``find_stale_instruments(tier=None)`` full-population scan today.
2. REPLAY — for each of the trailing 30 days, the latest thesis as of that day
   evaluated against that day's close and news mass (price_move, band_exit,
   news_spike only; the cadence/event rules are out of scope). The headline
   monthly rate is distinct instruments that fired at least once, over the
   analysable tradable population.

Read-only: the connection is opened read_only, so the database enforces it. Usage:
    uv run python -m scripts.thesis_staleness_fire_rate [--as-of YYYY-MM-DD]

``--as-of`` ends the replay window (the LIVE scan is always wall-clock now): a
corpus that stopped regenerating needs the window pointed at its active period.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal

import psycopg
import psycopg.rows

from app.config import settings
from app.services.thesis import (
    _band_exit_fired,
    _evaluable_prices,
    _news_spike_ratio,
    _price_move_pct,
    find_stale_instruments,
)

REASONS = ("price_move", "band_exit", "news_spike")
WINDOW_DAYS = 30
#: Target monthly fire rate for price_move (fvb R-retune precedent, #2021/#2022).
PRICE_MOVE_BAND: tuple[float, float] = (0.02, 0.08)

SWEEP_THRESHOLDS = (0.30, 0.35, 0.40, 0.45, 0.50, 0.60)

Verdict = Literal["below", "in_band", "above"]


@dataclass(frozen=True)
class DayRow:
    """One instrument's rule inputs as of a replay day."""

    instrument_id: int
    close_now: float | None
    close_now_date: date | None
    close_at_mint: float | None
    bear: float | None
    bull: float | None
    m7: float
    m30: float


@dataclass(frozen=True)
class ReasonStats:
    instruments: int
    monthly_rate: float
    mean_daily_rate: float


def replay_day(rows: Sequence[DayRow], day: date) -> dict[int, str]:
    """instrument_id -> first-matching v2 reason (price_move > band_exit >
    news_spike, the order ``find_stale_instruments`` uses). Names that fire
    nothing are absent."""
    fired: dict[int, str] = {}
    for r in rows:
        prices = _evaluable_prices(r.close_now, r.close_at_mint, r.close_now_date, day)
        if prices is not None:
            now_px, mint_px = prices
            if _price_move_pct(now_px, mint_px) is not None:
                fired[r.instrument_id] = "price_move"
                continue
            if r.bear is not None and r.bull is not None and _band_exit_fired(now_px, mint_px, r.bear, r.bull):
                fired[r.instrument_id] = "band_exit"
                continue
        if _news_spike_ratio(r.m7, r.m30) is not None:
            fired[r.instrument_id] = "news_spike"
    return fired


def peak_moves(days: Sequence[tuple[date, Sequence[DayRow]]]) -> dict[int, float]:
    """instrument_id -> largest |move since mint| over the window, price-evaluable
    days only (same guard as the rule). Feeds the threshold sweep."""
    peak: dict[int, float] = {}
    for day, rows in days:
        for r in rows:
            prices = _evaluable_prices(r.close_now, r.close_at_mint, r.close_now_date, day)
            if prices is not None:
                move = abs(prices[0] - prices[1]) / prices[1]
                peak[r.instrument_id] = max(peak.get(r.instrument_id, 0.0), move)
    return peak


def sweep(peak: Mapping[int, float], population: int, thresholds: Sequence[float]) -> dict[float, float]:
    """threshold -> share of the population whose peak move reached it."""
    if population <= 0:
        return {t: 0.0 for t in thresholds}
    return {t: sum(1 for m in peak.values() if m >= t) / population for t in thresholds}


def summarise(days: Sequence[Mapping[int, str]], population: int) -> dict[str, ReasonStats]:
    out: dict[str, ReasonStats] = {}
    for reason in REASONS:
        distinct = {iid for d in days for iid, why in d.items() if why == reason}
        daily = [sum(1 for why in d.values() if why == reason) for d in days]
        if population <= 0 or not days:
            out[reason] = ReasonStats(len(distinct), 0.0, 0.0)
            continue
        out[reason] = ReasonStats(
            instruments=len(distinct),
            monthly_rate=len(distinct) / population,
            mean_daily_rate=sum(n / population for n in daily) / len(days),
        )
    return out


def band_verdict(monthly_rate: float) -> Verdict:
    lo, hi = PRICE_MOVE_BAND
    if monthly_rate < lo:
        return "below"
    if monthly_rate > hi:
        return "above"
    return "in_band"


# Same shape as the find_stale_instruments SELECT, parameterised on the replay
# day: latest thesis created before the day ends, close at-or-before the day,
# mint close at-or-before the thesis date, news mass over the 7d/30d windows
# ending at the day's end. Population filter matches the live scan's
# is_tradable + analysable gate; the live scan's coverage tier filter is dropped
# (tier=None) to cover the full population.
_DAY_SQL = """
SELECT
    i.instrument_id,
    lt.bear_value, lt.bull_value,
    pn.close AS close_now, pn.price_date AS close_now_date,
    pm.close AS close_at_mint,
    COALESCE(nm.m7, 0) AS m7, COALESCE(nm.m30, 0) AS m30
FROM instruments i
JOIN coverage c ON c.instrument_id = i.instrument_id
JOIN LATERAL (
    SELECT t.created_at, t.bear_value, t.bull_value
    FROM theses t
    WHERE t.instrument_id = i.instrument_id AND t.created_at < %(end)s
    ORDER BY t.created_at DESC, t.thesis_version DESC, t.thesis_id DESC
    LIMIT 1
) lt ON TRUE
LEFT JOIN LATERAL (
    SELECT p.close, p.price_date FROM price_daily p
    WHERE p.instrument_id = i.instrument_id AND p.price_date <= %(day)s
    ORDER BY p.price_date DESC LIMIT 1
) pn ON TRUE
LEFT JOIN LATERAL (
    SELECT p.close FROM price_daily p
    WHERE p.instrument_id = i.instrument_id AND p.price_date <= lt.created_at::date
    ORDER BY p.price_date DESC LIMIT 1
) pm ON TRUE
LEFT JOIN LATERAL (
    SELECT
        COALESCE(SUM(n.importance_score) FILTER (WHERE n.event_time >= %(end)s - INTERVAL '7 days'), 0) AS m7,
        COALESCE(SUM(n.importance_score), 0) AS m30
    FROM news_events n
    WHERE n.instrument_id = i.instrument_id
      AND n.event_time >= %(end)s - INTERVAL '30 days'
      AND n.event_time <= %(end)s
      AND n.importance_score IS NOT NULL
) nm ON TRUE
WHERE i.is_tradable = TRUE AND c.filings_status = 'analysable'
  AND (%(max_age)s::int IS NULL OR lt.created_at >= %(end)s - make_interval(days => %(max_age)s::int))
"""


def _f(v: object) -> float | None:
    return None if v is None else float(v)  # type: ignore[arg-type]


def load_day(conn: psycopg.Connection[object], day: date, max_age_days: int | None) -> list[DayRow]:
    end = datetime.combine(day + timedelta(days=1), datetime.min.time(), tzinfo=UTC)
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(_DAY_SQL, {"end": end, "day": day, "max_age": max_age_days})  # type: ignore[arg-type]
        return [
            DayRow(
                instrument_id=r["instrument_id"],
                close_now=_f(r["close_now"]),
                close_now_date=r["close_now_date"],
                close_at_mint=_f(r["close_at_mint"]),
                bear=_f(r["bear_value"]),
                bull=_f(r["bull_value"]),
                m7=_f(r["m7"]) or 0.0,
                m30=_f(r["m30"]) or 0.0,
            )
            for r in cur.fetchall()
        ]


def main() -> None:
    ap = argparse.ArgumentParser(description="Trailing-30d staleness-v2 fire rate (#2063)")
    ap.add_argument("--as-of", type=date.fromisoformat, default=None, help="end of the 30d window (default today)")
    today = ap.parse_args().as_of or datetime.now(tz=UTC).date()
    with psycopg.connect(settings.database_url) as conn:
        conn.read_only = True
        live = Counter(s.reason for s in find_stale_instruments(conn, tier=None))
        print(f"as of {today}")
        print("LIVE full-pop scan, wall-clock now (all reasons; event_*/no_thesis shadow the v2 rules):", dict(live))
        for label, max_age in (("HEADLINE thesis age <=30d", WINDOW_DAYS), ("DIAGNOSTIC any thesis age", None)):
            days: list[dict[int, str]] = []
            loaded: list[tuple[date, list[DayRow]]] = []
            seen: set[int] = set()
            for back in range(WINDOW_DAYS):
                day = today - timedelta(days=back)
                rows = load_day(conn, day, max_age)  # type: ignore[arg-type]
                seen.update(r.instrument_id for r in rows)
                loaded.append((day, rows))
                days.append(replay_day(rows, day))
            stats = summarise(days, len(seen))
            print(f"-- {label}; population (instruments with a qualifying thesis on any day) = {len(seen)}")
            for reason in REASONS:
                s = stats[reason]
                print(
                    f"REPLAY {reason:<10} distinct={s.instruments:<4} monthly={s.monthly_rate:.2%} "
                    f"mean_daily={s.mean_daily_rate:.2%}"
                )
            lo, hi = PRICE_MOVE_BAND
            swept = sweep(peak_moves(loaded), len(seen), SWEEP_THRESHOLDS)
            print("price_move monthly rate by threshold:", {f"{t:.2f}": f"{r:.1%}" for t, r in swept.items()})
            print(f"price_move vs {lo:.0%}-{hi:.0%} band: {band_verdict(stats['price_move'].monthly_rate)}")


if __name__ == "__main__":
    main()
