"""#3545 slice 2: recalibrate the long cost model's band table across the whole NYSE session.

    PYTHONPATH=. uv run python -m scripts.calibrate_3545_session_hour_bands > .scratch/calibrate.log 2>&1

Reads the hourly in-session captures (``etoro_session_rate_observations``, slice 1, sql/465) inside the
frozen window ``cost_model.CALIBRATION_WINDOW`` and prints the band table they give beside the frozen
``cost_model.BANDS``. Exit 0 when every frozen band equals the recomputation, 1 otherwise. The capture tables
refuse UPDATE, so a window that has closed gives the same rows on every later run: unlike the v4 table, which
was read off the overwritten ``quotes`` snapshot, this one can be re-derived.

Read-only. Never pipe it into ``head``/``tail``: a pipe returns the pipe's status.

THE RULES (spec ``docs/proposals/etl/2026-10-03-3545-session-rate-capture.md`` §"Slice 2 must decide")
-----------------------------------------------------------------------------------------------------
- Captures: ``complete`` only. ``partial`` captures are counted and their surviving rows' spreads printed
  beside the complete ones, so a stress hour that lost batches is visible rather than silently dropped.
- Spread: ``(ask − bid) / mid × 100`` from one row; the band is chosen on that mid (an as-traded price).
- Admission: ``bid > 0``, ``ask > 0``, ``ask >= bid``, and a ``quote_at`` from the SAME NYSE session as the
  capture (at or after that day's 09:30 ET open). The freshness bound is fixed by construction, not tuned: a
  quote last refreshed before today's open is a price nobody could trade at today. Halted and dormant names
  carry quotes days or weeks old; this rule removes them, and the count is printed.
- Weighting: one row per instrument per session-hour (the capture's ET date and clock hour). When two complete
  captures share an hour (a manual run beside the scheduled one), the earlier capture's row is kept.
- Sessions: only FULL sessions, as the slice-1 wake condition defines them (a complete capture started in
  every scheduled ET hour: 09-15, or 09-12 on a half day). A session with gaps is dropped whole, so it
  cannot tilt the hour mix towards the hours it happened to cover.
- Membership: the capture's own request ledger, i.e. the validated universe AT CAPTURE TIME. The script never
  joins the current universe.
- Statistic: discrete p75 (``percentile_disc``), frozen at 0.001 pp with ROUND_CEILING, as v4 was.
"""

from __future__ import annotations

import sys
import time
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from datetime import time as clock_time
from decimal import Decimal

import psycopg

from app.config import settings
from app.services.cost_model import BANDS, CALIBRATION_LIMITS, CALIBRATION_WINDOW, COST_MODEL_ID, band_for
from app.services.market_calendar import us_market_status
from scripts.report_3545_session_rate_coverage import required_hours
from scripts.verify_2240_cost_model import NY, SESSION_OPEN, _freeze_ready, _percentile_disc

#: The admission vocabulary, in the order the checks run.
NOT_TWO_SIDED = "not_two_sided"
NO_QUOTE_TIME = "no_quote_time"
STALE_QUOTE = "stale_quote"


@dataclass(frozen=True)
class SessionRateRow:
    capture_id: int
    instrument_id: int
    started_at: datetime
    observed_at: datetime
    quote_at: datetime | None
    bid: Decimal | None
    ask: Decimal | None


def spread_pct(bid: Decimal, ask: Decimal) -> Decimal:
    """The round-trip spread as a percent of the mid."""
    return (ask - bid) / ((ask + bid) / 2) * 100


def exclusion_reason(row: SessionRateRow) -> str | None:
    """Why ``row`` cannot calibrate the model, or ``None`` when it can."""
    if row.bid is None or row.ask is None or row.bid <= 0 or row.ask <= 0 or row.ask < row.bid:
        return NOT_TWO_SIDED
    if row.quote_at is None:
        return NO_QUOTE_TIME
    observed = row.observed_at.astimezone(NY)
    if us_market_status(observed.date()) == "closed":
        # The capture job never writes off-session; a row here is a quote from no session at all.
        return STALE_QUOTE
    session_open = datetime.combine(observed.date(), SESSION_OPEN, tzinfo=NY)
    if row.quote_at < session_open:
        return STALE_QUOTE
    return None


@dataclass
class BandSample:
    spreads: list[Decimal] = field(default_factory=list)
    instruments: set[int] = field(default_factory=set)

    def p75(self) -> Decimal:
        return _percentile_disc(self.spreads, percentile=75)

    def frozen_p75(self) -> Decimal:
        return _freeze_ready(self.p75())


@dataclass
class Calibration:
    bands: dict[str, BandSample]
    by_et_hour: dict[int, BandSample]
    excluded: Counter[str]
    duplicates_dropped: int
    sessions: set[str]
    sessions_dropped: set[str]


def calibrate(rows: Iterable[SessionRateRow], *, full_sessions_only: bool = False) -> Calibration:
    """Band every admitted row, one per instrument per session-hour, the earliest capture winning.

    With ``full_sessions_only``, a session counts only when a capture started in every one of its scheduled
    ET hours (the slice-1 wake condition's definition, ``report_3545_session_rate_coverage``); the rest are
    dropped whole, so a short session cannot tilt the hour mix.
    """
    # Counted per session day, so a session dropped below adds nothing to the counts reported for the sample.
    excluded_by_day: dict[str, Counter[str]] = defaultdict(Counter)
    duplicates_by_day: Counter[str] = Counter()
    kept: dict[tuple[int, str, int], tuple[datetime, int, Decimal, Decimal]] = {}
    hours_seen: dict[str, set[int]] = defaultdict(set)
    for row in rows:
        local = row.started_at.astimezone(NY)
        day = local.date().isoformat()
        hours_seen[day].add(local.hour)
        reason = exclusion_reason(row)
        if reason is not None:
            excluded_by_day[day][reason] += 1
            continue
        assert row.bid is not None and row.ask is not None  # exclusion_reason has checked both
        key = (row.instrument_id, day, local.hour)
        candidate = (row.started_at, row.capture_id, (row.bid + row.ask) / 2, spread_pct(row.bid, row.ask))
        previous = kept.get(key)
        if previous is not None:
            duplicates_by_day[day] += 1
            if (previous[0], previous[1]) <= (candidate[0], candidate[1]):
                continue
        kept[key] = candidate
    dropped = (
        {day for day, hours in hours_seen.items() if not required_hours(date.fromisoformat(day)) <= hours}
        if full_sessions_only
        else set()
    )
    bands: dict[str, BandSample] = {band.label: BandSample() for band in BANDS}
    by_hour: dict[int, BandSample] = defaultdict(BandSample)
    for (instrument_id, day, hour), (_started, _capture, mid, spread) in kept.items():
        if day in dropped:
            continue
        for sample in (bands[band_for(mid).label], by_hour[hour]):
            sample.spreads.append(spread)
            sample.instruments.add(instrument_id)
    excluded: Counter[str] = Counter()
    for day, reasons in excluded_by_day.items():
        if day not in dropped:
            excluded.update(reasons)
    return Calibration(
        bands=bands,
        by_et_hour=dict(by_hour),
        excluded=excluded,
        duplicates_dropped=sum(n for day, n in duplicates_by_day.items() if day not in dropped),
        sessions={day for (_i, day, _h) in kept} - dropped,
        sessions_dropped=dropped,
    )


def cited_figures(result: Calibration) -> list[str]:
    """The figures ``cost_model.CALIBRATION_LIMITS`` 1-3 must quote, as they are written there."""
    first, last = min(result.by_et_hour), max(result.by_et_hour)
    return [
        f"{result.by_et_hour[first].p75():.3f}% at {first:02d}:37",
        f"{result.by_et_hour[last].p75():.3f}% at {last:02d}:37",
        f"{sum(len(b.spreads) for b in result.bands.values()):,} instrument-hours",
        " / ".join(f"{len(result.bands[band.label].instruments):,}" for band in BANDS),
        f"{len(result.sessions)} full sessions",
    ]


_ROWS_SQL = """
    SELECT o.capture_id, o.instrument_id, c.started_at, o.observed_at, o.quote_at, o.bid, o.ask
    FROM etoro_session_rate_observations o
    JOIN etoro_session_rate_captures c USING (capture_id)
    WHERE c.status = %(status)s AND c.started_at >= %(start)s AND c.started_at < %(end)s
"""

_CAPTURES_SQL = """
    SELECT status, count(*) FROM etoro_session_rate_captures
    WHERE started_at >= %(start)s AND started_at < %(end)s GROUP BY status ORDER BY status
"""


def _load(conn: psycopg.Connection, status: str, start: datetime, end: datetime, *, full: bool) -> Calibration:
    with conn.cursor(name=f"calibrate_{status}") as cur:
        cur.itersize = 50_000
        cur.execute(_ROWS_SQL, {"status": status, "start": start, "end": end})
        return calibrate((SessionRateRow(*row) for row in cur), full_sessions_only=full)


def _window() -> tuple[datetime, datetime]:
    first, last = CALIBRATION_WINDOW
    return (
        datetime.combine(first, clock_time(0), tzinfo=NY),
        datetime.combine(last + timedelta(days=1), clock_time(0), tzinfo=NY),
    )


def main() -> int:
    started = time.monotonic()
    start, end = _window()
    print(f"[calibrate #3545] model {COST_MODEL_ID}", flush=True)
    print(f"  window {CALIBRATION_WINDOW[0]} .. {CALIBRATION_WINDOW[1]} (ET dates, inclusive)", flush=True)
    with psycopg.connect(settings.database_url) as conn:
        conn.execute("SET statement_timeout = '600s'")
        captures = conn.execute(_CAPTURES_SQL, {"start": start, "end": end}).fetchall()
        print("  captures " + ", ".join(f"{status} {n}" for status, n in captures), flush=True)
        complete = _load(conn, "complete", start, end, full=True)
        # A partial capture never completes a session, so its rows are read without the full-session filter.
        partial = _load(conn, "partial", start, end, full=False)

    admitted = sum(len(b.spreads) for b in complete.bands.values())
    print(
        f"  full sessions {len(complete.sessions)}   sessions dropped as not full {len(complete.sessions_dropped)}"
        f"   admitted instrument-hours {admitted:,}"
    )
    print(
        f"  in full sessions: excluded {dict(complete.excluded)}   "
        f"repeats in one hour dropped {complete.duplicates_dropped:,}"
    )

    problems: list[str] = []
    print("\n  band        n instrument-hours   instruments   p75 measured   p75 frozen-ready   p75 in model")
    for band in BANDS:
        sample = complete.bands[band.label]
        if not sample.spreads:
            problems.append(f"band {band.label} has no admitted row")
            continue
        frozen = sample.frozen_p75()
        print(
            f"  {band.label:<10} {len(sample.spreads):>19,}   {len(sample.instruments):>11,}   "
            f"{sample.p75():>12.6f}   {frozen:>16}   {band.p75_spread_pct:>12}"
        )
        if frozen != band.p75_spread_pct or len(sample.spreads) != band.sample_size:
            problems.append(
                f"band {band.label}: recomputed p75 {frozen} on n={len(sample.spreads)}, "
                f"model has {band.p75_spread_pct} on n={band.sample_size}"
            )

    print("\n  by ET clock hour (capture fires at :37)   n   p50   p75")
    for hour in sorted(complete.by_et_hour):
        sample = complete.by_et_hour[hour]
        p50 = _percentile_disc(sample.spreads, percentile=50)
        print(f"  {hour:02d}:37   {len(sample.spreads):>9,}   {p50:.4f}   {sample.p75():.4f}")

    # Limits 1-3 quote figures from this run; one that no longer matches is a stale limit, not prose.
    problems.extend(
        f"CALIBRATION_LIMITS 1-3 do not quote {figure!r}"
        for figure in cited_figures(complete)
        if figure not in " ".join(CALIBRATION_LIMITS[:3])
    )

    print("\n  partial captures' surviving rows (not in the model)   n   p75")
    for band in BANDS:
        sample = partial.bands[band.label]
        p75 = f"{sample.p75():.4f}" if sample.spreads else "—"
        print(f"  {band.label:<10} {len(sample.spreads):>9,}   {p75}")

    print(f"\n  problems: {len(problems)}")
    for problem in problems:
        print(f"    {problem}")
    print(f"  elapsed {time.monotonic() - started:.1f}s", flush=True)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
