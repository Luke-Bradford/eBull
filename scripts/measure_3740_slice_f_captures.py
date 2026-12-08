"""#3740 slice F v5: what the three eToro captures can supply for obligations 6, 7 and 9.

Spec: ``docs/research/2026-10-10-3740-slice-f-forward-capture.md`` §"v5: measured on the captures". Read-only; it
reads live dev-DB state, so every run prints its own as-of time and writes its figures to
``docs/research/3740-slice-f-capture-measurement.json``.

Population: tradable eToro stocks (``instrument_type_id`` 5) on its US exchanges 4, 5 and 33, the step-3 spec's
eToro US-equity listing. Measured:

* **M0, coverage:** distinct days per capture and the NYSE sessions with no own-session close captured.
* **M1, obligation 6 (raw close):** the own-session close (``etoro_session_close_captures``, the first capture of each
  instrument-session) beside the official daily close for the same session (``closingPrices.daily`` in the first
  closing-price capture whose daily date is that session). Both beside today's ``price_daily`` close. Also cut to the
  1,000 largest by a size proxy (latest SEC shares outstanding times the last captured close).
* **M2, obligation 7 (splits):** per instrument, the ratio of the own-session close to today's back-adjusted
  ``price_daily`` close across captured sessions. A split eToro has applied since the capture steps that ratio on its
  session (:func:`ratio_steps`). Large raw moves with no step are listed as unexplained (:func:`unexplained_jumps`),
  apart from those that cross an uncaptured open session (:func:`split_at_capture_gaps`).
* **M3, obligation 9 (dividends):** each calendar capture parsed by
  :func:`app.services.etoro_dividend_calendar.parse_calendar`. Per (ticker, ex-date): the days from ex-date to first
  sighting, amount revisions, and the share that maps to one population instrument. Amounts beside the 8-K
  ``dividend_events`` row with the same instrument and an ex- or record date within three days.
* **M4, the dry run per month-end s(M):** SPY's own-session bar (else ``SESSION_MISSING``); how many population
  names have an own-session close, an official daily close, and an official close in any later closing-price
  capture's ``monthly`` field; and how many have #3621's 15 MAX returns from own-session closes.

    PYTHONPATH=. uv run python scripts/measure_3740_slice_f_captures.py
"""

from __future__ import annotations

import gzip
import json
import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from statistics import median
from typing import Any, Final, LiteralString

import psycopg

from app.config import settings
from app.services.etoro_dividend_calendar import parse_calendar
from app.services.market_calendar import us_market_status

OUT: Final = Path(__file__).resolve().parents[1] / "docs/research/3740-slice-f-capture-measurement.json"
#: eToro's US exchanges in the step-3 population (Nasdaq, NYSE, and 33), stock type only.
US_EXCHANGES: Final = ("4", "5", "33")
STOCK_TYPE: Final = 5
#: A ratio change smaller than this is Bid rounding or a re-fetched bar, not a corporate action.
STEP_TOLERANCE: Final = 0.02
#: The slice F v4 unexplained-jump screen (§F8): |ln(P_q / P_p)| > ln 1.6.
JUMP_LOG: Final = math.log(1.6)
#: A dividend_events row within this many days of the calendar ex-date is the same event.
MATCH_DAYS: Final = 3
STATEMENT_TIMEOUT: Final = "300s"
TIMEOUT_SQL: Final = "SELECT set_config('statement_timeout', %s, false)"
#: #3621's MAX: at least 15 adjacent-session returns in the window.
MAX_MIN_RETURNS: Final = 15
#: The step-3 universe size, for the large-cap cut of M1.
LARGE_CAP_COUNT: Final = 1000


@dataclass(frozen=True)
class ClosingRow:
    official: float | None
    daily: tuple[date, float] | None
    monthly: tuple[date, float] | None


@dataclass(frozen=True)
class Step:
    previous: date
    session: date
    #: The later session's captured-to-adjusted ratio over the earlier one's.
    ratio: float


@dataclass(frozen=True)
class CalendarSighting:
    captured_on: date
    ticker: str
    ex_date: date
    amount: float


def _price(value: Any) -> float | None:
    try:
        p = float(value)
    except TypeError, ValueError:
        return None
    return p if math.isfinite(p) and p > 0 else None


def _dated(block: Any) -> tuple[date, float] | None:
    if not isinstance(block, Mapping):
        return None
    price = _price(block.get("price"))
    stamp = block.get("date")
    if price is None or not isinstance(stamp, str) or len(stamp) < 10:
        return None
    day = date.fromisoformat(stamp[:10])
    return None if day.year < 2000 else (day, price)


def parse_closing_prices(body: bytes) -> dict[int, ClosingRow]:
    """One closing-price capture's rows by instrument id. A price of 0 or -1 (eToro's "none") is ``None``."""
    data = json.loads(body)
    if not isinstance(data, list):
        raise ValueError("closing-price body is not a JSON array")
    out: dict[int, ClosingRow] = {}
    for item in data:
        if not isinstance(item, Mapping) or not isinstance(item.get("instrumentId"), int):
            continue
        prices = item.get("closingPrices") or {}
        out[item["instrumentId"]] = ClosingRow(
            official=_price(item.get("officialClosingPrice")),
            daily=_dated(prices.get("daily")),
            monthly=_dated(prices.get("monthly")),
        )
    return out


def agreement(pairs: Sequence[tuple[float, float]]) -> dict[str, Any]:
    """How closely the second price of each pair matches the first: exact count, median and tail relative gaps."""
    if not pairs:
        return {"pairs": 0}
    gaps = sorted(abs(b / a - 1) for a, b in pairs)
    return {
        "pairs": len(pairs),
        "exact": sum(1 for a, b in pairs if a == b),
        "median_abs_rel": median(gaps),
        "p99_abs_rel": gaps[min(len(gaps) - 1, math.ceil(0.99 * len(gaps)) - 1)],
        "beyond_1pct": sum(1 for g in gaps if g > 0.01),
        "beyond_10pct": sum(1 for g in gaps if g > 0.10),
    }


def ratio_steps(captured: Mapping[date, float], adjusted: Mapping[date, float]) -> list[Step]:
    """Sessions where the captured-to-adjusted ratio moves by more than ``STEP_TOLERANCE`` from the previous
    session both sides hold. A split eToro applied after the capture leaves earlier sessions at ratio k, later at 1."""
    common = sorted(d for d in captured if d in adjusted and captured[d] > 0 and adjusted[d] > 0)
    steps: list[Step] = []
    for p, q in zip(common, common[1:], strict=False):
        move = (captured[q] / adjusted[q]) / (captured[p] / adjusted[p])
        if abs(move - 1) > STEP_TOLERANCE:
            steps.append(Step(p, q, move))
    return steps


def split_steps(steps: Sequence[Step]) -> tuple[list[Step], list[date]]:
    """Split ``steps`` into persistent ones (candidate splits) and one-bar revisions: a step at q that the next step,
    at the following session, reverses to within ``STEP_TOLERANCE`` means only q's bar differs, not the basis."""
    splits: list[Step] = []
    revised: list[date] = []
    i = 0
    while i < len(steps):
        s = steps[i]
        n = steps[i + 1] if i + 1 < len(steps) else None
        if n is not None and n.previous == s.session and abs(s.ratio * n.ratio - 1) <= STEP_TOLERANCE:
            revised.append(s.session)
            i += 2
            continue
        splits.append(s)
        i += 1
    return splits, revised


def unexplained_jumps(captured: Mapping[date, float], steps: Iterable[Step]) -> list[tuple[date, date]]:
    """Consecutive captured sessions whose raw close moves beyond ×1.6 with no ratio step in between."""
    sessions = sorted(d for d, p in captured.items() if p > 0)
    spans = [(s.previous, s.session) for s in steps]
    out: list[tuple[date, date]] = []
    for p, q in zip(sessions, sessions[1:], strict=False):
        if abs(math.log(captured[q] / captured[p])) <= JUMP_LOG:
            continue
        if not any(a < q and p < b for a, b in spans):
            out.append((p, q))
    return out


def split_at_capture_gaps(
    jumps: Iterable[tuple[date, date]], open_sessions: Iterable[date]
) -> tuple[list[tuple[date, date]], list[tuple[date, date]]]:
    """Split ``jumps`` into moves between adjacent open sessions and moves that span an uncaptured open session (a
    capture gap). A gap-spanning move bundles several sessions' returns, so it is not evidence of an unrecorded
    adjustment on its own."""
    days = sorted(open_sessions)
    adjacent: list[tuple[date, date]] = []
    gap_spanning: list[tuple[date, date]] = []
    for p, q in jumps:
        (gap_spanning if any(p < d < q for d in days) else adjacent).append((p, q))
    return adjacent, gap_spanning


def calendar_lifecycle(sightings: Iterable[CalendarSighting]) -> dict[str, Any]:
    """Per (ticker, ex-date): days from ex-date to the first capture that lists it, and whether the amount moved.

    An event whose ex-date is before the first capture day is left-censored (the page held it before we looked) and
    is counted apart, not in the lag distribution."""
    by_event: dict[tuple[str, date], list[CalendarSighting]] = defaultdict(list)
    for s in sightings:
        by_event[(s.ticker, s.ex_date)].append(s)
    first_capture = min((s.captured_on for seen in by_event.values() for s in seen), default=None)
    lead: Counter[str] = Counter()
    revised = censored = 0
    for (_, ex), seen in by_event.items():
        seen.sort(key=lambda s: s.captured_on)
        revised += len({s.amount for s in seen}) > 1
        if first_capture is not None and ex < first_capture:
            censored += 1
            continue
        lead[str((seen[0].captured_on - ex).days)] += 1
    return {
        "events": len(by_event),
        "left_censored": censored,
        "first_seen_minus_ex_days": dict(sorted(lead.items(), key=lambda kv: int(kv[0]))),
        "amount_revised": revised,
    }


def missing_sessions(open_sessions: Iterable[date], captured: set[date]) -> list[date]:
    return [d for d in open_sessions if d not in captured]


def _open_sessions(first: date, last: date) -> list[date]:
    out: list[date] = []
    day = first
    while day <= last:
        if us_market_status(day) != "closed":
            out.append(day)
        day += timedelta(days=1)
    return out


def _month_ends(sessions: Sequence[date]) -> list[date]:
    """s(M) for each month in ``sessions``: a session whose next open session is in another month."""
    out: list[date] = []
    for d in sessions:
        n = d + timedelta(days=1)
        while us_market_status(n) == "closed":
            n += timedelta(days=1)
        if n.month != d.month:
            out.append(d)
    return out


def max_return_count(closes: Mapping[date, float], month_sessions: Sequence[date], boundary: date) -> int:
    """#3621's MAX window: adjacent-session returns over the month's sessions up to s(M), from the previous month's
    last session as the boundary bar. A return needs both of its adjacent sessions' closes."""
    chain = [boundary, *month_sessions]
    return sum(1 for p, q in zip(chain, chain[1:], strict=False) if closes.get(p, 0) > 0 and closes.get(q, 0) > 0)


def formation_status(spy_close: float | None) -> str:
    """The parent's lifecycle at s(M) from capture presence alone: no SPY bar is ``SESSION_MISSING`` (§"Forward
    accrual"); otherwise the inputs are present, and the dry-run row's counts say how many names they cover."""
    return "inputs_present" if spy_close is not None and spy_close > 0 else "formation_missed:SESSION_MISSING"


# --------------------------------------------------------------------------- database reads

_POPULATION_SQL: Final = """
    SELECT instrument_id, upper(symbol) FROM instruments
    WHERE is_tradable AND instrument_type_id = %s AND exchange = ANY(%s)
"""
_SESSION_CLOSE_SQL: Final = """
    SELECT DISTINCT ON (instrument_id, session_date) instrument_id, session_date, close::float8
    FROM etoro_session_close_captures WHERE instrument_id = ANY(%s)
    ORDER BY instrument_id, session_date, capture_id
"""
_ADJUSTED_SQL: Final = """
    SELECT instrument_id, price_date, close::float8 FROM price_daily
    WHERE instrument_id = ANY(%s) AND price_date BETWEEN %s AND %s AND close > 0
"""
#: The latest non-superseded shares outstanding per instrument: a size proxy for the top-1,000 cut, not step 1's ME.
_SHARES_SQL: Final = """
    SELECT DISTINCT ON (instrument_id) instrument_id, shares_outstanding::float8 FROM financial_periods
    WHERE instrument_id = ANY(%s) AND shares_outstanding > 0 AND superseded_at IS NULL
    ORDER BY instrument_id, period_end_date DESC
"""
_SPY_SQL: Final = (
    "SELECT instrument_id FROM instruments WHERE upper(symbol) = 'SPY' AND is_tradable ORDER BY instrument_id"
)
_DIVIDEND_EVENTS_SQL: Final = """
    SELECT instrument_id, ex_date, record_date, dps_declared::float8 FROM dividend_events
    WHERE instrument_id = ANY(%s) AND coalesce(ex_date, record_date) BETWEEN %s AND %s
"""


_CAPTURE_DAYS_SQL: Final[Mapping[str, LiteralString]] = {
    "etoro_dividend_calendar_captures": """
        SELECT count(DISTINCT (observed_at AT TIME ZONE 'UTC')::date), min((observed_at AT TIME ZONE 'UTC')::date),
               max((observed_at AT TIME ZONE 'UTC')::date) FROM etoro_dividend_calendar_captures
    """,
    "etoro_closing_price_captures": """
        SELECT count(DISTINCT (observed_at AT TIME ZONE 'UTC')::date), min((observed_at AT TIME ZONE 'UTC')::date),
               max((observed_at AT TIME ZONE 'UTC')::date) FROM etoro_closing_price_captures
    """,
    "etoro_session_close_captures": """
        SELECT count(DISTINCT session_date), min(session_date), max(session_date) FROM etoro_session_close_captures
    """,
}


def _one(row: tuple[Any, ...] | None, what: str) -> tuple[Any, ...]:
    if row is None:
        raise RuntimeError(f"{what}: no row")
    return row


def spy_instrument(rows: Sequence[tuple[Any, ...]]) -> int | None:
    """The one tradable SPY instrument; None when there is none, and a refusal when the choice is ambiguous."""
    if len(rows) > 1:
        raise RuntimeError(f"{len(rows)} tradable SPY instruments: {[r[0] for r in rows]}")
    return int(rows[0][0]) if rows else None


def _capture_days(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for table, query in _CAPTURE_DAYS_SQL.items():
        n, first, last = _one(conn.execute(query).fetchone(), table)
        out[table] = {"distinct_days": n, "first": str(first), "last": str(last)}
    return out


def measure(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    conn.execute(TIMEOUT_SQL, (STATEMENT_TIMEOUT,))
    population = dict(conn.execute(_POPULATION_SQL, (STOCK_TYPE, list(US_EXCHANGES))).fetchall())
    ids = list(population)
    by_symbol: dict[str, list[int]] = defaultdict(list)
    for iid, sym in population.items():
        by_symbol[sym].append(iid)

    own: dict[int, dict[date, float]] = defaultdict(dict)
    for iid, session, close in conn.execute(_SESSION_CLOSE_SQL, (ids,)):
        own[iid][session] = close
    own_sessions = sorted({d for series in own.values() for d in series})
    first, last = own_sessions[0], own_sessions[-1]
    sessions = _open_sessions(first, last)

    adjusted: dict[int, dict[date, float]] = defaultdict(dict)
    for iid, day, close in conn.execute(_ADJUSTED_SQL, (ids, first, last)):
        adjusted[iid][day] = close

    # Closing-price captures: the first official daily close seen for each (instrument, session), and every
    # month-end close carried in a ``monthly`` field.
    official: dict[tuple[int, date], float] = {}
    monthly: dict[tuple[int, date], float] = {}
    closing_days: Counter[str] = Counter()
    for (cid,) in conn.execute(
        "SELECT capture_id FROM etoro_closing_price_captures WHERE http_status = 200 ORDER BY capture_id"
    ).fetchall():
        observed, payload = _one(
            conn.execute(
                "SELECT observed_at, payload_gzip FROM etoro_closing_price_captures WHERE capture_id = %s", (cid,)
            ).fetchone(),
            f"closing-price capture {cid}",
        )
        rows = parse_closing_prices(gzip.decompress(payload))
        lags = Counter((observed.date() - r.daily[0]).days for i, r in rows.items() if i in population and r.daily)
        if lags:
            closing_days[str(lags.most_common(1)[0][0])] += 1
        for iid, row in rows.items():
            if iid not in population:
                continue
            if row.daily:
                official.setdefault((iid, row.daily[0]), row.daily[1])
            if row.monthly:
                monthly.setdefault((iid, row.monthly[0]), row.monthly[1])

    m1_official = [(official[(i, d)], c) for i, s in own.items() for d, c in s.items() if (i, d) in official]
    m1_adjusted = [(adjusted[i][d], c) for i, s in own.items() for d, c in s.items() if d in adjusted.get(i, {})]
    shares = dict(conn.execute(_SHARES_SQL, (ids,)).fetchall())
    size = {i: shares[i] * s[max(s)] for i, s in own.items() if shares.get(i)}
    large = set(sorted(size, key=lambda i: -size[i])[:LARGE_CAP_COUNT])
    m1_official_large = [(official[(i, d)], c) for i in large for d, c in own[i].items() if (i, d) in official]

    classified = {i: split_steps(ratio_steps(own[i], adjusted.get(i, {}))) for i in own}
    stepped = {i: s for i, (s, _) in classified.items() if s}
    revised_bars = sum(len(r) for _, r in classified.values())
    split = {i: split_at_capture_gaps(unexplained_jumps(own[i], classified[i][0]), sessions) for i in own}
    jumps = {i: adjacent for i, (adjacent, _) in split.items()}
    gap_jumps = {i: spanning for i, (_, spanning) in split.items()}

    sightings: list[CalendarSighting] = []
    unparsed = 0
    for observed, payload in conn.execute(
        "SELECT observed_at, payload_gzip FROM etoro_dividend_calendar_captures WHERE http_status = 200"
    ).fetchall():
        page = parse_calendar(gzip.decompress(payload).decode("utf-8"))
        unparsed += page.unparsed
        sightings += [CalendarSighting(observed.date(), r.ticker, r.ex_date, r.amount) for r in page.rows]
    latest: dict[tuple[str, date], float] = {}
    for s in sorted(sightings, key=lambda s: s.captured_on):
        latest[(s.ticker, s.ex_date)] = s.amount
    mapped = {k: by_symbol[k[0]][0] for k in latest if len(by_symbol.get(k[0], [])) == 1}
    ex_dates = [k[1] for k in latest]
    edgar: dict[int, list[tuple[date | None, date | None, float | None]]] = defaultdict(list)
    if ex_dates:
        for iid, ex, rec, dps in conn.execute(
            _DIVIDEND_EVENTS_SQL,
            (list(set(mapped.values())), min(ex_dates) - timedelta(days=10), max(ex_dates) + timedelta(days=10)),
        ):
            edgar[iid].append((ex, rec, dps))
    matched: list[tuple[float, float]] = []
    unmatched = 0
    for (ticker, ex), iid in mapped.items():
        hit = [
            dps
            for e, r, dps in edgar.get(iid, [])
            if dps and any(x and abs((x - ex).days) <= MATCH_DAYS for x in (e, r))
        ]
        if hit:
            matched.append((hit[0], latest[(ticker, ex)]))
        else:
            unmatched += 1

    spy = spy_instrument(conn.execute(_SPY_SQL).fetchall())
    spy_own: dict[date, float] = {}
    if spy is not None:
        spy_own = {d: c for _, d, c in conn.execute(_SESSION_CLOSE_SQL, ([spy],))}
    month_end_rows = []
    for d in _month_ends(sessions):
        month = [s for s in sessions if (s.year, s.month) == (d.year, d.month) and s <= d]
        before = [s for s in sessions if s < month[0]]
        boundary = before[-1] if before else None
        max_ready = (
            0
            if boundary is None
            else sum(1 for i in population if max_return_count(own.get(i, {}), month, boundary) >= MAX_MIN_RETURNS)
        )
        month_end_rows.append(
            {
                "session": str(d),
                "status": formation_status(spy_own.get(d)),
                "own_session_close": sum(1 for i in population if d in own.get(i, {})),
                "official_daily": sum(1 for i in population if (i, d) in official),
                "official_monthly": sum(1 for i in population if (i, d) in monthly),
                "max_window_has_boundary_bar": boundary is not None,
                f"max_ready_{MAX_MIN_RETURNS}_returns": max_ready,
                "population": len(population),
            }
        )

    return {
        "as_of": datetime.now(UTC).isoformat(timespec="seconds"),
        "population": len(population),
        "m0_coverage": {
            "capture_days": _capture_days(conn),
            "own_session_window": [str(first), str(last)],
            "open_sessions": len(sessions),
            "sessions_with_no_own_close": [str(d) for d in missing_sessions(sessions, set(own_sessions))],
        },
        "m1_raw_close": {
            "own_vs_official_daily": agreement(m1_official),
            "own_vs_official_daily_top_1000_size_proxy": agreement(m1_official_large),
            "own_vs_price_daily_today": agreement(m1_adjusted),
            "closing_capture_daily_lag_days": dict(closing_days),
        },
        "m2_splits": {
            "instruments_with_series": len(own),
            "instruments_with_a_ratio_step": len(stepped),
            "one_bar_revisions": revised_bars,
            "steps_in_top_1000_size_proxy": sum(len(stepped[i]) for i in large if i in stepped),
            "unexplained_jumps_in_top_1000_size_proxy": sum(len(jumps[i]) for i in large),
            "steps": sorted(
                (
                    {
                        "instrument_id": i,
                        "symbol": population[i],
                        "previous": str(s.previous),
                        "session": str(s.session),
                        "ratio": round(s.ratio, 6),
                    }
                    for i, ss in stepped.items()
                    for s in ss
                ),
                key=lambda r: (r["session"], r["symbol"]),
            ),
            "unexplained_jumps": sorted(
                ({"symbol": population[i], "from": str(p), "to": str(q)} for i, js in jumps.items() for p, q in js),
                key=lambda r: (r["to"], r["symbol"]),
            ),
            "gap_spanning_jumps": sorted(
                ({"symbol": population[i], "from": str(p), "to": str(q)} for i, js in gap_jumps.items() for p, q in js),
                key=lambda r: (r["to"], r["symbol"]),
            ),
        },
        "m3_dividends": {
            **calendar_lifecycle(sightings),
            "unparsed_rows": unparsed,
            "mapped_to_one_population_instrument": len(mapped),
            "edgar_amount_vs_calendar": agreement(matched),
            "mapped_with_no_edgar_row": unmatched,
        },
        "m4_month_ends": month_end_rows,
    }


def main() -> None:
    with psycopg.connect(settings.database_url) as conn:
        result = measure(conn)
    OUT.write_text(json.dumps(result, indent=1, sort_keys=False) + "\n")
    summary = {k: v for k, v in result.items() if k != "m2_splits"}
    summary["m2_splits"] = {k: v for k, v in result["m2_splits"].items() if not isinstance(v, list)}
    summary["m2_splits"]["steps"] = len(result["m2_splits"]["steps"])
    summary["m2_splits"]["unexplained_jumps"] = len(result["m2_splits"]["unexplained_jumps"])
    summary["m2_splits"]["gap_spanning_jumps"] = len(result["m2_splits"]["gap_spanning_jumps"])
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
