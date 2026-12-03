"""Historical replay of the engine book on each instrument's own closes (#3612).

The linear stress in ``engine_book_risk`` shocks every instrument by ``beta x R_SPY``. This replays today's signed
weights on what each instrument itself did between the SPY peak and trough dates of a scenario: own return =
close(trough) / close(peak) - 1, both exact-date closes valid. An instrument without both closes (it did not trade
then, or a bar is missing) takes the caller's linear fallback and is counted as uncovered: ``covered_pct`` is the share
of absolute net weight that used its own path, so a replay resting mostly on the fallback says so.

Pure; the DB read is ``load_scenario_closes``. Constant-weight hypothetical, like the rest of the snapshot: today's
units, not the book's realised path. A short's loss is not floored (a price can rise without bound); a long's own
return cannot go below -100% because a close is positive.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any, Final

import psycopg

_ZERO = Decimal("0")
_ONE = Decimal("1")
_HUNDRED = Decimal("100")


@dataclass(frozen=True)
class ReplayScenario:
    peak: date
    trough: date


# The SPY close peak -> trough dates behind engine_book_risk.STRESS_2008 / STRESS_2020 (spec "Source rule").
REPLAY_2008: Final = ReplayScenario(peak=date(2007, 10, 9), trough=date(2009, 3, 9))
REPLAY_2020: Final = ReplayScenario(peak=date(2020, 2, 19), trough=date(2020, 3, 23))
SCENARIO_DATES: Final = tuple(sorted({REPLAY_2008.peak, REPLAY_2008.trough, REPLAY_2020.peak, REPLAY_2020.trough}))


@dataclass(frozen=True)
class ReplayResult:
    replay_pct: Decimal
    covered_pct: Decimal


def _valid(close: Decimal | None) -> bool:
    return close is not None and close.is_finite() and close > 0


def replay_book(
    peak: date,
    trough: date,
    weights: Mapping[int, Decimal],
    closes: Mapping[int, Mapping[date, Decimal | None]],
    fallback: Mapping[int, Decimal],
) -> ReplayResult:
    """Signed book return in percent of capital over ``peak`` -> ``trough``.

    ``weights`` are signed net MV / capital per instrument; ``fallback`` is the return to use for an instrument
    without both closes. A zero weight adds nothing and is not counted; with no exposure coverage is 100.
    """
    total = covered = _ZERO
    ret = _ZERO
    for i, w in weights.items():
        if w == 0:
            continue
        total += abs(w)
        bars = closes.get(i, {})
        a, b = bars.get(peak), bars.get(trough)
        if a is not None and b is not None and _valid(a) and _valid(b):
            r = b / a - _ONE
            covered += abs(w)
        else:
            if i not in fallback:
                raise ValueError(f"instrument {i} has no closes on both scenario dates and no fallback return")
            r = fallback[i]
        ret += w * r
    return ReplayResult(
        replay_pct=ret * _HUNDRED,
        covered_pct=_HUNDRED if total == 0 else covered / total * _HUNDRED,
    )


def load_scenario_closes(
    conn: psycopg.Connection[Any], instrument_ids: Sequence[int]
) -> dict[int, dict[date, Decimal | None]]:
    """The valid closes of ``instrument_ids`` on the four scenario dates only (exact dates, no nearest-bar drift)."""
    out: dict[int, dict[date, Decimal | None]] = {i: {} for i in instrument_ids}
    if not out:
        return out
    for instrument_id, price_date, close in conn.execute(
        """
        SELECT instrument_id, price_date, close FROM price_daily
        WHERE instrument_id = ANY(%s::bigint[]) AND price_date = ANY(%s::date[]) AND close > 0 AND close <> 'NaN'
        """,
        (list(instrument_ids), list(SCENARIO_DATES)),
    ):
        out[int(instrument_id)][price_date] = Decimal(str(close))
    return out
