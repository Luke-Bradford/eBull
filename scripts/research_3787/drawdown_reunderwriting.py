# ruff: noqa: E501
"""Drawdown-triggered re-underwriting, research step (#3787): does reviewing a fallen position beat holding it?

A held name "falls past a trigger" when its one-month return is in the extreme lower tail of the same-month cross-section
(Chan 2003, JFE, "Stock price reaction to news and no-news": the extreme-return month is the formation unit, a month is
the window). Each trigger event is then compared, over the next 1, 3, 6 and 12 months, under

  (a) hold regardless,
  (b) exit at the trigger (cash, one exit cost),
  (c) exit only if the fall came with adverse public information (a critical 8-K item filed in the trigger month),
  (d) exit if the fall came with any material or critical 8-K item (Chan's "news", a wider reading of (c)).

Chan's prior: moves with public news continue, moves without news reverse. Table 1 tests that on the name's own excess
forward return; Table 2 prices the three arms.

Book: the #3822 momentum book (risk-adjusted 12-1, top 500 by trailing 3-month dollar volume, close >= $5, top 30 equal
weight, monthly), survivorship-free Intrader archive, formations 2014-10..2024-08, loaded and scored as
`scripts/research_3822/momentum_backtest.py` does (a name that stops trading earns its last return, then cash).
Point in time: the formation uses data through its month-end; the information scan uses 8-K filings dated inside the
trigger month; forward returns start at the trigger month-end. 8-K item codes come from the SEC submissions archive
(delisted names included); severity is `sec_8k_item_codes`. A name with no archive coverage is "unknown" and is left out
of every arm, never read as no-news.

Read-only on the dev DB (read-only transaction, statement timeout). No order path, no writes except the JSON result file.

Run: PYTHONPATH=. uv run python scripts/research_3787/drawdown_reunderwriting.py --out docs/research/3787-drawdown-results.json
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
import zipfile
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from statistics import mean, median
from typing import Any, Final

HORIZONS: Final = (1, 3, 6, 12)
CLASSES: Final = ("no_news", "news", "adverse")
ARMS: Final = ("a_hold", "b_exit", "c_exit_if_adverse", "d_exit_if_news", "b_minus_a", "c_minus_a", "d_minus_a")
#: Exit cost per side, as the #3822 backtest's low case (measured eToro spreads are about 0.03% to 0.17%).
COST: Final = 0.001
START: Final = date(2014, 10, 1)
END: Final = date(2024, 9, 1)
N_BOOK: Final = 30
UNIVERSE: Final = 500
#: Chan's extreme decile, and a wider tail as a sensitivity.
DECILE: Final = 0.10
STOP_SD_MULT: Final = 3.0
STATEMENT_TIMEOUT_MS: Final = 600_000
SEED: Final = 3787
DRAWS: Final = 2000
LINK: Final = "research/security_linkage_3361/2026-10-05-805bc9e6/series"
ARCHIVE: Final = "sec/bulk/submissions.zip"

Filing = tuple[date, tuple[str, ...]]


# --- pure parts ------------------------------------------------------------------------------------------------


def trigger_cut(returns: Mapping[int, float], pct: float) -> float:
    """The ``pct`` nearest-rank percentile of one month's cross-section; a name at or below it is in the lower tail."""
    if not returns:
        raise ValueError("empty cross-section")
    ordered = sorted(returns.values())
    k = max(1, math.ceil(pct * len(ordered) - 1e-9))
    return ordered[k - 1]


def classify(filings: Sequence[Filing] | None, start: date, end: date, severity: Mapping[str, str]) -> str:
    """``adverse`` (a critical item filed in [start, end]), ``news`` (a material one), ``no_news``, or ``unknown``
    when the name has no archive coverage (``filings is None``). A code with no severity row is never critical."""
    if filings is None:
        return "unknown"
    news = False
    for filed, items in filings:
        if not start <= filed <= end:
            continue
        levels = {severity.get(code) for code in items}
        if "critical" in levels:
            return "adverse"
        news = news or "material" in levels
    return "news" if news else "no_news"


def forward_return(
    ret: Mapping[date, float], months: Sequence[date], at: date, horizon: int
) -> tuple[float, bool] | None:
    """Compounded return over the ``horizon`` months after ``at`` and whether the name ran out of bars (then it sits in
    cash, as the backtest cashes out). ``None`` when the horizon runs past the data."""
    i = months.index(at)
    if i + horizon >= len(months):
        return None
    value, cashed = 1.0, False
    for month in months[i + 1 : i + 1 + horizon]:
        if cashed or month not in ret:
            cashed = True
            continue
        value *= 1.0 + ret[month]
    return value - 1.0, cashed


def arm_returns(forward: float, info: str, cost: float) -> tuple[float, float, float]:
    """(a) hold, (b) exit at the trigger, (c) exit only when the information is adverse; exits pay ``cost`` once."""
    if info == "unknown":
        raise ValueError("an unknown-information event has no arm (c)")
    return forward, -cost, (-cost if info == "adverse" else forward)


def spells(book: Mapping[date, Sequence[int]], months: Sequence[date]) -> list[tuple[int, date, date]]:
    """``(name, first formation, last formation)`` for each continuous run of book membership."""
    out: list[tuple[int, date, date]] = []
    open_: dict[int, date] = {}
    prev: date | None = None
    for m in months:
        now = set(book.get(m, ()))
        for sid in list(open_):
            if sid not in now:
                out.append((sid, open_.pop(sid), prev))  # type: ignore[arg-type]
        for sid in now:
            open_.setdefault(sid, m)
        prev = m
    out.extend((sid, first, prev) for sid, first in open_.items())  # type: ignore[misc]
    return out


def stop_hit_before(
    ret: Mapping[date, float], months: Sequence[date], entry: date, trigger: date, sd: float, k: float
) -> bool:
    """Whether the name's value, from the entry month-end, was at or below ``1 - k * sd`` at any month-end before the
    trigger month (a volatility-based stop that a monthly review would have had to beat)."""
    value, floor = 1.0, 1.0 - k * sd
    i, j = months.index(entry), months.index(trigger)
    for month in months[i + 1 : j]:
        if month not in ret:
            break
        value *= 1.0 + ret[month]
        if value <= floor:
            return True
    return False


def cluster_bootstrap_ci(
    by_month: Mapping[date, Sequence[float]], draws: int = DRAWS, seed: int = SEED
) -> tuple[float, float]:
    """95% interval of the event-weighted mean, resampling trigger months (events cluster in market-wide months)."""
    keys = sorted(by_month)
    rng = random.Random(seed)
    means: list[float] = []
    for _ in range(draws):
        pool = [v for key in rng.choices(keys, k=len(keys)) for v in by_month[key]]
        if pool:
            means.append(mean(pool))
    means.sort()
    return means[int(0.025 * (len(means) - 1))], means[int(0.975 * (len(means) - 1))]


@dataclass(frozen=True)
class Cell:
    n: int
    mean: float
    median: float
    lo: float
    hi: float


def cell(by_month: Mapping[date, Sequence[float]]) -> Cell | None:
    values = [v for vs in by_month.values() for v in vs]
    if not values:
        return None
    lo, hi = cluster_bootstrap_ci(by_month)
    return Cell(len(values), mean(values), median(values), lo, hi)


def render_table(title: str, cells: Mapping[tuple[int, str], Cell | None], rows: Sequence[str] = ARMS) -> str:
    """A markdown table, one row per label and one column per horizon: ``mean [95% CI] (median, n)`` in percent."""
    head = "| arm | " + " | ".join(f"{h}m" for h in HORIZONS) + " |"
    lines = [f"**{title}**", "", head, "|---|" + "---|" * len(HORIZONS)]
    for arm in rows:
        parts = []
        for h in HORIZONS:
            c = cells.get((h, arm))
            parts.append(
                "n/a" if c is None else f"{c.mean:+.2%} [{c.lo:+.2%}, {c.hi:+.2%}] (med {c.median:+.2%}, n={c.n})"
            )
        lines.append(f"| {arm} | " + " | ".join(parts) + " |")
    return "\n".join(lines)


# --- data ------------------------------------------------------------------------------------------------------

SQL = """
with d as (
  select series_id, bar_date, close::float c, coalesce(split_factor,1)::float sf, coalesce(dividend,0)::float dv,
         close::float * coalesce(volume,0)::float dvol, date_trunc('month', bar_date)::date m
  from research_price_daily where series_id = any(%s) and bar_date >= '2012-06-01'
)
select series_id, m, (array_agg(c order by bar_date desc))[1], exp(sum(ln(nullif(sf,0)))), sum(dv), avg(dvol)
from d group by 1, 2
"""


def connect_readonly(dsn: str) -> Any:
    import psycopg

    return psycopg.connect(
        dsn, options=f"-c default_transaction_read_only=on -c statement_timeout={STATEMENT_TIMEOUT_MS}"
    )


def read_linkage(base: Path) -> dict[int, str]:
    """Series id -> issuer CIK (the most common CIK of its Form 3/4/5 observations) for collision-free series."""
    out: dict[int, str] = {}
    for p in (base / LINK).iterdir():
        doc = json.loads(p.read_text())
        if doc.get("collision") or not doc.get("observations"):
            continue
        out[int(p.stem)] = Counter(o["cik"] for o in doc["observations"]).most_common(1)[0][0]
    return out


def read_8k(path: Path, ciks: set[str]) -> dict[str, list[Filing]]:
    """CIK -> its 8-K filings ``(filing date, item codes)`` from the submissions archive; absent CIKs are not keys."""
    out: dict[str, list[Filing]] = {}
    with zipfile.ZipFile(path) as archive:
        names = set(archive.namelist())
        for cik in sorted(ciks):
            name = f"CIK{cik}.json"
            if name not in names:
                continue
            document = json.loads(archive.read(name))
            blocks = [document["filings"]["recent"]]
            for entry in document["filings"].get("files") or []:
                if entry["name"] in names:
                    blocks.append(json.loads(archive.read(entry["name"])))
            rows: list[Filing] = []
            for block in blocks:
                items = block.get("items") or [""] * len(block["form"])
                for form, filed, raw in zip(block["form"], block["filingDate"], items, strict=False):
                    if form.startswith("8-K"):
                        rows.append((date.fromisoformat(filed), tuple(c for c in (raw or "").split(",") if c)))
            out[cik] = rows
    return out


@dataclass
class Data:
    by: dict[int, dict[date, tuple[float, float]]] = field(
        default_factory=lambda: defaultdict(dict)
    )  # sid -> m -> (close, adv)
    ret: dict[int, dict[date, float]] = field(default_factory=lambda: defaultdict(dict))
    months: list[date] = field(default_factory=list)


def load_prices(conn: Any, sids: list[int]) -> Data:
    data = Data()
    raw: dict[int, dict[date, tuple[float, float, float]]] = defaultdict(dict)
    for sid, m, lc, sp, dv, adv in conn.execute(SQL, (sids,)).fetchall():
        data.by[sid][m] = (lc, adv or 0.0)
        raw[sid][m] = (lc, sp or 1.0, dv or 0.0)
    for sid, mm in raw.items():
        ks = sorted(mm)
        for a, b in zip(ks, ks[1:], strict=False):
            if (b.year * 12 + b.month) - (a.year * 12 + a.month) == 1 and mm[a][0] > 0:
                r = (mm[b][0] * mm[b][1] + mm[b][2]) / mm[a][0] - 1
                if -1 < r < 5:  # the backtest's data-glitch guard
                    data.ret[sid][b] = r
    data.months = sorted({m for s in data.by.values() for m in s})
    return data


def build_book(data: Data) -> tuple[dict[date, list[int]], dict[date, list[int]], dict[tuple[date, int], float]]:
    """Per formation month: the 500-name universe, the top-30 book, and each scored name's trailing monthly sd."""
    months = data.months
    uni_by: dict[date, list[int]] = {}
    book: dict[date, list[int]] = {}
    sds: dict[tuple[date, int], float] = {}
    for m in (x for x in months if START <= x <= END):
        idx = months.index(m)
        if idx < 13 or m == END:
            continue
        hist = months[idx - 12 : idx + 1]
        cands = []
        for sid, mm in data.by.items():
            if m not in mm or mm[m][0] < 5:
                continue
            adv = mean(data.by[sid].get(x, (0, 0.0))[1] for x in months[idx - 2 : idx + 1])
            rs = [data.ret[sid].get(x) for x in hist[1:-1]]
            if any(r is None for r in rs):
                continue
            cands.append((adv, sid, rs))
        cands.sort(reverse=True)
        scored = []
        for _, sid, rs in cands[:UNIVERSE]:
            g = math.prod(1 + r for r in rs) - 1  # type: ignore[operator]
            mu = mean(rs)  # type: ignore[arg-type]
            sd = math.sqrt(sum((r - mu) ** 2 for r in rs) / (len(rs) - 1)) or 1e-9  # type: ignore[operator]
            sds[(m, sid)] = sd
            scored.append((g / sd, sid))
        scored.sort(reverse=True)
        uni_by[m] = [sid for _, sid in scored]
        book[m] = [sid for _, sid in scored[:N_BOOK]]
    return uni_by, book, sds


@dataclass
class Event:
    sid: int
    month: date
    info: str
    fwd: dict[int, tuple[float, bool]]
    bench: dict[int, float]
    stop_hit: bool


def find_events(
    data: Data,
    uni_by: Mapping[date, Sequence[int]],
    book: Mapping[date, Sequence[int]],
    sds: Mapping[tuple[date, int], float],
    cik_of: Mapping[int, str],
    filings: Mapping[str, list[Filing]],
    severity: Mapping[str, str],
    rule: Callable[[Mapping[int, float]], float],
) -> list[Event]:
    """Every held name-month whose return is at or below ``rule``'s cut of that month's cross-section."""
    months = data.months
    runs = spells(book, sorted(book))
    first_of = {(sid, m): first for sid, first, last in runs for m in months if first <= m <= last}
    events: list[Event] = []
    for formed in sorted(book):
        i = months.index(formed)
        if i + 1 >= len(months):
            continue
        t = months[i + 1]
        cross = {sid: data.ret[sid][t] for sid in uni_by[formed] if t in data.ret[sid]}
        if not cross:
            continue
        cut = rule(cross)
        # months are month-start keys: the trigger window is the calendar month t
        next_month = date(t.year + (t.month == 12), t.month % 12 + 1, 1)
        month_end = date.fromordinal(next_month.toordinal() - 1)
        for sid in book[formed]:
            if sid not in cross or cross[sid] > cut:
                continue
            cik = cik_of.get(sid)
            info = classify(filings.get(cik) if cik else None, t, month_end, severity)
            fwd: dict[int, tuple[float, bool]] = {}
            bench: dict[int, float] = {}
            for h in HORIZONS:
                got = forward_return(data.ret[sid], months, t, h)
                if got is None:
                    continue
                fwd[h] = got
                peers = [r[0] for s in uni_by[formed] if (r := forward_return(data.ret[s], months, t, h)) is not None]
                bench[h] = median(peers)
            sd = sds[(formed, sid)]
            hit = stop_hit_before(data.ret[sid], months, first_of[(sid, formed)], t, sd, STOP_SD_MULT)
            events.append(Event(sid, t, info, fwd, bench, hit))
    return events


def tables(events: Sequence[Event]) -> dict[str, Any]:
    """Table 1 (Chan split: hold-arm excess forward return by information class) and Table 2 (the three arms)."""
    known = [e for e in events if e.info != "unknown"]
    split: dict[tuple[int, str], Cell | None] = {}
    for h in HORIZONS:
        for info in CLASSES:
            by_month: dict[date, list[float]] = defaultdict(list)
            for e in known:
                if e.info == info and h in e.fwd:
                    by_month[e.month].append(e.fwd[h][0] - e.bench[h])
            split[(h, info)] = cell(by_month)
    arms: dict[tuple[int, str], Cell | None] = {}
    for h in HORIZONS:
        cols: dict[str, dict[date, list[float]]] = {a: defaultdict(list) for a in ARMS}
        for e in known:
            if h not in e.fwd:
                continue
            a, b, c = arm_returns(e.fwd[h][0], e.info, COST)
            d = b if e.info in ("news", "adverse") else a
            for name, v in (
                ("a_hold", a),
                ("b_exit", b),
                ("c_exit_if_adverse", c),
                ("d_exit_if_news", d),
                ("b_minus_a", b - a),
                ("c_minus_a", c - a),
                ("d_minus_a", d - a),
            ):
                cols[name][e.month].append(v)
        for name in ARMS:
            arms[(h, name)] = cell(cols[name])
    counts = Counter(e.info for e in events)
    cashed = {h: sum(1 for e in known if h in e.fwd and e.fwd[h][1]) for h in HORIZONS}
    stop = [e.stop_hit for e in events]
    return {
        "events": len(events),
        "info_counts": dict(counts),
        "cashed_out_by_horizon": cashed,
        "stop_already_hit_share": (sum(stop) / len(stop)) if stop else None,
        "split": split,
        "arms": arms,
    }


def as_json(result: dict[str, Any]) -> dict[str, Any]:
    out = dict(result)
    for key in ("split", "arms"):
        out[key] = {f"{h}m|{name}": (None if c is None else vars(c)) for (h, name), c in result[key].items()}
    return out


def main(argv: Sequence[str] | None = None) -> int:
    from platformdirs import user_data_dir

    from app.config import settings

    parser = argparse.ArgumentParser(description="Drawdown re-underwriting research (#3787)")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    base = Path(user_data_dir("eBull"))
    cik_of = read_linkage(base)
    print(f"linked series: {len(cik_of)}", file=sys.stderr)
    with connect_readonly(settings.database_url) as conn:
        data = load_prices(conn, list(cik_of))
        severity = {str(c): str(s) for c, s in conn.execute("SELECT code, severity FROM sec_8k_item_codes").fetchall()}
    uni_by, book, sds = build_book(data)
    print(f"formations: {len(book)}", file=sys.stderr)
    filings = read_8k(base / ARCHIVE, set(cik_of.values()))
    print(f"ciks with 8-K archive coverage: {len(filings)} of {len(set(cik_of.values()))}", file=sys.stderr)
    rules: dict[str, Callable[[Mapping[int, float]], float]] = {
        "decile (Chan)": lambda cross: trigger_cut(cross, DECILE),
        "20th percentile": lambda cross: trigger_cut(cross, 0.20),
        "fixed -15%": lambda cross: -0.15,
        "fixed -25%": lambda cross: -0.25,
    }
    results: dict[str, Any] = {}
    note: list[str] = []
    for name, rule in rules.items():
        events = find_events(data, uni_by, book, sds, cik_of, filings, severity, rule)
        result = tables(events)
        results[name] = as_json(result)
        note += [
            f"## Trigger: {name}",
            f"events {result['events']}; information {result['info_counts']}; cashed out {result['cashed_out_by_horizon']}; "
            f"stop already hit before the trigger month: {result['stop_already_hit_share']}",
            "",
            render_table(
                "Table 1: hold-arm excess forward return (name minus same-month universe median), by information class",
                result["split"],
                CLASSES,
            ),
            "",
            render_table("Table 2: arms, net of cost", result["arms"]),
            "",
        ]
    args.out.write_text(json.dumps(results, indent=1, default=str))
    print("\n".join(note))
    return 0


if __name__ == "__main__":
    sys.exit(main())
