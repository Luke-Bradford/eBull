"""Live FX rates from eToro FX instrument quotes (#281).

Display-side conversions (portfolio value, live P&L, instrument and SSE
display) use the rate eToro itself quotes, so marks match the broker.  The
WebSocket (``app.services.etoro_websocket``) writes bid/ask for every
subscribed instrument into ``quotes``; the FX pairs are ordinary instruments
(``exchanges.asset_class = 'fx'``, symbol ``<BASE><QUOTE>`` e.g. ``GBPUSD``),
so ``quotes`` is the WebSocket-populated cache read here.

Scope: display only.  Tax reports keep their own rate source
(``app.services.tax_fx``) and the order/budget path keeps reading
``live_fx_rates`` directly; neither imports this module.

A pair with no fresh eToro quote falls back to the Frankfurter row already in
``live_fx_rates``.  Weekend/holiday: the eToro rate freezes at market close,
the same as any quote, so the freshness window spans a long weekend.

FX invariant: rate = units of to_currency per 1 unit of from_currency.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg

from app.services.fx import FxRateNotFound, _pair_rate

#: Pairs the display paths need subscribed (GBP/USD, EUR/USD, EUR/GBP). EURGBP is
#: listed although derivable from the other two, so the direct eToro quote is
#: preferred over a cross (it is the only required pair a cross could also give).
#: Every other pair resolves as a cross through USD.
REQUIRED_FX_SYMBOLS: tuple[str, ...] = ("GBPUSD", "EURUSD", "EURGBP")

#: A quote older than this is ignored (falls back to Frankfurter).  Covers a
#: weekend plus a bank holiday, when the pair is frozen at the last close.
MAX_QUOTE_AGE = timedelta(days=5)

_Pair = tuple[str, str]
_Stamped = tuple[Decimal, datetime]


def _complete_via_usd(pairs: dict[_Pair, _Stamped]) -> dict[_Pair, _Stamped]:
    """Both orientations of every quoted pair, plus a USD cross for the rest.

    A direct quote always wins over a derived one.  A cross is stamped with the
    older of its two legs.
    """
    out: dict[_Pair, _Stamped] = dict(pairs)
    for (a, b), (rate, at) in pairs.items():
        if (b, a) not in out and rate != 0:
            out[(b, a)] = (Decimal(1) / rate, at)
    usd_px = {a: v for (a, b), v in out.items() if b == "USD" and v[0] != 0}
    for a, (px_a, at_a) in usd_px.items():
        for b, (px_b, at_b) in usd_px.items():
            if a != b and (a, b) not in out:
                out[(a, b)] = (px_a / px_b, min(at_a, at_b))
    return out


def complete_via_usd(pairs: dict[_Pair, Decimal]) -> dict[_Pair, Decimal]:
    """Rate-only form of :func:`_complete_via_usd`."""
    epoch = datetime.min.replace(tzinfo=UTC)
    done = _complete_via_usd({k: (v, epoch) for k, v in pairs.items()})
    return {k: v[0] for k, v in done.items()}


def _load_direct_pairs(conn: psycopg.Connection[Any], *, now: datetime | None = None) -> dict[_Pair, _Stamped]:
    """Fresh eToro FX mids from ``quotes`` as quoted (``(from, to)`` -> ``(rate, quoted_at)``)."""
    cutoff = (now or datetime.now(UTC)) - MAX_QUOTE_AGE
    rows = conn.execute(
        """
        SELECT i.symbol, (q.bid + q.ask) / 2, q.quoted_at
        FROM instruments i
        JOIN exchanges e ON e.exchange_id = i.exchange
        JOIN quotes q ON q.instrument_id = i.instrument_id
        WHERE e.asset_class = 'fx'
          AND i.symbol ~ '^[A-Z]{6}$'
          AND q.bid > 0 AND q.ask > 0
          AND q.quoted_at >= %(cutoff)s
        """,
        {"cutoff": cutoff},
    ).fetchall()
    return {(r[0][:3], r[0][3:]): (Decimal(r[1]), r[2]) for r in rows}


def load_etoro_fx_pairs(conn: psycopg.Connection[Any], *, now: datetime | None = None) -> dict[_Pair, _Stamped]:
    """Fresh eToro FX mids from ``quotes``, completed through USD."""
    return _complete_via_usd(_load_direct_pairs(conn, now=now))


def get_live_rate(
    conn: psycopg.Connection[Any],
    from_ccy: str,
    to_ccy: str,
    *,
    now: datetime | None = None,
    pairs: dict[_Pair, _Stamped] | None = None,
) -> Decimal:
    """Units of ``to_ccy`` per 1 ``from_ccy`` from fresh eToro FX quotes.

    Direct pair, inverse, or a cross through USD; minor units (GBX) resolve
    through their major currency.  Raises :class:`FxRateNotFound` when eToro has
    no fresh quote path between the two.

    Each call reads ``quotes`` once; a caller converting many items passes
    ``pairs=load_etoro_fx_pairs(conn)`` loaded once and reuses it.
    """
    if pairs is None:
        pairs = load_etoro_fx_pairs(conn, now=now)
    rate = _pair_rate(from_ccy, to_ccy, {k: v[0] for k, v in pairs.items()})
    if rate is None:
        raise FxRateNotFound(f"No live eToro FX rate for {from_ccy} → {to_ccy}")
    return rate


def overlay_live_rates(
    conn: psycopg.Connection[Any],
    base: dict[_Pair, dict[str, Any]],
    *,
    direct: dict[_Pair, _Stamped] | None = None,
) -> dict[_Pair, dict[str, Any]]:
    """Frankfurter rows (``{rate, quoted_at}``) with eToro rates laid over them.

    A quoted pair (or its inverse) replaces the Frankfurter row.  A USD cross
    is only added where Frankfurter has no row, never laid over one.

    A caller that already read the eToro quotes passes them as ``direct`` to skip
    a second ``quotes`` read.
    """
    out = dict(base)
    if direct is None:
        direct = _load_direct_pairs(conn)
    for key, (rate, at) in _complete_via_usd(direct).items():
        is_cross = key not in direct and (key[1], key[0]) not in direct
        if is_cross and key in base:
            continue
        out[key] = {"rate": rate, "quoted_at": at}
    return out


def required_fx_instruments(conn: psycopg.Connection[Any]) -> list[tuple[int, str]]:
    """``(instrument_id, symbol)`` of the required FX pairs that are tradable eToro instruments.

    The one selector behind both the subscription list and the missing-pair warning.
    """
    rows = conn.execute(
        """
        SELECT i.instrument_id, i.symbol FROM instruments i
        JOIN exchanges e ON e.exchange_id = i.exchange
        WHERE e.asset_class = 'fx' AND i.is_tradable AND i.symbol = ANY(%(symbols)s)
        """,
        {"symbols": list(REQUIRED_FX_SYMBOLS)},
    ).fetchall()
    return [(int(r[0]), r[1]) for r in rows]


def missing_symbols(found: list[tuple[int, str]]) -> list[str]:
    """Required FX symbols absent from ``found`` (cannot be subscribed)."""
    return sorted(set(REQUIRED_FX_SYMBOLS) - {symbol for _, symbol in found})


def missing_required_symbols(conn: psycopg.Connection[Any]) -> list[str]:
    """Required FX symbols that are not tradable eToro instruments (cannot be subscribed)."""
    return missing_symbols(required_fx_instruments(conn))
