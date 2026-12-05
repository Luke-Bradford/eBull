"""Option-class 13F identifiers resolved to the underlying instrument (#2419).

Form 13F Special Instruction 10 asks Columns 1-5 in terms of the securities UNDERLYING an option, with PUT/CALL in
Column 5. A row that carries an Official-List option CLASS identifier instead (``037833900`` CALL on AAPL) is a
position in the underlying that used the wrong identifier. sql/274 stops such a row burning OpenFIGI budget and
being fuzzy-matched to a false mapping; this module recovers it.

The class -> underlying CUSIP pair comes from ``sec_13f_securities_list.derive_option_class_underlyings`` and
lives in ``option_class_underlyings``. The instrument is found through the UNDERLYING's own
``external_identifiers`` mapping at read time. ⚠ Nothing here writes ``external_identifiers`` for the class: that
mapping is the defect sql/274 exists to prevent.

Every recovered holding has ``put_call`` FORCED to the class's kind. A filer that left PUTCALL blank would otherwise
land as plain underlying exposure and inflate the ownership rollup; a filer PUTCALL that contradicts the class is
not recovered at all (fail closed).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

import psycopg

from app.providers.implementations.sec_13f import ThirteenFHolding

if TYPE_CHECKING:
    from app.services.sec_13f_securities_list import OptionClassUnderlying


def contradicts_class(class_put_call: str, filer_put_call: str | None) -> bool:
    """True iff the filer stated a PUT/CALL that differs from the class's own kind."""
    return bool(filer_put_call) and str(filer_put_call).strip().upper() != class_put_call


def store_option_class_underlyings(
    conn: psycopg.Connection[Any],
    derived: Iterable[OptionClassUnderlying],
    *,
    year: int,
    quarter: int,
) -> int:
    """Upsert the derived pairs. A class already stored with a DIFFERENT underlying is marked ``disputed`` and keeps
    its stored pair (a disputed row is never used). A class absent from this list is left alone: it may have rolled
    off the list while filers still cite it. Returns the number of rows written or confirmed."""
    rows = [(d.option_cusip, d.underlying_cusip, d.put_call, year, quarter) for d in derived]
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO option_class_underlyings (option_cusip, underlying_cusip, put_call, list_year, list_quarter)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (option_cusip) DO UPDATE SET
                disputed = option_class_underlyings.disputed
                           OR option_class_underlyings.underlying_cusip <> EXCLUDED.underlying_cusip
                           OR option_class_underlyings.put_call <> EXCLUDED.put_call,
                list_year = CASE WHEN option_class_underlyings.underlying_cusip = EXCLUDED.underlying_cusip
                                 THEN EXCLUDED.list_year ELSE option_class_underlyings.list_year END,
                list_quarter = CASE WHEN option_class_underlyings.underlying_cusip = EXCLUDED.underlying_cusip
                                    THEN EXCLUDED.list_quarter ELSE option_class_underlyings.list_quarter END,
                updated_at = NOW()
            """,
            rows,
        )
    return len(rows)


# The underlying's mapping, preferred the way _resolve_cusip_to_instrument_id prefers it: SEC over OpenFIGI.
_RESOLVED_UNDERLYING_SQL = """
    SELECT o.option_cusip, e.instrument_id, o.put_call
      FROM option_class_underlyings o
      JOIN LATERAL (
          SELECT x.instrument_id
            FROM external_identifiers x
           WHERE x.provider IN ('sec', 'openfigi')
             AND x.identifier_type = 'cusip'
             AND x.identifier_value = o.underlying_cusip
           ORDER BY CASE x.provider WHEN 'sec' THEN 0 ELSE 1 END,
                    x.is_primary DESC,
                    x.external_identifier_id ASC
           LIMIT 1
      ) e ON TRUE
     WHERE NOT o.disputed
"""


def load_option_class_map(conn: psycopg.Connection[Any]) -> dict[str, tuple[int, str]]:
    """Every usable class -> ``(instrument_id, put_call)``. For the bulk ingest, which resolves in memory."""
    with conn.cursor() as cur:
        cur.execute(_RESOLVED_UNDERLYING_SQL)
        return {str(c): (int(i), str(p)) for c, i, p in cur.fetchall()}


def resolve_option_class(conn: psycopg.Connection[Any], cusip: str) -> tuple[int, str] | None:
    """``(instrument_id, put_call)`` for one option-class identifier, or ``None`` when it is not a usable class."""
    with conn.cursor() as cur:
        cur.execute(_RESOLVED_UNDERLYING_SQL + " AND o.option_cusip = %(cusip)s", {"cusip": cusip.strip().upper()})
        row = cur.fetchone()
    return (int(row[1]), str(row[2])) if row is not None else None


def recover_option_class_holding(
    conn: psycopg.Connection[Any],
    holding: ThirteenFHolding,
) -> tuple[int, ThirteenFHolding] | None:
    """The underlying instrument and the holding re-labelled with the class's PUT/CALL, or ``None``.

    ``None`` when the identifier is not a usable class, or when the filer stated the opposite PUT/CALL."""
    hit = resolve_option_class(conn, holding.cusip)
    if hit is None:
        return None
    instrument_id, put_call = hit
    if contradicts_class(put_call, holding.put_call):
        return None
    return instrument_id, dataclasses.replace(holding, put_call=put_call)  # type: ignore[arg-type]
