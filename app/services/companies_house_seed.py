"""Seed Companies House ``company_number`` for UK-listed instruments (#509).

eToro gives a symbol and a company name; Companies House is keyed on
``company_number``. For every tradable ``uk_equity`` instrument without a
primary ``(companies_house, company_number)`` identifier we search CH by name
and accept a match only when it is unambiguous: exactly one *active* company
whose normalised title equals the normalised eToro name. Anything else
(no hit, several hits, ETFs and other non-companies) is logged and left
unseeded -- never guessed. ``refresh_filings`` then picks the seeded rows up
through its normal ``external_identifiers`` resolution.

Raw-payload exemption: the search is a name -> company_number lookup, not
ingestion; only the accepted identifier is stored. The filings that
``refresh_filings`` then ingests keep their own raw-payload path. Run on an
autocommit connection (as ``daily_research_refresh`` does) so one failed write
cannot leave a transaction aborted for the rest of the loop.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Protocol

import psycopg

from app.providers.implementations.companies_house import CompanySearchHit

logger = logging.getLogger(__name__)

PROVIDER = "companies_house"
IDENTIFIER_TYPE = "company_number"

_ACTIVE_STATUS = "active"
# Only ordinary companies are seeded; funds, LLPs and overseas entities are left
# unmatched (logged) rather than guessed.
_COMPANY_TYPES = frozenset({"plc", "ltd"})
# Legal-form words that eToro and CH spell differently ("Ltd" / "Limited",
# "PLC" / "Public Limited Company"); trailing ones are dropped from both sides before comparing.
_LEGAL_SUFFIXES = frozenset({"PLC", "LTD", "LIMITED", "LLP", "PUBLIC", "COMPANY", "CO"})
_NON_ALNUM = re.compile(r"[^A-Z0-9 ]+")


def normalise_company_name(name: str) -> str:
    """Upper-case, ``&`` -> AND, drop dots (P.L.C. -> PLC), strip punctuation and trailing legal-form words."""
    text = _NON_ALNUM.sub(" ", name.upper().replace(".", "").replace("&", " AND "))
    tokens = text.split()
    while tokens and tokens[-1] in _LEGAL_SUFFIXES:
        tokens.pop()
    return " ".join(tokens)


def pick_company_match(company_name: str, hits: list[CompanySearchHit]) -> str | None:
    """Return the company_number for an unambiguous match, else None."""
    target = normalise_company_name(company_name)
    if not target:
        return None
    numbers = {
        h.company_number
        for h in hits
        if (h.company_status or "").lower() == _ACTIVE_STATUS
        and (h.company_type or "").lower() in _COMPANY_TYPES
        and normalise_company_name(h.title) == target
    }
    return next(iter(numbers)) if len(numbers) == 1 else None


class CompanySearcher(Protocol):
    def search_companies(self, query: str, *, items_per_page: int = 20) -> list[CompanySearchHit]: ...


@dataclass(frozen=True)
class SeedSummary:
    candidates: int
    seeded: int
    seeded_instrument_ids: tuple[str, ...]
    unmatched: int
    conflicts: int
    errors: int


def seed_company_numbers(conn: psycopg.Connection, provider: CompanySearcher) -> SeedSummary:  # type: ignore[type-arg]
    """Resolve and store company_number for unseeded tradable uk_equity instruments."""
    rows = conn.execute(
        """
        SELECT i.instrument_id, i.symbol, i.company_name
        FROM instruments i
        JOIN exchanges e ON e.exchange_id = i.exchange
        WHERE i.is_tradable = TRUE
          AND e.asset_class = 'uk_equity'
          AND NOT EXISTS (
              SELECT 1 FROM external_identifiers x
              WHERE x.instrument_id = i.instrument_id
                AND x.provider = %(provider)s
                AND x.identifier_type = %(id_type)s
                AND x.is_primary = TRUE
          )
        ORDER BY i.instrument_id
        """,
        {"provider": PROVIDER, "id_type": IDENTIFIER_TYPE},
    ).fetchall()

    seeded = unmatched = conflicts = errors = 0
    seeded_instrument_ids: list[str] = []
    for instrument_id, symbol, company_name in rows:
        try:
            number = pick_company_match(company_name, provider.search_companies(company_name))
        except Exception:
            logger.warning("CH seed: search failed for %s (%s)", symbol, company_name, exc_info=True)
            errors += 1
            continue
        if number is None:
            logger.info("CH seed: no unambiguous Companies House match for %s (%s)", symbol, company_name)
            unmatched += 1
            continue
        try:
            cur = conn.execute(
                """
                INSERT INTO external_identifiers (
                    instrument_id, provider, identifier_type, identifier_value, is_primary, last_verified_at
                )
                VALUES (%(iid)s, %(provider)s, %(id_type)s, %(value)s, TRUE, NOW())
                ON CONFLICT DO NOTHING
                """,
                {"iid": instrument_id, "provider": PROVIDER, "id_type": IDENTIFIER_TYPE, "value": number},
            )
        except Exception:
            logger.warning("CH seed: write failed for %s (%s)", symbol, number, exc_info=True)
            errors += 1
            continue
        if cur.rowcount:
            seeded += 1
            seeded_instrument_ids.append(str(instrument_id))
        else:
            # Nothing written: the number belongs to another instrument (e.g. dual lines) or this
            # instrument already has a non-primary row. Either way, not guessed over.
            logger.info("CH seed: company_number %s for %s not written (identifier conflict)", number, symbol)
            conflicts += 1

    logger.info(
        "CH seed: candidates=%d seeded=%d unmatched=%d conflicts=%d errors=%d",
        len(rows),
        seeded,
        unmatched,
        conflicts,
        errors,
    )
    return SeedSummary(
        candidates=len(rows),
        seeded=seeded,
        seeded_instrument_ids=tuple(seeded_instrument_ids),
        unmatched=unmatched,
        conflicts=conflicts,
        errors=errors,
    )


BACKFILL_WATERMARK_SOURCE = "companies_house.filing-backfill"


def find_instruments_needing_filing_backfill(conn: psycopg.Connection, *, limit: int = 200) -> list[str]:  # type: ignore[type-arg]
    """Tradable instruments with a Companies House number not yet REST-backfilled.

    The stream only carries events from its resume point forward, so REST must
    supply history once per company: newly seeded ones, earlier ones whose
    backfill failed, and every company after a stream cursor reset (see
    ``clear_filing_backfill_markers``).  The terminal marker is a watermark
    row, so a company with genuinely no filings is not re-fetched forever.
    """
    rows = conn.execute(
        """
        SELECT i.instrument_id::text
        FROM instruments i
        JOIN external_identifiers ei
          ON ei.instrument_id = i.instrument_id
         AND ei.provider = 'companies_house'
         AND ei.identifier_type = 'company_number'
         AND ei.is_primary = TRUE
        WHERE i.is_tradable = TRUE
          AND NOT EXISTS (
              SELECT 1 FROM external_data_watermarks w
              WHERE w.source = %s AND w.key = i.instrument_id::text
          )
        ORDER BY i.instrument_id
        LIMIT %s
        """,
        (BACKFILL_WATERMARK_SOURCE, limit),
    ).fetchall()
    return [str(row[0]) for row in rows]


def mark_filing_backfill_done(conn: psycopg.Connection, instrument_ids: list[str]) -> None:  # type: ignore[type-arg]
    """Record that REST history backfill ran for these instruments."""
    from app.services.watermarks import set_watermark

    with conn.transaction():
        for instrument_id in instrument_ids:
            set_watermark(conn, source=BACKFILL_WATERMARK_SOURCE, key=instrument_id, watermark="done")


def clear_filing_backfill_markers(conn: psycopg.Connection) -> None:  # type: ignore[type-arg]
    """Send every company back through REST backfill (after a stream gap)."""
    conn.execute("DELETE FROM external_data_watermarks WHERE source = %s", (BACKFILL_WATERMARK_SOURCE,))


def reset_stream_cursor_after_gap(conn: psycopg.Connection, stream_source: str, stream_key: str) -> None:  # type: ignore[type-arg]
    """Drop the stale stream timepoint and re-open every backfill, atomically.

    Deleting the stale cursor means a later run starts from live instead of
    replaying it into another 416 that would clear the markers again.
    """
    with conn.transaction():
        conn.execute(
            "DELETE FROM external_data_watermarks WHERE source = %s AND key = %s",
            (stream_source, stream_key),
        )
        clear_filing_backfill_markers(conn)
