"""Seed Companies House ``company_number`` for UK-listed instruments (#509).

eToro gives a symbol and a company name; Companies House is keyed on
``company_number``. For every tradable ``uk_equity`` instrument without a
primary ``(companies_house, company_number)`` identifier we search CH by name
and accept a match only when it is unambiguous: exactly one *active* company
whose normalised title equals the normalised eToro name. Anything else
(no hit, several hits, ETFs and other non-companies) is logged and left
unseeded -- never guessed. ``refresh_filings`` then picks the seeded rows up
through its normal ``external_identifiers`` resolution.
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
# Legal-form words that eToro and CH spell differently ("Ltd" / "Limited",
# "PLC" / "Public Limited Company"); dropped from both sides before comparing.
_LEGAL_SUFFIXES = frozenset({"PLC", "LTD", "LIMITED", "LLP", "PUBLIC", "COMPANY", "CO"})
_NON_ALNUM = re.compile(r"[^A-Z0-9 ]+")


def normalise_company_name(name: str) -> str:
    """Upper-case, ``&`` -> AND, drop dots (P.L.C. -> PLC), strip punctuation and legal-form words."""
    text = _NON_ALNUM.sub(" ", name.upper().replace(".", "").replace("&", " AND "))
    tokens = [t for t in text.split() if t not in _LEGAL_SUFFIXES]
    return " ".join(tokens)


def pick_company_match(company_name: str, hits: list[CompanySearchHit]) -> str | None:
    """Return the company_number for an unambiguous match, else None."""
    target = normalise_company_name(company_name)
    if not target:
        return None
    numbers = {
        h.company_number
        for h in hits
        if (h.company_status or "").lower() == _ACTIVE_STATUS and normalise_company_name(h.title) == target
    }
    return next(iter(numbers)) if len(numbers) == 1 else None


class CompanySearcher(Protocol):
    def search_companies(self, query: str, *, items_per_page: int = 20) -> list[CompanySearchHit]: ...


@dataclass(frozen=True)
class SeedSummary:
    candidates: int
    seeded: int
    unmatched: int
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

    seeded = unmatched = errors = 0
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
        cur = conn.execute(
            """
            INSERT INTO external_identifiers (
                instrument_id, provider, identifier_type, identifier_value, is_primary, last_verified_at
            )
            VALUES (%(iid)s, %(provider)s, %(id_type)s, %(value)s, TRUE, NOW())
            ON CONFLICT (provider, identifier_type, identifier_value) DO NOTHING
            """,
            {"iid": instrument_id, "provider": PROVIDER, "id_type": IDENTIFIER_TYPE, "value": number},
        )
        if cur.rowcount:
            seeded += 1
        else:
            # Number already belongs to another instrument (e.g. dual lines); not guessed over.
            logger.info("CH seed: company_number %s for %s already mapped to another instrument", number, symbol)
            unmatched += 1

    logger.info("CH seed: candidates=%d seeded=%d unmatched=%d errors=%d", len(rows), seeded, unmatched, errors)
    return SeedSummary(candidates=len(rows), seeded=seeded, unmatched=unmatched, errors=errors)
