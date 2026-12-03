"""Daily delistings thin pass (#287).

The universe sync runs weekly, so an instrument eToro delists between runs
would stay ``is_tradable = TRUE`` locally for up to six days. This pass asks
the provider for only its delisted rows and flips them, at the cost of one
small request.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg

logger = logging.getLogger(__name__)

#: A delisted list longer than this share of the tradable universe is far
#: beyond any real day's delistings and means the upstream filter is wrong.
MAX_DELISTED_FRACTION = 0.05


class DelistingsSanityError(RuntimeError):
    """The provider's delisted list is implausibly large; nothing was written."""


class DelistedIdsProvider(Protocol):
    def get_delisted_instrument_ids(self) -> list[int]: ...


@dataclass(frozen=True)
class DelistingsSummary:
    reported: int  # ids the provider returned
    deactivated: int  # local rows flipped from tradable to not tradable


def sync_delistings(
    provider: DelistedIdsProvider,
    conn: psycopg.Connection[Any],
    *,
    max_fraction: float = MAX_DELISTED_FRACTION,
) -> DelistingsSummary:
    """Mark provider-delisted instruments ``is_tradable = FALSE``. Idempotent."""
    ids = provider.get_delisted_instrument_ids()
    if not ids:
        return DelistingsSummary(reported=0, deactivated=0)

    row = conn.execute("SELECT count(*) FROM instruments WHERE is_tradable").fetchone()
    tradable = int(row[0]) if row else 0
    if tradable == 0:
        logger.warning("Delistings sync: no tradable instruments locally; ignoring %d reported ids", len(ids))
        return DelistingsSummary(reported=len(ids), deactivated=0)
    # At least one id is always allowed, so a single real delisting on a small
    # universe is not rejected; only a list far beyond the fraction is.
    if len(ids) > max(1.0, tradable * max_fraction):
        raise DelistingsSanityError(
            f"provider reported {len(ids)} delisted instruments against {tradable} tradable "
            f"(limit {max_fraction:.0%}); refusing to write"
        )

    result = conn.execute(
        """
        UPDATE instruments
        SET is_tradable = FALSE
        WHERE is_tradable = TRUE
          AND instrument_id = ANY(%(ids)s)
        """,
        {"ids": ids},
    )
    logger.info("Delistings sync: reported=%d deactivated=%d", len(ids), result.rowcount)
    return DelistingsSummary(reported=len(ids), deactivated=result.rowcount)
