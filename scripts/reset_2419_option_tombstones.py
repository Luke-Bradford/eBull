"""#2419 — re-ask the legacy option-class tombstones that the class mapping can now recover.

``cusip_universe_backfill`` tombstones a pending option-class row ``option_pseudo_cusip`` (#2353) unless the class's
underlying already maps to an instrument. A row tombstoned before its underlying was mapped, or before this change,
is returned to ``resolution_status IS NULL`` here so the next backfill's option-class sweep lands it. It is a RESET,
never a relabel (the #2304 reasoning): the sweep, not this script, writes the new verdict.

Dry run by default; ``--apply`` writes. Bulk-partition ``openfigi_unknown`` rows are NOT touched: they recover when
the bulk archive ingest next runs.

    PYTHONPATH=. uv run python scripts/reset_2419_option_tombstones.py [--apply]
"""

from __future__ import annotations

import argparse

import psycopg

from app.config import settings
from app.services.sec_13f_securities_list import STATUS_OPTION_PSEUDO_CUSIP

_RECOVERABLE = """
    FROM unresolved_13f_cusips u
    JOIN option_class_underlyings o ON o.option_cusip = u.cusip AND NOT o.disputed
    WHERE u.source IS NULL
      AND u.resolution_status = %(status)s
      AND EXISTS (
          SELECT 1 FROM external_identifiers x
           WHERE x.identifier_value = o.underlying_cusip
             AND x.identifier_type = 'cusip'
             AND x.provider IN ('sec', 'openfigi')
      )
"""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    with psycopg.connect(settings.database_url) as conn:
        params = {"status": STATUS_OPTION_PSEUDO_CUSIP}
        n = conn.execute("SELECT count(*) " + _RECOVERABLE, params).fetchone()
        print("recoverable legacy option_pseudo_cusip rows:", n[0] if n else 0)
        if args.apply:
            cur = conn.execute(
                "UPDATE unresolved_13f_cusips SET resolution_status = NULL, last_observed_at = NOW() "
                "WHERE source IS NULL AND resolution_status = %(status)s AND cusip IN (SELECT u.cusip "
                + _RECOVERABLE
                + ")",
                params,
            )
            conn.commit()
            print("reset to NULL:", cur.rowcount)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
