"""#3869: backfill ``sec_filing_manifest.filing_date`` from EDGAR's quarterly master index.

``filing_date`` is EDGAR's Date Filed. The quarterly ``full-index/{Y}/QTR{n}/master.idx`` lists every accession of
the quarter with that date, so one request per quarter covers every manifest row filed in it. Only rows whose
``filing_date`` is NULL are written, and no other column is touched. A row the index does not list stays NULL, and
its readers keep their ``filed_at`` fallback.

The quarters walked are those of the NULL rows' ``filed_at`` and of the day before it: a shifted JSON acceptance
can move a quarter's last filing into the next quarter in UTC.

    PYTHONPATH=. uv run python -m scripts.backfill_3869_filing_date --census
    PYTHONPATH=. uv run python -m scripts.backfill_3869_filing_date --year 2025 --quarter 4 --dry-run
    PYTHONPATH=. uv run python -m scripts.backfill_3869_filing_date --from-year 1993
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from datetime import date
from typing import Any, Final, LiteralString

import psycopg

from app.config import Settings
from app.providers.implementations.sec_daily_index import HttpGet
from app.providers.implementations.sec_edgar import SecFilingsProvider
from app.providers.implementations.sec_full_index import read_master_idx

_BATCH: Final = 10_000

_QUARTERS_SQL: Final[LiteralString] = """
    SELECT DISTINCT extract(year FROM d)::int, extract(quarter FROM d)::int
      FROM sec_filing_manifest m,
           LATERAL (VALUES ((m.filed_at AT TIME ZONE 'UTC')::date),
                           ((m.filed_at AT TIME ZONE 'UTC')::date - 1)) AS v(d)
     WHERE m.filing_date IS NULL AND left(m.source, 4) = 'sec_'
     ORDER BY 1, 2
"""

_NULL_IN_QUARTER_SQL: Final[LiteralString] = """
    SELECT accession_number FROM sec_filing_manifest
     WHERE filing_date IS NULL
       AND filed_at >= make_timestamptz(%(y)s, %(m)s, 1, 0, 0, 0, 'UTC') - interval '1 day'
       AND filed_at <  make_timestamptz(%(y)s, %(m)s, 1, 0, 0, 0, 'UTC') + interval '3 months' + interval '1 day'
"""

_APPLY_SQL: Final[LiteralString] = """
    UPDATE sec_filing_manifest m SET filing_date = v.d
      FROM unnest(%(accessions)s::text[], %(dates)s::date[]) AS v(a, d)
     WHERE m.accession_number = v.a AND m.filing_date IS NULL
"""

_CENSUS_SQL: Final[LiteralString] = """
    SELECT source, count(*) AS total, count(*) FILTER (WHERE filing_date IS NULL) AS null_filing_date
      FROM sec_filing_manifest GROUP BY source ORDER BY source
"""


def dated_accessions(rows: Iterable[tuple[str, date | None]]) -> tuple[dict[str, date], set[str]]:
    """One date per accession from index rows, and the accessions the index dates two ways (left out).

    A filing with several CIKs is listed once per CIK, with the same Date Filed. A row with no parsed date is
    skipped: the index's quarter-start fallback is not a filing date."""
    dated: dict[str, date] = {}
    conflicts: set[str] = set()
    for accession, filing_date in rows:
        if filing_date is None:
            continue
        seen = dated.setdefault(accession, filing_date)
        if seen != filing_date:
            conflicts.add(accession)
    for accession in conflicts:
        dated.pop(accession, None)
    return dated, conflicts


def apply_filing_dates(conn: psycopg.Connection[Any], dated: dict[str, date]) -> int:
    """Write ``filing_date`` on the NULL rows among ``dated``; returns the rows written."""
    items = sorted(dated.items())
    written = 0
    for start in range(0, len(items), _BATCH):
        chunk = items[start : start + _BATCH]
        cur = conn.execute(_APPLY_SQL, {"accessions": [a for a, _ in chunk], "dates": [d for _, d in chunk]})
        written += cur.rowcount
    return written


def backfill_quarter(
    conn: psycopg.Connection[Any], http_get: HttpGet, year: int, quarter: int, *, dry_run: bool
) -> dict[str, int]:
    """Read one quarter's master.idx and fill the NULL rows it dates. Commits unless ``dry_run``."""
    nulls = {str(r[0]) for r in conn.execute(_NULL_IN_QUARTER_SQL, {"y": year, "m": (quarter - 1) * 3 + 1}).fetchall()}
    index_rows = 0
    pairs: list[tuple[str, date | None]] = []
    for row in read_master_idx(http_get, year, quarter, allow_404=True):
        index_rows += 1
        if row.accession_number in nulls:
            pairs.append((row.accession_number, row.filing_date))
    dated, conflicts = dated_accessions(pairs)
    written = 0 if dry_run else apply_filing_dates(conn, dated)
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return {
        "null_rows_in_window": len(nulls),
        "index_rows": index_rows,
        "dated": len(dated),
        "conflicting_dates": len(conflicts),
        "written": written,
    }


def _quarters(conn: psycopg.Connection[Any], args: argparse.Namespace) -> list[tuple[int, int]]:
    if args.year is not None:
        return [(args.year, q) for q in ([args.quarter] if args.quarter else [1, 2, 3, 4])]
    return [(int(y), int(q)) for y, q in conn.execute(_QUARTERS_SQL).fetchall() if int(y) >= args.from_year]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--census", action="store_true", help="print NULL filing_date counts per source and stop")
    parser.add_argument("--year", type=int, help="one year (with --quarter, one quarter)")
    parser.add_argument("--quarter", type=int, choices=[1, 2, 3, 4])
    parser.add_argument("--from-year", type=int, default=1993, help="first year walked when --year is absent")
    parser.add_argument("--dry-run", action="store_true", help="count, then roll back")
    args = parser.parse_args()

    settings = Settings()
    with psycopg.connect(settings.database_url) as conn:
        conn.execute("SET statement_timeout = '300s'")
        if args.census:
            for source, total, null in conn.execute(_CENSUS_SQL).fetchall():
                print(f"census source={source} total={total} null_filing_date={null}")
            return
        quarters = _quarters(conn, args)
        conn.commit()
        print(f"quarters={len(quarters)}")
        with SecFilingsProvider(user_agent=settings.sec_user_agent) as provider:

            def http_get(url: str, headers: dict[str, str]) -> tuple[int, bytes]:
                response = provider._http.get(url, headers=headers)  # noqa: SLF001 — the shared rate-limited client
                return response.status_code, response.content

            for year, quarter in quarters:
                stats = backfill_quarter(conn, http_get, year, quarter, dry_run=args.dry_run)
                print(f"{year}Q{quarter} " + " ".join(f"{k}={v}" for k, v in stats.items()), flush=True)


if __name__ == "__main__":
    main()
