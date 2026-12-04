"""#3870: export the PIT bundle clock snapshot from header-verified ``sec_filing_manifest.accepted_at``. Read-only.

A row is exported only when ``accepted_at`` equals the ``acceptance_utc`` of its ``found`` ``sec_acceptance_checks`` row
(the EDGAR header, #3714), so a value written by any other path is never a clock. The file is canonical JSON written
exclusively; ``scripts/build_3360_pit_fundamentals.py --clock`` copies it into the bundle and pins its sha256.
Accessions without a verified row are absent here, and the build falls back to ``filingDate``
(``docs/research/2026-12-03-3870-pit-bundle-clock.md``).

    PYTHONPATH=. uv run python -m scripts.export_3870_pit_clock --out <new clock.json>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Final, LiteralString

import psycopg

from app.config import Settings
from app.services.pit_fundamentals import clock_snapshot_bytes, normalise_acceptance

_VERIFIED: Final[LiteralString] = """
    SELECT m.accession_number, m.accepted_at
    FROM sec_filing_manifest m
    JOIN sec_acceptance_checks c ON c.accession_number = m.accession_number
    WHERE c.outcome = 'found' AND m.accepted_at IS NOT NULL AND m.accepted_at = c.acceptance_utc
    ORDER BY m.accession_number
"""


def export(conn: psycopg.Connection, out: Path) -> dict[str, object]:
    acceptance: dict[str, str] = {}
    for accession, accepted_at in conn.execute(_VERIFIED):
        if accepted_at.tzinfo is None:  # TIMESTAMPTZ yields aware values; a naive one would be misread
            raise RuntimeError(f"naive accepted_at for {accession}")
        value = normalise_acceptance(accepted_at.isoformat())
        if value is None:
            raise RuntimeError(f"unreadable accepted_at for {accession}")
        acceptance[accession] = value
    data = clock_snapshot_bytes(acceptance)
    with out.open("xb") as handle:  # exclusive: an existing snapshot is never replaced
        handle.write(data)
    return {"rows": len(acceptance), "sha256": hashlib.sha256(data).hexdigest()}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    with psycopg.connect(Settings().database_url) as conn:
        json.dump(export(conn, args.out), sys.stdout, indent=1, sort_keys=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
