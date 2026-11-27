"""#2774 — issue processing receipts, dry-run and (once admitted) run receipt-gated compaction.

Spec: ``docs/specs/etl/2026-11-27-2774-process-then-compact.md`` §4.

``issue``
    Append receipts for every raw row of the kind without a current completed
    receipt. Writes receipts only; never touches a payload. Resumable.
``dry-run``
    Population by lifecycle state, eligible rows, logical and physical bytes.
    Writes nothing.
``execute``
    Null the payloads of eligible rows. Refused unless the kind is in
    ``processing_receipts.COMPACTION_ADMITTED_KINDS`` AND
    ``--i-have-operator-approval`` is passed. Irreversible except by a
    hash-verified re-fetch.

Run::

    PYTHONPATH=. uv run python scripts/compact_2774_payloads.py issue --kind infotable_13f
    PYTHONPATH=. uv run python scripts/compact_2774_payloads.py dry-run --kind infotable_13f
    PYTHONPATH=. uv run python scripts/compact_2774_payloads.py execute --kind infotable_13f \\
        --max-rows 5000 --i-have-operator-approval
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys

from app.services import processing_receipts as pr


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["issue", "dry-run", "execute"])
    parser.add_argument("--kind", required=True, choices=sorted(pr.EXTRACTION_CONTRACTS))
    parser.add_argument("--max-rows", type=int, default=5000)
    parser.add_argument("--max-seconds", type=float, default=1800.0)
    parser.add_argument("--after", default="", help="resume after this accession (last_accession of a prior pass)")
    parser.add_argument("--i-have-operator-approval", action="store_true", dest="approved")
    args = parser.parse_args(argv)

    if args.action == "issue":
        result: object = pr.issue_receipts(document_kind=args.kind, max_rows=args.max_rows, after=args.after)
    elif args.action == "dry-run":
        result = pr.compact_payloads(document_kind=args.kind, execute=False, after=args.after)
    else:
        if not args.approved:
            print("execute needs --i-have-operator-approval: compaction deletes stored bodies.", file=sys.stderr)
            return 2
        result = pr.compact_payloads(
            document_kind=args.kind,
            execute=True,
            max_rows=args.max_rows,
            max_seconds=args.max_seconds,
            after=args.after,
        )
    print(json.dumps(dataclasses.asdict(result), indent=2, default=str))  # type: ignore[call-overload]
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
