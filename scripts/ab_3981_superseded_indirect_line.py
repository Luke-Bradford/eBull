"""#3981 — full-population A/B of ``_INSIDER_SUPERSEDED_INDIRECT_LINE_DROP``.

Control = ``refresh_insiders_current_batch`` as it stands on a git ref (default ``origin/main``,
loaded with ``scripts.ab_3227_holding_line_sum._load_control``). Treatment = the working tree. Both
arms run inside one transaction per batch that is ROLLED BACK, so nothing is written.

The reach is every instrument where a holder has a live I-marked ``:NDH:`` observation on the
``direct`` key AND a live ``indirect`` observation — the only place the clause can act.

Stage 1 diffs ``_current`` and checks the change only REMOVES ``direct`` keys. Stage 2 renders the
ownership rollup under both arms for every changed instrument and lists each one, largest insider
move first, with the dropped line and the later filing that superseded it (the hand check against
EDGAR starts from those two accessions). ``--cap`` adds stage 3: the insider slice of EVERY
instrument with insider rows, treatment arm, and every one over 100% of shares outstanding.

    PYTHONPATH=. uv run python -m scripts.ab_3981_superseded_indirect_line [--ref origin/main] [--cap]

``--apply`` is the backfill, run once AFTER the change is deployed: it refreshes ``_current`` with
the working-tree projection for the reach and COMMITS. A projection change moves no observation
watermark, so the repair sweep never re-runs these instruments by itself.
"""

from __future__ import annotations

import argparse
import sys
from decimal import Decimal
from typing import Any

import psycopg

from app.config import settings
from app.services import ownership_observations as new_obs
from app.services.ownership_rollup import get_ownership_rollup
from scripts.ab_3227_holding_line_sum import _arm, _load_control

_BATCH = 200

_REACH_SQL = """
SELECT DISTINCT n.instrument_id
  FROM ownership_insiders_observations n
 WHERE n.source_document_id ~ ':NDH:[0-9]+$' AND n.known_to IS NULL
   AND n.ownership_nature = 'direct' AND n.direct_indirect = 'I'
   AND EXISTS (
       SELECT 1 FROM ownership_insiders_observations i
        WHERE i.instrument_id = n.instrument_id AND i.holder_identity_key = n.holder_identity_key
          AND i.ownership_nature = 'indirect' AND i.known_to IS NULL
   )
 ORDER BY 1
"""

# The later indirect total that superseded a dropped line: the holder's ``indirect`` key in the
# treatment arm.
_INDIRECT_SQL = """
SELECT source_accession, filed_at, shares
  FROM ownership_insiders_current
 WHERE instrument_id = %s AND holder_identity_key = %s AND ownership_nature = 'indirect'
"""


def _insider_slice(conn: psycopg.Connection[Any], symbol: str, iid: int) -> tuple[Decimal, Decimal]:
    # main() runs at REPEATABLE READ and each arm is one transaction that is rolled back.
    # ownership-rollup-snapshot: caller-owned — snapshot_read() would COMMIT the arm's refresh.
    r = get_ownership_rollup(conn, symbol, iid)
    ins = next((s for s in r.slices if s.category == "insiders"), None)
    return (ins.total_shares, ins.pct_outstanding) if ins else (Decimal(0), Decimal(0))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ref", default="origin/main", help="control ref; its code is EXECUTED — trusted refs only")
    ap.add_argument("--apply", action="store_true", help="refresh _current with the new projection and commit")
    ap.add_argument("--cap", action="store_true", help="also check every instrument's insider total against 100%%")
    args = ap.parse_args()

    with psycopg.connect(settings.database_url) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.execute("SET jit = off")
        ids = [int(r[0]) for r in conn.execute(_REACH_SQL).fetchall()]
        conn.rollback()
        print(f"instruments in reach                             {len(ids):>8,}")
        if args.apply:
            for i in range(0, len(ids), _BATCH):
                new_obs.refresh_insiders_current_batch(conn, instrument_ids=ids[i : i + _BATCH])
                conn.commit()
            print(f"applied: refreshed {len(ids):,} instruments")
            return 0
        control = _load_control(args.ref)

        dropped: dict[tuple[Any, ...], tuple[Any, ...]] = {}
        other_moves = 0
        for i in range(0, len(ids), _BATCH):
            batch = ids[i : i + _BATCH]
            conn.execute("SELECT 1")  # open the outer transaction; the refreshers nest as savepoints
            a = _arm(conn, control.refresh_insiders_current_batch, batch)
            b = _arm(conn, new_obs.refresh_insiders_current_batch, batch)
            conn.rollback()
            for k in a.keys() - b.keys():
                dropped[k] = a[k]
            other_moves += len(b.keys() - a.keys()) + sum(a[k] != b[k] for k in a.keys() & b.keys())
        print(f"_current keys dropped                            {len(dropped):>8,}")
        not_direct = sum(k[2] != "direct" for k in dropped)
        print(f"  of which not a direct :NDH: key                {not_direct:>8,}   (must be 0)")
        print(f"keys added or otherwise changed                  {other_moves:>8,}   (must be 0)")

        changed = sorted({k[0] for k in dropped})
        symbols = dict(
            conn.execute(
                "SELECT instrument_id, symbol FROM instruments WHERE instrument_id = ANY(%(ids)s::bigint[])",
                {"ids": changed},
            ).fetchall()
        )
        conn.rollback()
        rows: list[tuple[str, int, Decimal, Decimal, Decimal, Decimal, list[str]]] = []
        for iid in changed:
            sym = symbols.get(iid, "?")
            conn.execute("SELECT 1")
            control.refresh_insiders_current(conn, instrument_id=iid)
            ta, pa = _insider_slice(conn, sym, iid)
            new_obs.refresh_insiders_current(conn, instrument_id=iid)
            tb, pb = _insider_slice(conn, sym, iid)
            notes = []
            for k, v in dropped.items():
                if k[0] != iid:
                    continue
                later = conn.execute(_INDIRECT_SQL, (iid, k[1])).fetchone()
                # v = (holder_cik, holder_name, source, doc_id, accession, url, filed_at, start, end, shares)
                notes.append(
                    f"{v[1]}: dropped {v[3]} {v[9]:,.0f} (filed {v[6]:%Y-%m-%d})"
                    + (f"; later indirect {later[0]} {later[2]:,.0f} (filed {later[1]:%Y-%m-%d})" if later else "")
                )
            conn.rollback()
            rows.append((sym, iid, ta, tb, pa, pb, notes))

        rows.sort(key=lambda r: -abs(r[3] - r[2]))
        moved = [r for r in rows if r[2] != r[3]]
        print("\n=== rollup, every instrument whose _current changed (largest insider move first) ===")
        print(f"insider slice total moved                        {len(moved):>8,}")
        up, down = sum(r[3] > r[2] for r in rows), sum(r[3] < r[2] for r in rows)
        print(f"  up / down                                      {up:>4,} / {down:,}")
        print(f"  unchanged (absorbed by owner-once / MAX)       {len(rows) - len(moved):>8,}")
        over_a, over_b = sum(r[4] > 1 for r in rows), sum(r[5] > 1 for r in rows)
        print(f"over 100% before / after                         {over_a:>4,} / {over_b:,}")
        for n, (sym, iid, ta, tb, pa, pb, notes) in enumerate(rows, 1):
            print(f"{n:>4} {sym:<10} iid={iid:<8} {ta:>16,.0f} ({pa * 100:6.2f}%) -> {tb:>16,.0f} ({pb * 100:6.2f}%)")
            for note in notes:
                print(f"       {note}")

        if args.cap:
            reach = set(ids)
            every = [
                (int(r[0]), str(r[1]))
                for r in conn.execute(
                    "SELECT DISTINCT c.instrument_id, i.symbol FROM ownership_insiders_current c"
                    " JOIN instruments i USING (instrument_id) ORDER BY 1"
                ).fetchall()
            ]
            conn.rollback()
            over: list[tuple[str, int, Decimal, Decimal]] = []
            for iid, sym in every:
                conn.execute("SELECT 1")
                if iid in reach:
                    new_obs.refresh_insiders_current(conn, instrument_id=iid)
                total, pct = _insider_slice(conn, sym, iid)
                conn.rollback()
                if pct > 1:
                    over.append((sym, iid, total, pct))
            print(f"\n=== cap: insider total over 100% of shares outstanding, treatment, {len(every):,} instruments")
            print(f"over 100%                                        {len(over):>8,}")
            for sym, iid, total, pct in sorted(over, key=lambda r: -r[3]):
                print(f"  {sym:<10} iid={iid:<8} {total:>16,.0f} ({pct * 100:7.2f}%)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
