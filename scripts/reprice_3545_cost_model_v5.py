"""#3545 slice 2: re-run the cost-side evidence under v4's band table and v5's, in one process.

    PYTHONPATH=. uv run python -m scripts.reprice_3545_cost_model_v5 --feasibility-3620 > .scratch/f.log 2>&1
    PYTHONPATH=. uv run python -m scripts.reprice_3545_cost_model_v5 --positions-v4 > .scratch/p4.log 2>&1

FLIGHT's scope ruling (option A): only evidence that spends no hold-out. Two arms:

- ``--feasibility-3620`` re-evaluates the committed #3620 condition-4 feasibility record
  (``docs/research/3620-condition4-feasibility.json``, W1 = the development window) from its own saved inputs,
  first under v4's table, which must reproduce the committed G values exactly (this proves the swap is complete),
  then under v5's. It writes nothing: the #3620 ledger and its one-look rule are untouched.
- ``--positions-v4`` runs ``scripts/verify_2240_cost_model.py --positions`` under v4's table, so its census sits
  beside the stock run under v5 on the same corpus and code. The stock run is the v5 arm:
  ``PYTHONPATH=. uv run python scripts/verify_2240_cost_model.py --positions``.

The swap: ``priced_with`` rebinds ``BANDS`` and ``UNKNOWN_NOMINAL_PRICE_BAND`` in ``cost_model`` and in every
loaded module that imported them by name, then puts every binding back. Read-only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections.abc import Collection, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Final

from app.services import cost_model
from app.services.cost_model import V4_BANDS, PriceBand
from app.services.factor_book_declaration import canonical_json

_REPO_ROOT: Final = Path(__file__).resolve().parents[1]
FEASIBILITY_RECORD: Final = _REPO_ROOT / "docs/research/3620-condition4-feasibility.json"


def _namespaces(skip: Collection[str] = ()) -> list[tuple[str, dict[str, object]]]:
    """Every loaded module's namespace, by module name, except those in ``skip``."""
    out: list[tuple[str, dict[str, object]]] = []
    for module_name, module in list(sys.modules.items()):
        namespace = getattr(module, "__dict__", None)
        if module_name not in skip and isinstance(namespace, dict):
            out.append((module_name, namespace))
    return out


def _rebind(
    namespaces: list[tuple[str, dict[str, object]]], old: dict[str, object], new: dict[str, object]
) -> list[tuple[dict[str, object], str, object]]:
    """In ``namespaces``, point each name bound to ``old[name]`` at ``new[name]``; return what was changed.

    ``from cost_model import BANDS`` gives the importer its own binding (``execution_tca``, ``hunt_compute``,
    ``verify_2240_cost_model``, ...), so swapping only ``cost_model``'s would leave those on the old table.
    Matching by identity touches only bindings of the very table being swapped.
    """
    changed: list[tuple[dict[str, object], str, object]] = []
    for _module_name, namespace in namespaces:
        for name, value in old.items():
            if namespace.get(name) is value:
                changed.append((namespace, name, value))
                namespace[name] = new[name]
    return changed


@contextmanager
def priced_with(bands: tuple[PriceBand, ...]) -> Iterator[None]:
    """Price everything in this process with ``bands`` until the block exits.

    Every loaded module's ``BANDS`` and ``UNKNOWN_NOMINAL_PRICE_BAND`` bindings of the live table are swapped. On
    exit exactly those bindings are put back, and a module first imported inside the block has its bindings of
    the swapped table pointed back at the live one. A module that held the swapped table before the block (one
    bound to ``V4_BANDS`` under either name, say) is left as it was.
    ⚠ Values DERIVED from the table at import (s12's ``CHEAPEST_BAND``) are not re-derived. Neither arm below
    reads one.
    """
    cost_model._check_bands_are_total(bands)
    live: dict[str, object] = {
        "BANDS": cost_model.BANDS,
        "UNKNOWN_NOMINAL_PRICE_BAND": cost_model.UNKNOWN_NOMINAL_PRICE_BAND,
    }
    swapped: dict[str, object] = {
        "BANDS": bands,
        "UNKNOWN_NOMINAL_PRICE_BAND": max(bands, key=lambda band: band.p75_spread_pct),
    }
    before = _namespaces()
    changed = _rebind(before, live, swapped)
    try:
        yield
    finally:
        for namespace, name, value in changed:
            namespace[name] = value
        _rebind(_namespaces(skip={module_name for module_name, _ in before}), swapped, live)


def feasibility_3620() -> int:
    from scripts import plan_3620_feasibility as plan

    stored = json.loads(FEASIBILITY_RECORD.read_text(encoding="utf-8"))
    if hashlib.sha256(canonical_json(stored["inputs"])).hexdigest() != stored["input_sha256"]:
        print("committed inputs do not match their sha256 — refusing")
        return 1
    print(f"#3620 feasibility record {stored['run_id']}, charged under {stored['cost_model_id']}")
    print(f"  committed: n {stored['n']}  G TSMOM {stored['g_book']!r}  G B1 {stored['g_b1']!r}  {stored['verdict']}")
    with priced_with(V4_BANDS):
        v4 = plan.evaluate_record(stored["inputs"])
    with priced_with(cost_model.BANDS):
        v5 = plan.evaluate_record(stored["inputs"])
    reproduced = all(v4.get(k) == stored.get(k) for k in ("verdict", "n", "g_book", "g_b1"))
    for label, out in (("v4 table", v4), ("v5 table", v5)):
        print(
            f"  {label}:  n {out.get('n')}  G TSMOM {out.get('g_book')!r}  G B1 {out.get('g_b1')!r}  {out['verdict']}"
        )
    print(f"  v4 reproduces the committed record: {reproduced}")
    if "g_book" in v5:
        print(
            f"  v5 - v4:  G TSMOM {v5['g_book'] - v4['g_book']:+.6f}  G B1 {v5['g_b1'] - v4['g_b1']:+.6f}  "
            f"gap (TSMOM - B1) {v4['g_book'] - v4['g_b1']:+.6f} -> {v5['g_book'] - v5['g_b1']:+.6f}"
        )
    return 0 if reproduced else 1


def positions_v4() -> int:
    from scripts import verify_2240_cost_model as verify

    with priced_with(V4_BANDS):
        print("[positions under the v4 table — the id printed below is the live one; the charges are v4's]")
        return verify.positions(limit=None)


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    arm = parser.add_mutually_exclusive_group(required=True)
    arm.add_argument("--feasibility-3620", action="store_true")
    arm.add_argument("--positions-v4", action="store_true")
    args = parser.parse_args()
    return feasibility_3620() if args.feasibility_3620 else positions_v4()


if __name__ == "__main__":
    sys.exit(main())
