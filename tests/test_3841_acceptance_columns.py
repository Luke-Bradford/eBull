"""#3856: the acceptance script's drift compare finds each step column by name (``STEP_COLUMNS``), not position."""

from __future__ import annotations

import json
import re
from datetime import UTC, date, datetime
from decimal import Decimal

from app.services.pit_market_cap import Concept, Refusal, Selection, Step
from app.services.pit_market_cap_build import STEP_COLUMNS, BasisStamp, step_row
from scripts.measure_3841_acceptance import (
    _STORED_STEPS_SQL,
    COMPARED_COLUMNS,
    EVIDENCE_COLUMN,
    VALID_FROM_COLUMN,
    _comparable,
    rebuilt_key,
)

STEP = Step(
    valid_from=date(2026, 1, 2),
    valid_to=date(2026, 2, 3),
    selection=Selection(
        concept=Concept.BALANCE_SHEET,
        accession="0000000001-26-000001",
        context=date(2025, 12, 31),
        accepted_at=datetime(2026, 1, 1, 21, 0, tzinfo=UTC),
        shares=Decimal(123_456),
        values=(Decimal(123_456),),
    ),
    split_factor=2.0,
    refusal=Refusal.SHARES_AMBIGUOUS,
    window=(),
    evidence={"b": 1, "a": [2]},
)
STAMP = BasisStamp(revision_count=7, backdated_insert_count=8, bars_through=date(2026, 3, 4))


def test_step_row_matches_step_columns() -> None:
    row = step_row(41, STEP, STAMP, 99)
    by_name = dict(zip(STEP_COLUMNS, row, strict=True))
    assert by_name == {
        "instrument_id": 41,
        "valid_from": date(2026, 1, 2),
        "valid_to": date(2026, 2, 3),
        "shares_concept": "balance_sheet",
        "accession": "0000000001-26-000001",
        "context_date": date(2025, 12, 31),
        "accepted_at": datetime(2026, 1, 1, 21, 0, tzinfo=UTC),
        "shares_reported": Decimal(123_456),
        "split_factor": 2.0,
        "refusal": "shares_ambiguous",
        "evidence": json.dumps({"a": [2], "b": 1}, sort_keys=True),
        "revision_count": 7,
        "backdated_insert_count": 8,
        "bars_through": date(2026, 3, 4),
        "build_id": 99,
    }


def test_stored_sql_selects_compared_columns_in_order() -> None:
    select_list = re.search(r"SELECT(.*?)FROM", _STORED_STEPS_SQL.as_string(), re.S)
    assert select_list is not None
    selected = tuple(name.strip().strip('"') for name in select_list.group(1).split(","))
    assert selected == ("instrument_id", *COMPARED_COLUMNS)
    assert set(COMPARED_COLUMNS) == set(STEP_COLUMNS) - {"instrument_id", "build_id"}
    assert COMPARED_COLUMNS[EVIDENCE_COLUMN] == "evidence"
    assert COMPARED_COLUMNS[VALID_FROM_COLUMN] == "valid_from"


def test_comparable_keys_match_between_rebuilt_and_stored() -> None:
    rebuilt = rebuilt_key(step_row(41, STEP, STAMP, 0))
    # What _STORED_STEPS_SQL returns after instrument_id: psycopg loads jsonb evidence as a dict.
    by_name = dict(zip(STEP_COLUMNS, step_row(41, STEP, STAMP, 0), strict=True))
    stored = _comparable([{"b": 1, "a": [2]} if name == "evidence" else by_name[name] for name in COMPARED_COLUMNS])
    assert rebuilt == stored
    assert rebuilt[VALID_FROM_COLUMN] == date(2026, 1, 2)
