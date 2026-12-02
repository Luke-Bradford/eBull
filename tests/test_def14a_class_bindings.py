"""#2351 M3 — the binding ledger row and the line-store round trip. Pure."""

from __future__ import annotations

import json
from decimal import Decimal

from app.services.def14a_binding import Decision, Identity
from app.services.def14a_class_bindings import (
    BINDING_RULE_VERSION,
    _cell_from_json,
    _cell_json,
    _has_class_evidence,
    _line_row,
    binding_row,
)
from app.services.def14a_item403_lines import AmountCell, Item403Line
from app.services.def14a_recipients import Cover

IDENT = Identity(("class", "A"), "Class A Common Stock", "c1")
COVER = Cover("c1", frozenset())


def _line(group: frozenset[str], table: int = 0, row: int = 3) -> Item403Line:
    cell = AmountCell(1, ("Class A", "Shares"), (), "1,000", Decimal("1000"), None)
    return Item403Line("Jane Doe", "director", table, row, False, (), None, group, (cell,), "labelled")


def _row(decision: Decision, lines: list[Item403Line]) -> tuple[object, ...] | None:
    return binding_row(
        instrument_id=7,
        accession="0000000000-26-000001",
        holder="Jane Doe",
        issuer_cik="0000000001",
        decision=decision,
        cover=COVER,
        identity=IDENT,
        lines=lines,
    )


def test_keep_and_confirmed_store_nothing() -> None:
    for outcome in ("keep", "confirmed"):
        assert _row(Decision(outcome, outcome), [_line(frozenset({"class:A"}))]) is None  # type: ignore[arg-type]


def test_withhold_row_has_no_shares_and_names_the_line_it_rests_on() -> None:
    row = _row(
        Decision("withhold", "other_class", lines=((0, 3),)),
        [_line(frozenset({"class:B"})), _line(frozenset({"class:A"}), row=9)],
    )
    assert row is not None
    assert row[4] == "withhold" and row[6] is None and row[7] == BINDING_RULE_VERSION
    evidence = json.loads(str(row[10]))
    assert [x["grid_row"] for x in evidence["lines"]] == [3]
    assert evidence["lines"][0]["group_evidence"] == ["class:B"]
    assert evidence["identity"] == [["class", "A"], "Class A Common Stock"]


def test_rebind_row_carries_the_figure_it_shows() -> None:
    row = _row(
        Decision("rebind", "other_class:rebound", shares=Decimal("141000"), lines=((0, 3),)),
        [_line(frozenset({"class:A"}))],
    )
    assert row is not None and row[4] == "rebind" and row[6] == Decimal("141000")
    assert row[8] == "c1" and row[9] == "Class A Common Stock"


def test_amount_cell_survives_the_json_round_trip() -> None:
    cell = AmountCell(4, ("Class B",), ("Series 1",), "*", None, Decimal("99.8"))
    assert _cell_from_json(json.loads(json.dumps(_cell_json(cell)))) == cell


def test_line_row_orders_columns_like_the_insert() -> None:
    row = _line_row("acc", "a" * 64, _line(frozenset({"class:A", "common"})))
    assert row[:4] == ("acc", "Jane Doe", 0, 3)
    assert row[9] == ["class:A", "common"] and row[12] == "a" * 64
    assert json.loads(str(row[11]))[0]["shares"] == "1000"


def test_class_evidence_shortcut() -> None:
    assert _has_class_evidence([_line(frozenset({"class:A"}))])
    assert _has_class_evidence([_line(frozenset({"preferred"}))])
    assert not _has_class_evidence([_line(frozenset({"common"}))])
