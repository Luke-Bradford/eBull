"""#3714: the final Acceptance gate — a header sample drawn from the frozen baseline, NULLs included."""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from scripts import measure_3714_acceptance as measure
from scripts.measure_3714_acceptance import BaselineRow, baseline_gate, baseline_population

HEADER = datetime(2026, 1, 29, 21, 30, 33, tzinfo=UTC)
LEGACY = HEADER - timedelta(hours=5)
CIK = "0000320193"


def _row(status: str, accepted: datetime | None, header: datetime | None = HEADER) -> BaselineRow:
    return BaselineRow("0000320193-26-000001", CIK, "sec_8k", accepted, status, header)


def _found(n: int) -> list[BaselineRow]:
    return [_row("found", HEADER) for _ in range(n)]


def test_baseline_sample_includes_rows_cleared_to_null(ebull_test_conn: psycopg.Connection[tuple]) -> None:
    conn = ebull_test_conn
    for n, value in ((1, HEADER), (2, None)):
        accession = f"0000320193-26-{n:06d}"
        conn.execute(
            """
            INSERT INTO sec_filing_manifest (accession_number, cik, form, source, subject_type, subject_id, filed_at)
            VALUES (%s, %s, '8-K', 'sec_8k', 'blockholder_filer', %s, %s)
            """,
            (accession, CIK, CIK, LEGACY),
        )
        if value is not None:
            with conn.transaction():
                conn.execute("SELECT set_config('ebull.acceptance_writer', 'header', true)")
                conn.execute(
                    "UPDATE sec_filing_manifest SET accepted_at = %s WHERE accession_number = %s", (value, accession)
                )
        # Both were in the baseline; the header later cleared the second (``absent``).
        conn.execute("INSERT INTO sec_acceptance_legacy VALUES (%s, %s, 'sec_8k', now())", (accession, LEGACY))

    population = baseline_population(conn)

    assert population == [
        ("0000320193-26-000001", CIK, "sec_8k", HEADER),
        ("0000320193-26-000002", CIK, "sec_8k", None),
    ]


def test_gate_passes_at_the_found_floor_with_no_offsets() -> None:
    rows = _found(270) + [_row("absent", None, None)] * 30

    gate = baseline_gate(rows)

    assert (gate.sampled, gate.found, gate.mismatched, gate.passed) == (300, 270, 0, True)


def test_gate_fails_below_the_found_floor() -> None:
    rows = _found(269) + [_row("http_404", HEADER - timedelta(hours=4), None)] * 31

    assert not baseline_gate(rows).passed


def test_gate_fails_on_one_non_zero_offset() -> None:
    rows = _found(299) + [_row("found", HEADER + timedelta(hours=4))]

    gate = baseline_gate(rows)

    assert (gate.mismatched, gate.passed) == (1, False)


def test_gate_fails_on_a_sample_smaller_than_the_spec_size() -> None:
    assert not baseline_gate(_found(299)).passed
    assert not baseline_gate([]).passed


def test_main_exits_non_zero_when_the_gate_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(measure, "Settings", lambda: None)
    monkeypatch.setattr(measure, "baseline", lambda *args: baseline_gate([]))
    monkeypatch.setattr(sys, "argv", ["measure_3714_acceptance", "baseline"])

    with pytest.raises(SystemExit) as exited:
        measure.main()

    assert exited.value.code == 1


def test_gate_fails_on_a_found_row_whose_accepted_at_is_null() -> None:
    rows = _found(299) + [_row("found", None)]

    gate = baseline_gate(rows)

    assert (gate.mismatched, gate.passed) == (1, False)
