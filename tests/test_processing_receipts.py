"""Pure tests for the #2774 processing-receipt contract.

Spec: docs/specs/etl/2026-11-27-2774-process-then-compact.md.
The SQL mechanisms are covered in ``tests/test_processing_receipts_db.py``.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path
from typing import get_args

import pytest

from app.services import processing_receipts as pr
from app.services import rewash_filings
from app.services.raw_filings import KEPT_NEGLIGIBLE_DOCUMENT_KINDS, SWEPT_DOCUMENT_KINDS, DocumentKind

_SHA = "a" * 64
_OTHER_SHA = "b" * 64
_SPEC = Path(__file__).resolve().parents[1] / "docs/specs/etl/2026-11-27-2774-process-then-compact.md"


def _receipt(
    state: pr.ReceiptState = "completed",
    *,
    version: str = "v1",
    sha: str = _SHA,
    receipt_id: int = 1,
) -> pr.Receipt:
    return pr.Receipt(
        receipt_id=receipt_id,
        accession_number="0000000000-26-000001",
        document_kind="infotable_13f",
        payload_sha256=sha,
        contract_version=version,
        state=state,
        output_census={"institutional_holdings": 2},
        output_digest="d" * 64 if state == "completed" else None,
        recorded_at=datetime(2026, 11, 27, tzinfo=UTC),
    )


@pytest.mark.parametrize(
    ("latest", "sha", "swept", "expected"),
    [
        pytest.param(None, _SHA, False, "net_new", id="net_new"),
        pytest.param(None, _SHA, True, "net_new", id="net_new_even_when_swept"),
        pytest.param(_receipt(), _SHA, False, "current", id="current"),
        pytest.param(_receipt(version="v0"), _SHA, False, "stale", id="stale_version"),
        pytest.param(_receipt(sha=_OTHER_SHA), _SHA, False, "stale", id="stale_hash"),
        pytest.param(_receipt(version="v0"), _SHA, True, "stale", id="stale_and_swept"),
        pytest.param(_receipt("failed"), _SHA, False, "failed", id="failed"),
        pytest.param(_receipt("deferred"), _SHA, False, "deferred", id="deferred"),
        pytest.param(_receipt("started"), _SHA, False, "started", id="started"),
        pytest.param(_receipt(), _SHA, True, "compacted", id="compacted"),
    ],
)
def test_classify_state(latest: pr.Receipt | None, sha: str, swept: bool, expected: pr.LifecycleState) -> None:
    """Every lifecycle state is reachable on its own, and payload presence never
    decides net-new: only the absence of a receipt does."""
    assert pr.classify(latest=latest, payload_sha256=sha, swept=swept, contract_version="v1") == expected


def test_classify_without_a_payload_hash_is_stale() -> None:
    """A row whose bytes cannot be identified cannot prove its receipt is for them."""
    assert pr.classify(latest=_receipt(), payload_sha256=None, swept=False, contract_version="v1") == "stale"


def test_current_receipt_is_latest_row() -> None:
    """Append-only: a later failed receipt supersedes an earlier completed one."""
    rows = [_receipt(receipt_id=1), _receipt("failed", receipt_id=3), _receipt(receipt_id=2)]
    latest = pr.latest_receipt(rows)
    assert latest is not None and latest.receipt_id == 3
    assert pr.latest_receipt([]) is None


def test_output_digest_is_order_independent_and_value_sensitive() -> None:
    census = {"institutional_holdings": 2}
    rows_a = [("institutional_holdings", (1, "EQUITY", "100")), ("institutional_holdings", (2, "PUT", "5"))]
    rows_b = list(reversed(rows_a))
    assert pr.output_digest(census, rows_a) == pr.output_digest(census, rows_b)
    changed = [("institutional_holdings", (1, "EQUITY", "101")), rows_a[1]]
    assert pr.output_digest(census, changed) != pr.output_digest(census, rows_a)
    assert pr.output_digest({"institutional_holdings": 1}, rows_a[:1]) != pr.output_digest(census, rows_a)
    assert re.fullmatch(r"[0-9a-f]{64}", pr.output_digest(census, rows_a))


def test_contract_version_follows_parser_version() -> None:
    """A parser-version bump must change the contract version, so every prior
    receipt goes stale without anyone remembering to bump a second constant."""
    from app.services.institutional_holdings import _PARSER_VERSION_13F_INFOTABLE

    contract = pr.EXTRACTION_CONTRACTS["infotable_13f"]
    assert contract.parser_version == _PARSER_VERSION_13F_INFOTABLE
    assert contract.version.startswith(_PARSER_VERSION_13F_INFOTABLE + "+")


def test_contracts_cover_only_stored_body_kinds() -> None:
    """A contract stands in for a retained body, so it only makes sense for a kind
    whose body is retained today (the re-read class)."""
    assert set(pr.EXTRACTION_CONTRACTS) <= set(rewash_filings.registered_specs())
    for kind, contract in pr.EXTRACTION_CONTRACTS.items():
        assert contract.document_kind == kind


def test_admission_set_is_empty() -> None:
    """No kind is admitted to destructive compaction until its acceptance
    evidence is reviewed (#2774 acceptance: no deletion before review)."""
    assert pr.COMPACTION_ADMITTED_KINDS == frozenset()


def test_admitted_kinds_need_a_contract() -> None:
    assert pr.COMPACTION_ADMITTED_KINDS <= set(pr.EXTRACTION_CONTRACTS)


def test_compact_refuses_unadmitted_kind() -> None:
    """Refused before any connection is opened."""
    with pytest.raises(ValueError, match="not admitted"):
        pr.compact_payloads(document_kind="infotable_13f", execute=True, database_url="postgresql://unused/unused")


def test_compact_refuses_kind_without_contract() -> None:
    with pytest.raises(ValueError, match="no extraction contract"):
        pr.compact_payloads(document_kind="nt_body", execute=False, database_url="postgresql://unused/unused")


@pytest.mark.parametrize(("max_rows", "max_seconds"), [(0, 10.0), (10, 0.0)])
def test_compact_refuses_unbounded_runs(max_rows: int, max_seconds: float) -> None:
    with pytest.raises(ValueError):
        pr.compact_payloads(
            document_kind="infotable_13f",
            execute=False,
            database_url="postgresql://unused/unused",
            max_rows=max_rows,
            max_seconds=max_seconds,
        )


def _verdict_table() -> dict[str, str]:
    """Kind -> verdict from the spec's verdict table (rows start ``| `kind` |``)."""
    verdicts: dict[str, str] = {}
    for line in _SPEC.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^\|\s*`([a-z0-9_]+)`\s*\|\s*\*\*([a-z-]+)\*\*\s*\|", line)
        if m:
            verdicts[m.group(1)] = m.group(2)
    return verdicts


def test_every_retained_kind_has_a_verdict() -> None:
    """Every kind whose body is retained today (re-read or kept) carries a
    keep / compact / retain-until-resolved verdict in the checked-in audit."""
    retained = set(get_args(DocumentKind)) - SWEPT_DOCUMENT_KINDS
    assert retained == set(rewash_filings.registered_specs()) | set(KEPT_NEGLIGIBLE_DOCUMENT_KINDS)
    verdicts = _verdict_table()
    assert retained <= set(verdicts), sorted(retained - set(verdicts))
    assert set(verdicts.values()) <= {"keep", "compact", "retain-until-resolved"}
    # An admitted kind must have been judged compactable first.
    for kind in pr.COMPACTION_ADMITTED_KINDS:
        assert verdicts[kind] == "compact"


def test_audit_compare_holdings_counts_each_outcome() -> None:
    from decimal import Decimal

    from scripts.audit_2774_extraction_coverage import compare_holdings

    expected = {
        (1, "EQUITY"): (Decimal("100"), Decimal("1000.00")),
        (2, "EQUITY"): (Decimal("5"), Decimal("50")),
        (3, "PUT"): (Decimal("7"), None),
    }
    actual = {
        (1, "EQUITY"): (Decimal("100.0000"), Decimal("1000")),  # same value, different scale
        (2, "EQUITY"): (Decimal("6"), Decimal("50")),  # changed shares
        (4, "EQUITY"): (Decimal("1"), Decimal("1")),  # not in the body
    }
    assert compare_holdings(expected, actual) == (1, 1, 1, 1)


@pytest.mark.parametrize(("size", "band"), [(0, "<50KB"), (49_999, "<50KB"), (50_000, "<500KB"), (5_000_000, ">=5MB")])
def test_audit_size_band(size: int, band: str) -> None:
    from scripts.audit_2774_extraction_coverage import size_band

    assert size_band(size) == band


def test_compaction_cli_execute_needs_operator_approval(capsys: pytest.CaptureFixture[str]) -> None:
    """Refused before any connection: no flag, no destructive run."""
    from scripts.compact_2774_payloads import main

    assert main(["execute", "--kind", "infotable_13f"]) == 2
    assert "operator-approval" in capsys.readouterr().err
