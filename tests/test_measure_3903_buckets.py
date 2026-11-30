"""#3903 measurement scripts: the ratio buckets the spec cites, pinned at every edge (review PREVENTION, PR #3910)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from scripts.measure_3903_ib_deviation import bucket as ib_bucket
from scripts.measure_3903_ib_deviation import quarter_value
from scripts.measure_3903_premise import bucket as premise_bucket


@pytest.mark.parametrize(
    ("x", "label"),
    [
        ("0.7499", "<0.75"),
        ("0.75", "[0.75,0.95)"),
        ("0.9499", "[0.75,0.95)"),
        ("0.95", "[0.95,1.05]"),
        ("1.05", "[0.95,1.05]"),
        ("1.0501", "(1.05,1.25]"),
        ("1.25", "(1.05,1.25]"),
        ("1.2501", ">1.25"),
    ],
)
def test_ib_deviation_bucket_edges(x: str, label: str) -> None:
    assert ib_bucket(Decimal(x)) == label


@pytest.mark.parametrize(
    ("x", "label"),
    [
        ("0.4999", "<0.5"),
        ("0.5", "[0.5,0.8)"),
        ("0.7999", "[0.5,0.8)"),
        ("0.8", "[0.8,1.25]"),
        ("1.25", "[0.8,1.25]"),
        ("1.2501", "(1.25,2]"),
        ("2", "(1.25,2]"),
        ("2.0001", ">2"),
    ],
)
def test_premise_bucket_edges(x: str, label: str) -> None:
    assert premise_bucket(Decimal(x)) == label


def test_quarter_value_ignores_a_proxy_statement_fact() -> None:
    """#3914: a DEF 14A pay-versus-performance table tags NetIncomeLoss (here in thousands); only 10-K/10-Q count."""
    facts = [
        {
            "start": "2025-01-01",
            "end": "2025-12-31",
            "val": 449947000,
            "form": "10-K",
            "filed": "2026-02-26",
            "accn": "a",
        },
        {
            "start": "2025-01-01",
            "end": "2025-09-30",
            "val": 346373000,
            "form": "10-Q",
            "filed": "2025-11-04",
            "accn": "b",
        },
        {
            "start": "2025-01-01",
            "end": "2025-12-31",
            "val": 449947,
            "form": "DEF 14A",
            "filed": "2026-04-15",
            "accn": "c",
        },
    ]
    assert quarter_value(facts, date(2025, 12, 31)) == Decimal(103574000)
