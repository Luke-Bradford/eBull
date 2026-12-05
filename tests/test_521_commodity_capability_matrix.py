"""Documentation contract for the commodity rows of the capability matrix."""

from __future__ import annotations

from pathlib import Path

MATRIX = Path("docs/per-exchange-capability-matrix.md")
RESEARCH = Path("docs/research/2026-12-05-521-commodity-capability-matrix.md")
FIXTURES = Path("docs/research/per-exchange-samples")
COMMODITY_CAPABILITIES = (
    "filings",
    "fundamentals",
    "dividends",
    "insider",
    "analyst",
    "ratings",
    "esg",
    "ownership",
    "corporate_events",
    "business_summary",
    "officers",
)


def test_commodity_rows_are_complete_and_have_source_samples() -> None:
    matrix = MATRIX.read_text()
    commodity = matrix.split("## Commodity — investigation ticket #521", 1)[1]

    assert "| Capability | `2` Commodity | `40` CME |" in commodity
    assert "_pending #521_" not in commodity
    for capability in COMMODITY_CAPABILITIES:
        assert f"| {capability} |" in commodity

    assert (FIXTURES / "2_lme_CA.json").is_file()
    assert (FIXTURES / "40_cme_CL.json").is_file()
    research = RESEARCH.read_text()
    assert "| Capability | `2` Commodity | `40` CME |" in research
    assert "_pending #521_" not in research
