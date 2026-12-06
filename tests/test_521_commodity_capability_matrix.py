"""Documentation contract for the commodity rows of the capability matrix."""

from __future__ import annotations

import json
from pathlib import Path

MATRIX = Path("docs/per-exchange-capability-matrix.md")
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
    assert "| corporate_events | `[]` (unverified:" in commodity
    assert "| business_summary | `[]` (unverified:" in commodity
    for capability in COMMODITY_CAPABILITIES:
        assert f"| {capability} |" in commodity

    lme_capture = json.loads((FIXTURES / "2_lme_CA.json").read_text())
    cme_capture = json.loads((FIXTURES / "40_cme_CL.json").read_text())
    for capture, provider in ((lme_capture, "lme"), (cme_capture, "cme")):
        assert capture["provider"] == provider
        assert capture["capture_status"] == "unavailable"
        assert capture["reason"]
        assert capture["source_url"].startswith("https://")
