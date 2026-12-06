"""Documentation contract for the Digital Currency capability investigation (#520)."""

import json
import re
from pathlib import Path

ROOT = Path(__file__).parent.parent
MATRIX = ROOT / "docs" / "per-exchange-capability-matrix.md"
RESEARCH = ROOT / "docs" / "research" / "2026-12-05-520-crypto-capability-matrix.md"
SAMPLES = ROOT / "docs" / "research" / "per-exchange-samples"

CAPABILITIES = (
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
EXPECTED_PROVIDERS = {
    "filings": set(),
    "fundamentals": set(),
    "dividends": set(),
    "insider": set(),
    "analyst": set(),
    "ratings": set(),
    "esg": set(),
    "ownership": set(),
    "corporate_events": set(),
    "business_summary": {"coingecko"},
    "officers": set(),
}


def _crypto_section(text: str) -> str:
    assert "## Crypto — investigation ticket #520" in text, "crypto matrix heading is missing"
    return text.split("## Crypto — investigation ticket #520", 1)[1].split("## Commodity", 1)[0]


def test_crypto_matrix_has_a_decision_for_each_v1_capability() -> None:
    section = _crypto_section(MATRIX.read_text())

    for capability in CAPABILITIES:
        match = re.search(rf"^\| {capability} \| `?(\[.*?\])`?", section, re.MULTILINE)
        assert match
        providers = set(re.findall(r'"([a-z_]+)"', match.group(1)))
        assert providers == EXPECTED_PROVIDERS[capability]
    assert "_pending #520_" not in section


def test_crypto_research_records_evaluated_source_fixtures() -> None:
    text = RESEARCH.read_text()

    assert "`coingecko`" in text
    assert "`glassnode`" in text
    assert "Date: 2026-12-06" in text
    sample = json.loads((SAMPLES / "8_coingecko_BTC.json").read_text())

    assert sample["id"] == "bitcoin"
    assert sample["symbol"] == "btc"
    assert sample["description"]["en"]
    assert sample["last_updated"]
