"""Regression checks for the Asia-equities filings-source research (#511)."""

from __future__ import annotations

from pathlib import Path


_RESEARCH_PATH = Path("docs/research/2026-12-06-511-asia-equities-filings-strategy.md")

_MARKETS = {
    "Japan": ("13", "56"),
    "Hong Kong": ("21",),
    "Australia": ("31",),
    "China": ("45", "46"),
    "India": ("47",),
    "Singapore": ("49",),
    "South Korea": ("54",),
    "Taiwan": ("55",),
}


def _research() -> str:
    return _RESEARCH_PATH.read_text()


def test_research_covers_each_etoro_asia_equity_market() -> None:
    research = _research()

    for country, exchange_ids in _MARKETS.items():
        assert f"## {country}" in research
        for exchange_id in exchange_ids:
            assert f"`{exchange_id}`" in research


def test_research_recommends_filings_and_fundamentals_sources_per_country() -> None:
    research = _research()

    for country in _MARKETS:
        section = research.split(f"## {country}\n", maxsplit=1)[1].split("\n## ", maxsplit=1)[0]
        assert "**Filings:**" in section
        assert "**Fundamentals:**" in section


def test_research_estimates_effort_per_country() -> None:
    research = _research()

    for country in _MARKETS:
        section = research.split(f"## {country}\n", maxsplit=1)[1].split("\n## ", maxsplit=1)[0]
        assert "**Estimate:**" in section
