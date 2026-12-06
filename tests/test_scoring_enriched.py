"""Tests for enhanced _value_score with fundamentals fallback."""

from __future__ import annotations

import pytest

from app.services.scoring import _value_score


class TestValueScoreEnriched:
    def test_value_score_fundamentals_both_signals(self) -> None:
        """Both fundamentals signals available.

        pe_ratio=10 → pe_score=clip(1-(10-10)/40)=1.0 (w=0.35)
        fcf_yield=0.08 → fy_score=clip(0.08/0.08)=1.0 (w=0.35)
        re-normalised, score=1.0
        """
        score, notes = _value_score(
            current_price=100.0,
            pe_ratio=10.0,
            fcf_yield=0.08,
        )
        assert score == pytest.approx(1.0)
        assert any("fundamentals fallback" in n for n in notes)

    def test_value_score_fundamentals_expensive_stock(self) -> None:
        """Both signals pointing to an expensive / weak stock.

        pe_ratio=50 → pe_score=clip(1-(50-10)/40)=clip(0.0)=0.0 (w=0.35)
        fcf_yield=0.01 → fy_score=clip(0.01/0.08)=0.125 (w=0.35)
        re-normalised, score=(0*0.35 + 0.125*0.35)/0.70=0.0625
        """
        score, notes = _value_score(
            current_price=100.0,
            pe_ratio=50.0,
            fcf_yield=0.01,
        )
        assert score == pytest.approx(0.0625)
        assert any("fundamentals fallback" in n for n in notes)

    def test_value_score_pe_only(self) -> None:
        """Fallback with only P/E available; re-normalised to weight 1.0.

        pe_ratio=15 → pe_score=clip(1-(15-10)/40)=clip(0.875)=0.875
        only one component, renormalized weight=1.0; score=0.875
        """
        score, notes = _value_score(
            current_price=100.0,
            pe_ratio=15.0,
        )
        assert score == pytest.approx(0.875)
        assert any("fundamentals fallback" in n for n in notes)

    def test_value_score_no_thesis_no_fundamentals(self) -> None:
        """All None → neutral 0.5."""
        score, notes = _value_score(
            current_price=100.0,
        )
        assert score == pytest.approx(0.5)
        assert any("fundamentals fallback" in n for n in notes)

    def test_value_score_fallback_note_no_thesis(self) -> None:
        """No thesis at all → note says 'no thesis' (#2005)."""
        _, notes = _value_score(
            current_price=100.0,
            pe_ratio=15.0,
            thesis_stance=None,
        )
        assert "fundamentals fallback (no thesis)" in notes

    def test_value_score_fallback_note_thesis_declined_targets(self) -> None:
        """Thesis exists but declined targets (avoid, null base) → note names the
        stance instead of misreporting the thesis as absent (#2005, BKTI class)."""
        _, notes = _value_score(
            current_price=100.0,
            pe_ratio=15.0,
            thesis_stance="avoid",
        )
        assert "fundamentals fallback (thesis without targets, stance: avoid)" in notes
        assert not any(n == "fundamentals fallback (no thesis)" for n in notes)

    def test_value_score_no_price(self) -> None:
        """current_price=None → neutral 0.5 regardless of other params."""
        score, notes = _value_score(
            current_price=None,
            pe_ratio=15.0,
            fcf_yield=0.06,
        )
        assert score == pytest.approx(0.5)
        assert any("current_price missing" in n for n in notes)

    def test_value_score_negative_fcf_yield(self) -> None:
        """Cash-burning company: fcf_yield=-0.05 → fy_score=clip(-0.05/0.08)=0.0."""
        score, notes = _value_score(
            current_price=100.0,
            fcf_yield=-0.05,
        )
        # Only fcf_yield component, fy_score=0.0, renormalized weight=1.0 → score=0.0
        assert score == pytest.approx(0.0)
        assert any("fundamentals fallback" in n for n in notes)
