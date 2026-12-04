"""
Unit tests for the thesis engine service.

No network calls, no database, no live LLM API.
All external dependencies are stubbed or mocked.

Coverage:
  - stale detection: no thesis, missing/unknown frequency, in-window, past threshold
  - writer output validation: valid, missing fields, bad thesis_type, bad stance, out-of-range score
  - critic output validation: valid, missing fields, bad verdict
  - writer/critic retry-once + finish_reason propagation (#1919)
  - generate_thesis wiring: correct DB writes, version from DB, critic-fail isolation,
    last_reviewed_at update, thesis_runs recording
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from app.services.llm_client import LLMClientPair, LLMCompletion
from app.services.thesis import (
    _MAX_FUNDAMENTALS_SNAPSHOTS,
    _VALUATION_FIELDS,
    _WRITER_SYSTEM,
    StaleInstrument,
    ThesisResult,
    _band_exit_fired,
    _call_critic,
    _call_writer,
    _evaluable_prices,
    _memo_names_subject,
    _news_spike_fired,
    _price_move_fired,
    _shape_analytics_evidence,
    _shape_market_evidence,
    _shape_price_anchor,
    _shape_risk_metrics,
    _shape_ta_state,
    _shape_valuation,
    _to_float,
    _validate_critic_output,
    _validate_writer_output,
    find_stale_instruments,
    generate_thesis,
)

# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------

_NOW = datetime(2026, 4, 4, 12, 0, 0, tzinfo=UTC)


def _stale_row(
    instrument_id: int = 1,
    symbol: str = "AAPL",
    review_frequency: str | None = "weekly",
    latest_thesis_at: datetime | None = None,
    latest_event_created_at: datetime | None = None,
    latest_event_filing_type: str | None = None,
    break_fired: bool = False,
    bear_value: float | None = None,
    bull_value: float | None = None,
    close_now: float | None = None,
    close_now_date: date | None = None,
    close_at_mint: float | None = None,
    m7: float = 0,
    m30: float = 0,
) -> dict[str, object]:
    """One find_stale row keyed by its SELECT aliases (#2074).

    A column addition touches THIS factory only — never the test call
    sites (the #1988 positional-tail churn class). Defaults are the
    neutral v2 tail: no prices -> price rules not evaluated; zero news
    mass -> news_spike not evaluated."""
    return {
        "instrument_id": instrument_id,
        "symbol": symbol,
        "review_frequency": review_frequency,
        "latest_thesis_at": latest_thesis_at,
        "latest_event_created_at": latest_event_created_at,
        "latest_event_filing_type": latest_event_filing_type,
        "break_fired": break_fired,
        "bear_value": bear_value,
        "bull_value": bull_value,
        "close_now": close_now,
        "close_now_date": close_now_date,
        "close_at_mint": close_at_mint,
        "m7": m7,
        "m30": m30,
    }


_VALID_WRITER = {
    "thesis_type": "compounder",
    "confidence_score": 0.75,
    "stance": "buy",
    "buy_zone_low": 150.0,
    "buy_zone_high": 170.0,
    "base_value": 200.0,
    "bull_value": 250.0,
    "bear_value": 120.0,
    "break_conditions": ["Revenue growth falls below 10% for two consecutive quarters"],
    "memo_markdown": "## AAPL\n\nStrong compounder with durable moat.\n\n### Valuation\n\nTrading at fair value.",
}

_VALID_CRITIC = {
    "summary": "Valuation leaves no margin of safety given macro headwinds.",
    "key_risks": ["Multiple compression", "China revenue exposure"],
    "hidden_assumptions": ["Services growth continues at 15%+"],
    "evidence_gaps": ["No recent guidance on Vision Pro adoption"],
    "thesis_breakers": ["Apple loses App Store court ruling", "China ban on iPhone"],
    "verdict": "Moderate challenge",
}


def _make_conn(
    *,
    stale_rows: list[dict[str, object]] | None = None,
    insert_returns_version: int = 1,
    insert_returns_thesis_id: int = 901,
    inst_row: tuple | None = None,
) -> MagicMock:
    """
    Build a minimal psycopg connection mock.

    stale_rows:               rows returned by find_stale_instruments query
    insert_returns_version:   the thesis_version returned by the INSERT ... RETURNING
    insert_returns_thesis_id: the thesis_id returned by the INSERT ... RETURNING
    inst_row:                 row returned by the instruments SELECT

    Every executed statement (whitespace-normalised, lowercase) is
    appended to ``conn.sql_log`` so tests can assert on the write
    sequence (thesis_runs recording, coverage update).
    """
    conn = MagicMock()
    sql_log: list[str] = []
    conn.sql_log = sql_log

    def execute_side_effect(sql, params: dict | None = None):  # type: ignore[no-untyped-def]
        # sql may be a str OR a psycopg.sql.SQL/Composed object.
        # Normalise via str() so substring-based branch matching still
        # works regardless of which shape the service uses.
        cursor = MagicMock()
        sql_str = sql if isinstance(sql, str) else str(sql)
        sql_strip = " ".join(sql_str.split()).lower()
        sql_log.append(sql_strip)

        if "insert into thesis_runs" in sql_strip:
            cursor.fetchone.return_value = (77,)
        elif sql_strip.startswith("update thesis_runs"):
            cursor.rowcount = 1
        elif "insert into theses" in sql_strip:
            # Branch priority note: this check must come before any branch that
            # matches "from theses", because the atomic INSERT contains a scalar
            # subquery "FROM theses WHERE instrument_id = ..." — that substring
            # would also match the prior-thesis SELECT branch below if checked
            # first. Correct today; document the assumption explicitly.
            #
            # The mock bypasses real SQL entirely: it always returns the
            # configured (thesis_id, version) regardless of prior thesis state.
            # The correctness of the scalar subquery on the first-thesis
            # (no-prior-rows) path requires integration tests against a real DB.
            cursor.fetchone.return_value = (insert_returns_thesis_id, insert_returns_version)
        elif "as latest_thesis_at" in sql_strip:
            cursor.fetchall.return_value = stale_rows or []
        elif sql_strip.startswith("update coverage"):
            cursor.fetchone.return_value = None
        elif "from instruments" in sql_strip and "symbol" in sql_strip:
            default = ("AAPL", "Apple Inc.", "Technology", "Consumer Electronics", "US", "USD")
            cursor.fetchone.return_value = inst_row or default
        elif "from fundamentals_snapshot" in sql_strip:
            cursor.fetchall.return_value = []
        elif "from filing_events" in sql_strip:
            cursor.fetchall.return_value = []
        elif "from news_events" in sql_strip:
            cursor.fetchall.return_value = []
        elif "from theses" in sql_strip and "order by thesis_version desc" in sql_strip:
            cursor.fetchone.return_value = None
        else:
            cursor.fetchall.return_value = []
            cursor.fetchone.return_value = None
        return cursor

    conn.execute.side_effect = execute_side_effect

    # #2074 — find_stale_instruments reads through
    # conn.cursor(row_factory=dict_row); route the cursor's execute into
    # the same dispatch so both access styles share one mock brain.
    def cursor_factory(*_args: object, **_kwargs: object) -> MagicMock:
        cm = MagicMock()
        cur = MagicMock()

        def cursor_execute(sql, params=None):  # type: ignore[no-untyped-def]
            result = execute_side_effect(sql, params)
            cur.fetchall = result.fetchall
            cur.fetchone = result.fetchone
            return cur

        cur.execute.side_effect = cursor_execute
        cm.__enter__ = MagicMock(return_value=cur)
        cm.__exit__ = MagicMock(return_value=False)
        return cm

    conn.cursor.side_effect = cursor_factory
    conn.transaction.return_value.__enter__ = MagicMock(return_value=None)
    conn.transaction.return_value.__exit__ = MagicMock(return_value=False)
    return conn


# ---------------------------------------------------------------------------
# Fake LLM client (#1919 — replaces the pre-provider Anthropic mock)
# ---------------------------------------------------------------------------


class _FakeLLMClient:
    """Scripted LLMClient: pops one completion (or raises one exception)
    per complete() call, recording every call's kwargs."""

    provider_name = "openai_compatible"
    model = "test-model"

    def __init__(self, completions: list[LLMCompletion | Exception]) -> None:
        self._completions = list(completions)
        self.calls: list[dict[str, object]] = []
        self.releases = 0

    def release_model(self) -> None:
        self.releases += 1

    def complete(self, *, system: str, user: str, max_tokens: int) -> LLMCompletion:
        self.calls.append({"system": system, "user": user, "max_tokens": max_tokens})
        if not self._completions:
            raise AssertionError("FakeLLMClient exhausted — test scripted too few completions")
        item = self._completions.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def _completion(payload: dict | str, finish_reason: str = "stop") -> LLMCompletion:
    text = payload if isinstance(payload, str) else json.dumps(payload)
    return LLMCompletion(text=text, finish_reason=finish_reason, model="test-model-resolved")


# ---------------------------------------------------------------------------
# _to_float
# ---------------------------------------------------------------------------


class TestToFloat:
    def test_none_returns_none(self) -> None:
        assert _to_float(None) is None

    def test_int_converts(self) -> None:
        assert _to_float(42) == 42.0

    def test_string_float_converts(self) -> None:
        assert _to_float("3.14") == pytest.approx(3.14)

    def test_invalid_string_returns_none(self) -> None:
        assert _to_float("not-a-number") is None

    def test_zero_converts(self) -> None:
        assert _to_float(0) == 0.0

    @pytest.mark.parametrize("val", ["nan", "inf", "-inf", float("nan"), float("inf"), float("-inf")])
    def test_non_finite_returns_none(self, val: object) -> None:
        # #2007: NaN silently defeats the ordering guard (nan > x is False) and
        # persists as a non-numeric target. Non-finite floats map to None here.
        assert _to_float(val) is None


# ---------------------------------------------------------------------------
# Stale detection
# ---------------------------------------------------------------------------


class TestFindStaleInstruments:
    def test_no_thesis_is_stale(self) -> None:
        # (instrument_id, symbol, review_frequency, latest_thesis_at,
        #  latest_event_filing_date, latest_event_filing_type, break_fired,
        #  bear_value, bull_value, close_now, close_now_date, close_at_mint,
        #  m7, m30)
        rows = [_stale_row(review_frequency="weekly", latest_thesis_at=None)]
        conn = _make_conn(stale_rows=rows)
        result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "no_thesis"
        assert result[0].symbol == "AAPL"

    def test_unknown_frequency_is_stale(self) -> None:
        rows = [_stale_row(review_frequency="biannual", latest_thesis_at=_NOW - timedelta(days=1))]
        conn = _make_conn(stale_rows=rows)
        result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "missing_frequency"

    def test_null_frequency_is_stale(self) -> None:
        rows = [_stale_row(review_frequency=None, latest_thesis_at=_NOW - timedelta(days=1))]
        conn = _make_conn(stale_rows=rows)
        result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "missing_frequency"

    def test_past_weekly_threshold_is_stale(self) -> None:
        # thesis created 8 days ago, weekly frequency → stale
        rows = [_stale_row(review_frequency="weekly", latest_thesis_at=_NOW - timedelta(days=8))]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "stale"

    def test_within_weekly_threshold_is_fresh(self) -> None:
        # thesis created 3 days ago, weekly frequency → fresh
        rows = [_stale_row(review_frequency="weekly", latest_thesis_at=_NOW - timedelta(days=3))]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert result == []

    def test_daily_threshold(self) -> None:
        # thesis created 25 hours ago, daily frequency → stale
        rows = [_stale_row(symbol="MSFT", review_frequency="daily", latest_thesis_at=_NOW - timedelta(hours=25))]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].symbol == "MSFT"

    def test_monthly_threshold(self) -> None:
        # thesis created 31 days ago, monthly frequency → stale
        rows = [_stale_row(symbol="TSLA", review_frequency="monthly", latest_thesis_at=_NOW - timedelta(days=31))]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1

    def test_multiple_instruments_mixed(self) -> None:
        rows = [
            _stale_row(review_frequency="weekly", latest_thesis_at=_NOW - timedelta(days=3)),  # fresh
            _stale_row(
                instrument_id=2, symbol="MSFT", review_frequency="weekly", latest_thesis_at=_NOW - timedelta(days=8)
            ),  # stale
            _stale_row(instrument_id=3, symbol="GOOG", review_frequency="weekly", latest_thesis_at=None),  # no thesis
        ]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        symbols = {r.symbol for r in result}
        assert "AAPL" not in symbols
        assert "MSFT" in symbols
        assert "GOOG" in symbols

    def test_exactly_at_threshold_is_stale(self) -> None:
        # now == created_at + 7 days exactly → stale (>= boundary)
        rows = [_stale_row(review_frequency="weekly", latest_thesis_at=_NOW - timedelta(days=7))]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "stale"

    def test_break_fired_on_fresh_thesis(self) -> None:
        # #2012 rule 5: fresh thesis + a break event for the LATEST thesis.
        rows = [_stale_row(review_frequency="weekly", latest_thesis_at=_NOW - timedelta(days=1), break_fired=True)]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "break_fired"

    def test_break_beats_cadence_stale(self) -> None:
        # Aged past cadence AND break fired → the specific reason wins
        # (Codex ckpt-2: break must not be shadowed by mere age).
        rows = [_stale_row(review_frequency="weekly", latest_thesis_at=_NOW - timedelta(days=30), break_fired=True)]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "break_fired"

    def test_break_never_masks_filing_event(self) -> None:
        # Rule ordering: a new 10-K and a fired break both present → the
        # filing-event reason wins (spec: break ordered AFTER event rules).
        rows = [
            _stale_row(
                review_frequency="weekly",
                latest_thesis_at=_NOW - timedelta(days=1),
                latest_event_created_at=_NOW,
                latest_event_filing_type="10-K",
                break_fired=True,
            )
        ]
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            result = find_stale_instruments(conn, tier=1)
        assert len(result) == 1
        assert result[0].reason == "event_new_10k"


# ---------------------------------------------------------------------------
# Staleness v2 (#1988) — pure predicates
# ---------------------------------------------------------------------------


class TestStalenessV2Predicates:
    _TODAY = _NOW.date()

    @pytest.mark.parametrize(
        ("close_now", "close_at_mint", "close_date", "expected"),
        [
            (100.0, 80.0, _NOW.date(), True),
            # Freshness bound is <= 10 days (#2012 price-input rule).
            (100.0, 80.0, (_NOW - timedelta(days=10)).date(), True),
            (100.0, 80.0, (_NOW - timedelta(days=11)).date(), False),
            # Zero/negative closes are non-price sentinels.
            (0.0, 80.0, _NOW.date(), False),
            (100.0, 0.0, _NOW.date(), False),
            (100.0, -1.0, _NOW.date(), False),
            (None, 80.0, _NOW.date(), False),
            (100.0, None, _NOW.date(), False),
            (100.0, 80.0, None, False),
        ],
    )
    def test_price_inputs_evaluable(
        self,
        close_now: float | None,
        close_at_mint: float | None,
        close_date: object,
        expected: bool,
    ) -> None:
        result = _evaluable_prices(close_now, close_at_mint, close_date, self._TODAY)  # type: ignore[arg-type]
        assert (result is not None) is expected
        if result is not None:
            assert result == (close_now, close_at_mint)

    @pytest.mark.parametrize(
        ("close_now", "close_at_mint", "expected"),
        [
            (70.0, 100.0, True),  # -30% exact boundary fires (>=)
            (70.1, 100.0, False),  # -29.9% does not
            (130.0, 100.0, True),  # symmetric: +30% melt-up fires
            (129.9, 100.0, False),
            (60.0, 100.0, True),
        ],
    )
    def test_price_move_fired(self, close_now: float, close_at_mint: float, expected: bool) -> None:
        assert _price_move_fired(close_now, close_at_mint) is expected

    @pytest.mark.parametrize(
        ("close_now", "close_at_mint", "bear", "bull", "expected"),
        [
            # Minted inside, now outside → fires (both directions).
            (125.0, 100.0, 90.0, 120.0, True),
            (85.0, 100.0, 90.0, 120.0, True),
            # Minted OUTSIDE = premise (15/60 full-pop class) — never fires.
            (125.0, 130.0, 90.0, 120.0, False),
            (85.0, 80.0, 90.0, 120.0, False),
            # Still inside → no fire; band boundaries are inside.
            (119.9, 100.0, 90.0, 120.0, False),
            (120.0, 100.0, 90.0, 120.0, False),
            # Band absent → not evaluated.
            (125.0, 100.0, None, 120.0, False),
            (125.0, 100.0, 90.0, None, False),
        ],
    )
    def test_band_exit_fired(
        self,
        close_now: float,
        close_at_mint: float,
        bear: float | None,
        bull: float | None,
        expected: bool,
    ) -> None:
        assert _band_exit_fired(close_now, close_at_mint, bear, bull) is expected

    @pytest.mark.parametrize(
        ("m7", "m30", "expected"),
        [
            # 3 important stories this week vs 1/23d baseline → storm.
            (3.0, 4.0, True),
            # Mass floor kills the tiny-baseline ratio explosion.
            (1.9, 2.0, False),
            # No baseline → not evaluated (261/345 names today).
            (3.0, 3.0, False),
            (0.0, 0.0, False),
            # Busy-but-steady name: ratio below 3x.
            (7.0, 30.0, False),
            # Exact ratio boundary fires: m7/7 == 3 * (m30-m7)/23.
            (21.0, 44.0, True),
        ],
    )
    def test_news_spike_fired(self, m7: float, m30: float, expected: bool) -> None:
        assert _news_spike_fired(m7, m30) is expected


class TestFindStaleInstrumentsV2Rules:
    """Rule 6-8 ordering through find_stale_instruments (#1988)."""

    def _rows(
        self,
        *,
        bear: float | None = None,
        bull: float | None = None,
        close_now: float | None = None,
        close_at_mint: float | None = None,
        close_age_days: int = 0,
        m7: float = 0,
        m30: float = 0,
        created_days_ago: int = 1,
        event_at: datetime | None = None,
        event_form: str | None = None,
        break_fired: bool = False,
    ) -> list[dict[str, object]]:
        return [
            _stale_row(
                latest_thesis_at=_NOW - timedelta(days=created_days_ago),
                latest_event_created_at=event_at,
                latest_event_filing_type=event_form,
                break_fired=break_fired,
                bear_value=bear,
                bull_value=bull,
                close_now=close_now,
                close_now_date=(_NOW - timedelta(days=close_age_days)).date() if close_now is not None else None,
                close_at_mint=close_at_mint,
                m7=m7,
                m30=m30,
            )
        ]

    def _run(self, rows: list[dict[str, object]]) -> list[StaleInstrument]:
        conn = _make_conn(stale_rows=rows)
        with patch("app.services.thesis._utcnow", return_value=_NOW):
            return find_stale_instruments(conn, tier=1)

    def test_price_move_fires_on_fresh_thesis(self) -> None:
        result = self._run(self._rows(close_now=65.0, close_at_mint=100.0))
        assert [r.reason for r in result] == ["price_move"]

    def test_stale_close_is_not_evaluated(self) -> None:
        # 40% move but the latest close is 12d old → no price trigger.
        result = self._run(self._rows(close_now=60.0, close_at_mint=100.0, close_age_days=12))
        assert result == []

    def test_band_exit_fires_when_move_below_threshold(self) -> None:
        result = self._run(self._rows(bear=90.0, bull=120.0, close_now=125.0, close_at_mint=100.0))
        assert [r.reason for r in result] == ["band_exit"]

    def test_minted_outside_band_is_premise(self) -> None:
        result = self._run(self._rows(bear=90.0, bull=120.0, close_now=125.0, close_at_mint=130.0))
        assert result == []

    def test_price_move_wins_over_band_exit(self) -> None:
        result = self._run(self._rows(bear=90.0, bull=120.0, close_now=140.0, close_at_mint=100.0))
        assert [r.reason for r in result] == ["price_move"]

    def test_news_spike_fires_without_prices(self) -> None:
        result = self._run(self._rows(m7=3.0, m30=4.0))
        assert [r.reason for r in result] == ["news_spike"]

    def test_break_fired_wins_over_price_move(self) -> None:
        result = self._run(self._rows(break_fired=True, close_now=60.0, close_at_mint=100.0))
        assert [r.reason for r in result] == ["break_fired"]

    def test_filing_event_wins_over_price_move(self) -> None:
        result = self._run(self._rows(event_at=_NOW, event_form="10-K", close_now=60.0, close_at_mint=100.0))
        assert [r.reason for r in result] == ["event_new_10k"]

    def test_price_move_wins_over_cadence(self) -> None:
        result = self._run(self._rows(created_days_ago=30, close_now=60.0, close_at_mint=100.0))
        assert [r.reason for r in result] == ["price_move"]


# ---------------------------------------------------------------------------
# Writer output validation
# ---------------------------------------------------------------------------


class TestValidateWriterOutput:
    def test_valid_passes(self) -> None:
        _validate_writer_output(_VALID_WRITER)  # should not raise

    # ------------------------------------------------------------------
    # #2235 — unfilled placeholders in memo_markdown
    # ------------------------------------------------------------------
    #
    # ⚠ The fixture above is the PASSING case and is stated as such. Its memo
    # contains "## AAPL" and a "### Valuation" heading — markdown syntax the
    # placeholder pattern must not mistake for a stand-in. A "neutral" memo
    # would not exercise that (test-quality.md).

    @pytest.mark.parametrize(
        "memo",
        [
            "[Company] operates in the [sector] with strong margins.",
            "## [Company Name]\n\nA durable compounder.",
            "Trading at [X] times forward earnings.",
            "Fair value is <multiple> times EPS.",
            "Compares favourably with <peer>.",
        ],
    )
    def test_placeholder_in_memo_raises(self, memo: str) -> None:
        """Every form here was observed in a STORED v5 memo, not invented.
        74 of 2,037 v5 memos carry one; the distinct set is
        [Company] / [Company Name] / [Company name] / [company] /
        [Instrument Name] / [Name] / [sector] / [base] / [bear] / [malformed].
        """
        bad = {**_VALID_WRITER, "memo_markdown": memo}
        with pytest.raises(ValueError, match="placeholder"):
            _validate_writer_output(bad)

    @pytest.mark.parametrize(
        "memo",
        [
            # Markdown link — the negative lookahead exists for exactly this.
            "See [the latest 10-K](https://sec.gov/x) for segment detail.",
            # Headings and emphasis are not stand-ins.
            "## AAPL\n\n### Valuation\n\nTrading below **fair value**.",
            # A bracketed footnote marker is a value, not a placeholder.
            "Gross margin 44.1% [1] versus 43.0% prior.",
            # Comparison operators must not read as angle-bracket stand-ins.
            "Revenue growth < 5% would break the thesis.",
        ],
    )
    def test_legitimate_brackets_do_not_raise(self, memo: str) -> None:
        """The false-positive guard. A gate that rejects correct memos rides
        retry-once and then FAILS the thesis, so its precision is the whole
        question — verified at zero false positives across all 2,525 stored
        memos before this landed."""
        ok = {**_VALID_WRITER, "memo_markdown": memo}
        _validate_writer_output(ok)  # should not raise

    def test_missing_field_raises(self) -> None:
        bad = {k: v for k, v in _VALID_WRITER.items() if k != "stance"}
        with pytest.raises(ValueError, match="missing fields"):
            _validate_writer_output(bad)

    def test_invalid_thesis_type_raises(self) -> None:
        bad = {**_VALID_WRITER, "thesis_type": "moonshot"}
        with pytest.raises(ValueError, match="invalid thesis_type"):
            _validate_writer_output(bad)

    def test_invalid_stance_raises(self) -> None:
        bad = {**_VALID_WRITER, "stance": "sell"}
        with pytest.raises(ValueError, match="invalid stance"):
            _validate_writer_output(bad)

    def test_confidence_out_of_range_raises(self) -> None:
        bad = {**_VALID_WRITER, "confidence_score": 1.5}
        with pytest.raises(ValueError, match="out of range"):
            _validate_writer_output(bad)

    def test_break_conditions_not_list_raises(self) -> None:
        bad = {**_VALID_WRITER, "break_conditions": "just a string"}
        with pytest.raises(ValueError, match="list"):
            _validate_writer_output(bad)

    def test_empty_memo_raises(self) -> None:
        bad = {**_VALID_WRITER, "memo_markdown": "   "}
        with pytest.raises(ValueError, match="non-empty"):
            _validate_writer_output(bad)

    @pytest.mark.parametrize("tt", ["compounder", "value", "turnaround", "speculative"])
    def test_all_valid_thesis_types_pass(self, tt: str) -> None:
        _validate_writer_output({**_VALID_WRITER, "thesis_type": tt})

    @pytest.mark.parametrize("st", ["buy", "hold", "watch", "avoid"])
    def test_all_valid_stances_pass(self, st: str) -> None:
        _validate_writer_output({**_VALID_WRITER, "stance": st})

    # --- valuation-band coherence (#2007) ---

    def test_bear_above_base_raises(self) -> None:
        bad = {**_VALID_WRITER, "bear_value": 210.0}  # > base 200
        with pytest.raises(ValueError, match="incoherent targets"):
            _validate_writer_output(bad)

    def test_base_above_bull_raises(self) -> None:
        bad = {**_VALID_WRITER, "base_value": 260.0}  # > bull 250
        with pytest.raises(ValueError, match="incoherent targets"):
            _validate_writer_output(bad)

    def test_bear_above_bull_with_null_base_raises(self) -> None:
        # base null breaks the transitive chain; the outer bear>bull bound catches it.
        bad = {**_VALID_WRITER, "base_value": None, "bear_value": 300.0}  # > bull 250
        with pytest.raises(ValueError, match="incoherent targets"):
            _validate_writer_output(bad)

    def test_inverted_buy_zone_raises(self) -> None:
        bad = {**_VALID_WRITER, "buy_zone_low": 180.0, "buy_zone_high": 160.0}
        with pytest.raises(ValueError, match="inverted buy zone"):
            _validate_writer_output(bad)

    def test_amsc_v1_incoherent_band_raises(self) -> None:
        # Live regression: bear=52w-low, bull=52w-high, base=book/share → base < bear.
        bad = {**_VALID_WRITER, "bear_value": 24.96, "base_value": 11.66, "bull_value": 69.98}
        with pytest.raises(ValueError, match="incoherent targets"):
            _validate_writer_output(bad)

    def test_equal_band_values_pass(self) -> None:
        # Degenerate but coherent: bear == base == bull is allowed (strict > only).
        _validate_writer_output({**_VALID_WRITER, "bear_value": 200.0, "base_value": 200.0, "bull_value": 200.0})

    # --- anchor-gated buy enforcement (#2010) ---

    def test_buy_with_anchor_requires_base(self) -> None:
        bad = {**_VALID_WRITER, "base_value": None, "bear_value": None, "bull_value": None}
        with pytest.raises(ValueError, match="buy stance requires"):
            _validate_writer_output(bad, require_buy_zone=True)

    def test_buy_with_anchor_requires_zone(self) -> None:
        bad = {**_VALID_WRITER, "buy_zone_high": None}
        with pytest.raises(ValueError, match="buy stance requires"):
            _validate_writer_output(bad, require_buy_zone=True)

    def test_buy_with_anchor_complete_passes(self) -> None:
        _validate_writer_output(_VALID_WRITER, require_buy_zone=True)

    def test_non_buy_with_anchor_null_targets_passes(self) -> None:
        # Only the buy stance is gated — watch/hold/avoid may abstain
        # (tier-3 justification is a prompt rule, not a schema rule).
        ok = {
            **_VALID_WRITER,
            "stance": "watch",
            "buy_zone_low": None,
            "buy_zone_high": None,
            "base_value": None,
            "bull_value": None,
            "bear_value": None,
        }
        _validate_writer_output(ok, require_buy_zone=True)

    def test_buy_without_anchor_null_zone_passes(self) -> None:
        # Anchor-less contexts keep the v4 rule: zones are meaningless
        # without a market price, so nulls remain valid.
        ok = {**_VALID_WRITER, "buy_zone_low": None, "buy_zone_high": None, "base_value": None}
        _validate_writer_output(ok, require_buy_zone=False)

    def test_nan_band_value_treated_as_missing(self) -> None:
        # NaN coerces to None (via _to_float), so it drops out of the ordering
        # comparison rather than silently passing an incoherent band.
        _validate_writer_output({**_VALID_WRITER, "bear_value": float("nan")})

    def test_all_null_band_passes(self) -> None:
        _validate_writer_output(
            {
                **_VALID_WRITER,
                "buy_zone_low": None,
                "buy_zone_high": None,
                "base_value": None,
                "bull_value": None,
                "bear_value": None,
            }
        )


# ---------------------------------------------------------------------------
# Critic output validation
# ---------------------------------------------------------------------------


class TestValidateCriticOutput:
    def test_valid_passes(self) -> None:
        _validate_critic_output(_VALID_CRITIC)  # should not raise

    def test_missing_field_raises(self) -> None:
        bad = {k: v for k, v in _VALID_CRITIC.items() if k != "verdict"}
        with pytest.raises(ValueError, match="missing fields"):
            _validate_critic_output(bad)

    def test_invalid_verdict_raises(self) -> None:
        bad = {**_VALID_CRITIC, "verdict": "No challenge"}
        with pytest.raises(ValueError, match="invalid verdict"):
            _validate_critic_output(bad)

    @pytest.mark.parametrize("v", ["Strong challenge", "Moderate challenge", "Weak challenge"])
    def test_all_valid_verdicts_pass(self, v: str) -> None:
        _validate_critic_output({**_VALID_CRITIC, "verdict": v})


# ---------------------------------------------------------------------------
# _call_writer / _call_critic with the fake LLM client
# ---------------------------------------------------------------------------


class TestCallWriter:
    def test_returns_parsed_dict_on_valid_response(self) -> None:
        client = _FakeLLMClient([_completion(_VALID_WRITER)])
        result, completion = _call_writer(client, context={})
        assert result["thesis_type"] == "compounder"
        assert result["stance"] == "buy"
        assert completion.model == "test-model-resolved"
        assert len(client.calls) == 1

    def test_raises_on_invalid_json_after_retry(self) -> None:
        # Retry-once (#1919): BOTH attempts must fail before the raise.
        client = _FakeLLMClient(
            [_completion("not json {", finish_reason="stop"), _completion("still not json {", finish_reason="stop")]
        )
        with pytest.raises(ValueError, match="unparseable JSON"):
            _call_writer(client, context={})
        assert len(client.calls) == 2

    def test_retry_recovers_from_first_bad_attempt(self) -> None:
        client = _FakeLLMClient([_completion("garbage"), _completion(_VALID_WRITER)])
        result, _ = _call_writer(client, context={})
        assert result["stance"] == "buy"
        assert len(client.calls) == 2

    def test_raises_on_schema_violation_after_retry(self) -> None:
        bad = {**_VALID_WRITER, "stance": "liquidate"}
        client = _FakeLLMClient([_completion(bad), _completion(bad)])
        with pytest.raises(ValueError, match="invalid stance"):
            _call_writer(client, context={})
        assert len(client.calls) == 2

    def test_error_carries_finish_reason(self) -> None:
        # A truncated response must be distinguishable from a malformed
        # one — the ValueError text carries finish_reason for
        # thesis_runs.error (#1919).
        client = _FakeLLMClient(
            [_completion('{"trunc', finish_reason="length"), _completion('{"trunc', finish_reason="length")]
        )
        with pytest.raises(ValueError, match="finish_reason=length"):
            _call_writer(client, context={})


class TestCallCritic:
    def test_returns_parsed_dict_on_valid_response(self) -> None:
        client = _FakeLLMClient([_completion(_VALID_CRITIC)])
        result = _call_critic(client, memo_markdown="## memo", context={})
        assert result["verdict"] == "Moderate challenge"
        assert "key_risks" in result
        # #1995: critic provenance stamped from the as-reported model.
        assert result["model"] == "test-model-resolved"

    def test_returns_empty_dict_on_json_error(self) -> None:
        client = _FakeLLMClient([_completion("not json {"), _completion("not json {")])
        result = _call_critic(client, memo_markdown="## memo", context={})
        assert result == {}
        assert len(client.calls) == 2  # retried once before giving up

    def test_retry_recovers_from_first_bad_attempt(self) -> None:
        client = _FakeLLMClient([_completion("garbage"), _completion(_VALID_CRITIC)])
        result = _call_critic(client, memo_markdown="## memo", context={})
        assert result["verdict"] == "Moderate challenge"

    def test_returns_empty_dict_on_schema_violation(self) -> None:
        bad = {**_VALID_CRITIC, "verdict": "Unknown"}
        client = _FakeLLMClient([_completion(bad), _completion(bad)])
        result = _call_critic(client, memo_markdown="## memo", context={})
        assert result == {}

    def test_returns_empty_dict_on_api_exception(self) -> None:
        client = _FakeLLMClient([RuntimeError("rate limit")])
        result = _call_critic(client, memo_markdown="## memo", context={})
        assert result == {}


# ---------------------------------------------------------------------------
# generate_thesis end-to-end (fully mocked)
# ---------------------------------------------------------------------------


def _make_two_call_client(writer_json: dict, critic_json: dict) -> _FakeLLMClient:
    """Build a fake client whose first call returns writer_json and second returns critic_json."""
    return _FakeLLMClient([_completion(writer_json), _completion(critic_json)])


def _pair(client: _FakeLLMClient, critic: _FakeLLMClient | None = None) -> LLMClientPair:
    """Wrap fakes as the (writer, critic) pair generate_thesis consumes (#1995).

    Default: the SAME scripted fake for both roles — writer pops the first
    completion, critic the second, preserving the pre-split sequencing."""
    return LLMClientPair(writer=client, critic=critic if critic is not None else client)


class TestAssembleContextEnrichment:
    """#1987 + #2009: the five new context keys must be present with honest defaults
    when the underlying surfaces are empty (the _make_conn mock returns no
    rows for price_daily / instrument_valuation / scores / fair_value_band_current).
    The populated paths are covered by the shaper table-tests above; the real
    queries are exercised on dev by the eval-harness fixture recapture (spec §Eval gate).
    """

    def test_empty_surfaces_yield_honest_absences(self) -> None:
        from app.services.thesis import _PROMPT_VERSION, _assemble_context
        from app.services.thesis_context_audit import hash_context, summarize_context

        context_connection = _make_conn()
        context = _assemble_context(context_connection, instrument_id=1)

        assert context["price_anchor"] is None
        assert context["ta_state"] is None
        assert context["valuation"] == {"available": False, "reason": "no_live_quote"}
        assert context["fair_value_band"] == {"available": False, "reason": "no_band"}
        assert context["market_evidence"] == {
            "as_of": None,
            "short_interest": {"status": "unavailable", "as_of": None},
            "insider_net_90d": {"status": "unavailable", "as_of": None, "window_days": 90},
            "peer_median_multiples": {"status": "unavailable", "as_of": None, "reason": "no_band"},
        }
        assert context["analytics_evidence"] is None
        assert any("from finra_short_interest_current" in sql for sql in context_connection.sql_log)
        assert any("from insider_transactions" in sql for sql in context_connection.sql_log)
        assert any("count(*) filter (where it.price is null)" in sql for sql in context_connection.sql_log)

        # #2017 final review (Important): this is the only place a REAL
        # _assemble_context output flows into hash_context/summarize_context.
        # Every other coverage either hashes a hand-built fixture
        # (test_thesis_context_audit.py) or a literal dict (the db-tier
        # persist test) — neither exercises the helpers against the true
        # shapes _assemble_context actually produces.
        digest = hash_context(context)
        assert len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)

        summary = summarize_context(context, _PROMPT_VERSION)
        assert summary["prompt_version"] == _PROMPT_VERSION
        blocks = summary["blocks"]
        assert isinstance(blocks, dict)
        for name in (
            "price_anchor",
            "ta_state",
            "valuation",
            "fair_value_band",
            "market_evidence",
            "analytics_evidence",
        ):
            entry = blocks[name]
            assert isinstance(entry, dict)
            assert entry["available"] is False

    def test_fundamentals_window_remains_settled_at_five_snapshots(self) -> None:
        assert _MAX_FUNDAMENTALS_SNAPSHOTS == 5


class TestGenerateThesis:
    """
    All tests in this class patch `_utcnow` to a fixed value so that
    `_assemble_context`'s news cutoff calculation is deterministic.
    Without this patch, tests that inject news rows with controlled
    timestamps would fail non-deterministically when wall-clock time
    diverges from _NOW.
    """

    def setup_method(self) -> None:
        self._utcnow_patcher = patch("app.services.thesis._utcnow", return_value=_NOW)
        self._utcnow_patcher.start()

    def teardown_method(self) -> None:
        self._utcnow_patcher.stop()

    def test_returns_thesis_result_with_correct_version(self) -> None:
        # INSERT RETURNING gives version=1
        conn = _make_conn(insert_returns_version=1)
        client = _make_two_call_client(_VALID_WRITER, _VALID_CRITIC)

        result = generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        assert isinstance(result, ThesisResult)
        assert result.thesis_version == 1
        assert result.thesis_type == "compounder"
        assert result.stance == "buy"
        assert result.confidence_score == 0.75
        assert result.critic_json is not None
        assert result.critic_json["verdict"] == "Moderate challenge"

    def test_second_generation_increments_version(self) -> None:
        # DB returns version=3 (meaning MAX was 2)
        conn = _make_conn(insert_returns_version=3)
        client = _make_two_call_client(_VALID_WRITER, _VALID_CRITIC)

        result = generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        assert result.thesis_version == 3

    def test_commits_read_tx_before_llm_calls(self) -> None:
        """Regression guard for #293: the implicit read tx opened by
        _assemble_context's SELECTs must be committed BEFORE the LLM
        writer/critic calls. Otherwise the connection sits
        'idle in transaction' for the duration of each LLM round-trip
        (minutes on a local 14B), violating the CLAUDE.md 'no HTTP
        inside DB tx' invariant."""
        conn = _make_conn(insert_returns_version=1)
        client = _make_two_call_client(_VALID_WRITER, _VALID_CRITIC)

        call_log: list[str] = []
        original_commit = conn.commit
        original_complete = client.complete

        def tracked_commit() -> None:
            call_log.append("commit")
            return original_commit()

        def tracked_complete(**kwargs: Any) -> LLMCompletion:
            call_log.append("llm")
            return original_complete(**kwargs)

        conn.commit = tracked_commit
        client.complete = tracked_complete  # type: ignore[method-assign]

        generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        # First event must be the commit. Every LLM call must come
        # after it — guards both writer AND critic, not just the first
        # LLM call. A pre-commit LLM call would land at call_log[0].
        assert "commit" in call_log, "expected conn.commit() to be called"
        assert "llm" in call_log, "expected client.complete to be called"
        assert call_log[0] == "commit", f"commit must be the first event; got order: {call_log}"
        # Guard every LLM call, not just the first — a regression
        # that inserted _call_critic before the commit would still
        # satisfy an index-based check on the writer call alone.
        last_llm_idx = max(i for i, v in enumerate(call_log) if v == "llm")
        assert last_llm_idx > call_log.index("commit"), f"every LLM call must follow the commit; got order: {call_log}"

    def test_critic_failure_does_not_block_insert(self) -> None:
        conn = _make_conn(insert_returns_version=1)
        # First call (writer) succeeds; second call (critic) raises
        client = _FakeLLMClient([_completion(_VALID_WRITER), RuntimeError("timeout")])

        result = generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        assert result.thesis_version == 1
        assert result.critic_json is None

    def test_split_models_route_writer_and_critic_separately(self) -> None:
        """#1995: each role's call goes to its OWN client, and the critic's
        as-reported model lands in critic_json while the writer's is what
        the thesis row records."""
        conn = _make_conn(insert_returns_version=1)
        writer = _FakeLLMClient([_completion(_VALID_WRITER)])
        critic = _FakeLLMClient(
            [
                LLMCompletion(
                    text=json.dumps(_VALID_CRITIC),
                    finish_reason="stop",
                    model="critic-model-resolved",
                )
            ]
        )

        result = generate_thesis(instrument_id=1, conn=conn, clients=_pair(writer, critic), trigger="manual")

        assert len(writer.calls) == 1
        assert len(critic.calls) == 1
        assert result.critic_json is not None
        assert result.critic_json["model"] == "critic-model-resolved"

    def test_last_reviewed_at_updated_on_success(self) -> None:
        conn = _make_conn(insert_returns_version=1)
        client = _make_two_call_client(_VALID_WRITER, _VALID_CRITIC)
        generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        update_calls = [s for s in conn.sql_log if s.startswith("update coverage")]
        assert len(update_calls) == 1
        assert "last_reviewed_at" in update_calls[0]

    def test_records_thesis_run_ok(self) -> None:
        """#1919: every successful generation inserts a 'running'
        thesis_runs row BEFORE the LLM calls and marks it ok inside the
        thesis-insert transaction."""
        conn = _make_conn(insert_returns_version=1)
        client = _make_two_call_client(_VALID_WRITER, _VALID_CRITIC)

        generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        run_inserts = [s for s in conn.sql_log if "insert into thesis_runs" in s]
        assert len(run_inserts) == 1
        ok_updates = [s for s in conn.sql_log if s.startswith("update thesis_runs") and "'ok'" in s]
        assert len(ok_updates) == 1
        # The run row must exist before the thesis row lands.
        assert conn.sql_log.index(run_inserts[0]) < conn.sql_log.index(
            next(s for s in conn.sql_log if "insert into theses" in s)
        )

    def test_db_failure_after_llm_records_failed_run(self) -> None:
        """Codex ckpt-2 HIGH: a failure inside the final write transaction
        (e.g. UniqueViolation from a racing generation) must mark the run
        row failed — never strand it at 'running' — and re-raise."""
        conn = _make_conn(insert_returns_version=1)
        original = conn.execute.side_effect

        def failing_side_effect(sql, params: dict | None = None):  # type: ignore[no-untyped-def]
            sql_str = sql if isinstance(sql, str) else str(sql)
            sql_strip = " ".join(sql_str.split()).lower()
            if "insert into theses (" in sql_strip:
                conn.sql_log.append(sql_strip)
                raise RuntimeError("duplicate key value violates unique constraint")
            return original(sql, params)

        conn.execute.side_effect = failing_side_effect
        client = _make_two_call_client(_VALID_WRITER, _VALID_CRITIC)

        with pytest.raises(RuntimeError, match="unique constraint"):
            generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        failed_updates = [s for s in conn.sql_log if s.startswith("update thesis_runs") and "'failed'" in s]
        assert len(failed_updates) == 1

    def test_writer_failure_records_failed_run_and_reraises(self) -> None:
        """#1919: a writer failure (after its retry) must mark the run
        row failed — with the error text — and re-raise."""
        conn = _make_conn(insert_returns_version=1)
        client = _FakeLLMClient([_completion("bad json {"), _completion("bad json {", finish_reason="length")])

        with pytest.raises(ValueError, match="unparseable JSON"):
            generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="scheduled")

        failed_updates = [s for s in conn.sql_log if s.startswith("update thesis_runs") and "'failed'" in s]
        assert len(failed_updates) == 1
        # No thesis row was inserted on the failure path.
        assert not [s for s in conn.sql_log if "insert into theses (" in s]

    def test_float_fields_consistent_between_db_and_result(self) -> None:
        """
        Verifies that _to_float is used consistently: the values inserted into
        the DB and the values in ThesisResult are derived from the same function.
        Catches any divergence if the two sites had different conversion logic.
        """
        conn = _make_conn(insert_returns_version=1)
        client = _make_two_call_client(_VALID_WRITER, _VALID_CRITIC)

        result = generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        assert result.buy_zone_low == _to_float(_VALID_WRITER["buy_zone_low"])
        assert result.buy_zone_high == _to_float(_VALID_WRITER["buy_zone_high"])
        assert result.base_value == _to_float(_VALID_WRITER["base_value"])
        assert result.bull_value == _to_float(_VALID_WRITER["bull_value"])
        assert result.bear_value == _to_float(_VALID_WRITER["bear_value"])

    def test_null_optional_fields_returned_as_none(self) -> None:
        writer_no_targets = {
            **_VALID_WRITER,
            "stance": "watch",
            "buy_zone_low": None,
            "buy_zone_high": None,
            "base_value": None,
            "bull_value": None,
            "bear_value": None,
        }
        conn = _make_conn(insert_returns_version=1)
        client = _make_two_call_client(writer_no_targets, _VALID_CRITIC)

        result = generate_thesis(instrument_id=1, conn=conn, clients=_pair(client), trigger="manual")

        assert result.buy_zone_low is None
        assert result.buy_zone_high is None
        assert result.base_value is None
        assert result.bull_value is None
        assert result.bear_value is None


# ---------------------------------------------------------------------------
# Risk-metrics context block (#1632) — pure row-shaping
# ---------------------------------------------------------------------------

# Column order mirrors the SELECT in _assemble_context (20 cols).
#   0 window_key, 1 as_of_date, 2 benchmark_symbol,
#   3 cagr, 4 excess_cagr_vs_spy, 5 vol_annualized, 6 beta, 7 beta_r2, 8 calmar,
#   9 max_drawdown, 10 current_drawdown, 11 var_5, 12 worst_day,
#   13 cagr_status, 14 excess_cagr_status, 15 vol_status, 16 beta_status,
#   17 drawdown_status, 18 distribution_status, 19 calmar_status


def _risk_row(
    window_key: str = "1y",
    as_of: date | None = date(2026, 6, 12),
    *,
    cagr: object = 0.46,
    beta: object = 0.81,
    max_dd: object = -0.14,
    var_5: object = -0.02,
    cagr_status: str | None = "ok",
    beta_status: str | None = "ok",
) -> tuple[object, ...]:
    return (
        window_key,
        as_of,
        "SPY",
        cagr,
        0.23,
        0.24,
        beta,
        0.19,
        3.36,
        max_dd,
        -0.075,
        var_5,
        -0.05,
        cagr_status,
        "ok",
        "ok",
        beta_status,
        "ok",
        "partial_window",
        "ok",
    )


def _windows(out: dict[str, object] | None) -> list[Any]:
    """Narrow the object-typed `windows` list for indexable test access."""
    assert out is not None
    windows = out["windows"]
    assert isinstance(windows, list)
    return windows


class TestShapeRiskMetrics:
    def test_no_rows_returns_none(self) -> None:
        # Never-computed instrument — None, not an empty block, no fabricated data.
        assert _shape_risk_metrics([], "risk_v1") is None

    def test_shapes_windows_with_version_and_per_window_as_of(self) -> None:
        out = _shape_risk_metrics(
            [_risk_row("1y", date(2026, 6, 12)), _risk_row("3y", date(2026, 6, 11))],
            "risk_v1",
        )
        assert out is not None
        assert out["metric_version"] == "risk_v1"
        assert "fractions" in str(out["basis_note"])
        windows = _windows(out)
        assert len(windows) == 2
        # as_of_date rides each window (no shared-date assumption).
        assert windows[0]["as_of_date"] == "2026-06-12"
        assert windows[1]["as_of_date"] == "2026-06-11"
        assert windows[0]["benchmark_symbol"] == "SPY"
        assert windows[0]["beta"] == pytest.approx(0.81)

    def test_signed_losses_preserved(self) -> None:
        out = _shape_risk_metrics([_risk_row(max_dd=-0.52, var_5=-0.07)], "risk_v1")
        w = _windows(out)[0]
        # Losses stay negative — never abs()'d or flipped.
        assert w["max_drawdown"] == pytest.approx(-0.52)
        assert w["var_5"] == pytest.approx(-0.07)

    def test_null_scalar_stays_none_not_zero(self) -> None:
        # Thin-history: cagr NULL + flagged status. NULL must NOT become 0.
        out = _shape_risk_metrics([_risk_row(cagr=None, cagr_status="partial_window")], "risk_v1")
        w = _windows(out)[0]
        assert w["cagr"] is None
        assert w["cagr_status"] == "partial_window"

    def test_flagged_status_passthrough(self) -> None:
        # benchmark_missing beta passes through verbatim (absent, not zero).
        out = _shape_risk_metrics([_risk_row(beta=None, beta_status="benchmark_missing")], "risk_v1")
        w = _windows(out)[0]
        assert w["beta"] is None
        assert w["beta_status"] == "benchmark_missing"

    def test_as_of_none_tolerated(self) -> None:
        out = _shape_risk_metrics([_risk_row(as_of=None)], "risk_v1")
        assert _windows(out)[0]["as_of_date"] is None


# ---------------------------------------------------------------------------
# #1987 context blocks — pure row-shaping
# (spec: docs/specs/thesis/2026-07-10-thesis-context-enrichment.md)
# ---------------------------------------------------------------------------

# Shared price_daily latest-row shape (13 cols) — see thesis.py column-order
# comment: 0 close, 1 price_date, 2-6 returns 1w/1m/3m/6m/1y, 7 sma_50,
# 8 sma_200, 9 rsi_14, 10 macd_histogram, 11 atr_14, 12 volatility_30d.


def _price_row(
    *,
    close: object = 24.5,
    price_date: object = date(2026, 7, 9),
    sma_50: object = 23.0,
    sma_200: object = 21.0,
) -> tuple[object, ...]:
    return (close, price_date, 0.01, 0.03, -0.05, 0.12, 0.40, sma_50, sma_200, 55.2, 0.4, 1.1, 0.02)


class TestShapePriceAnchor:
    def test_no_price_history_returns_none(self) -> None:
        # No rows → None — never a fabricated anchor.
        assert _shape_price_anchor(None, None, "USD") is None

    def test_shapes_anchor_with_52w_range(self) -> None:
        out = _shape_price_anchor(_price_row(), (30.0, 15.5, 251), "USD")
        assert out is not None
        assert out["close"] == pytest.approx(24.5)
        assert out["price_date"] == "2026-07-09"
        assert out["currency"] == "USD"
        assert out["high_52w"] == pytest.approx(30.0)
        assert out["low_52w"] == pytest.approx(15.5)
        assert out["window_days_52w"] == 251
        assert out["return_1y"] == pytest.approx(0.40)

    def test_thin_window_stays_honest(self) -> None:
        # 133-row history (WLYB class): range present, window size tells the
        # writer the range is partial — never padded to a full year.
        out = _shape_price_anchor(_price_row(), (12.0, 8.0, 133), "USD")
        assert out is not None
        assert out["window_days_52w"] == 133

    def test_missing_agg_row_keeps_nulls(self) -> None:
        out = _shape_price_anchor(_price_row(), None, "USD")
        assert out is not None
        assert out["high_52w"] is None
        assert out["low_52w"] is None
        assert out["window_days_52w"] == 0

    def test_null_returns_stay_none(self) -> None:
        row = (24.5, date(2026, 7, 9), None, None, None, None, None, None, None, None, None, None, None)
        out = _shape_price_anchor(row, (25.0, 20.0, 40), "GBP")
        assert out is not None
        assert out["return_1w"] is None
        assert out["return_1y"] is None


# instrument_valuation row shape (20 cols) — see thesis.py _VALUATION_FIELDS.


def _valuation_row(**overrides: object) -> tuple[object, ...]:
    base: list[object] = [
        212.4,  # current_price
        datetime(2026, 7, 9, 20, 0, tzinfo=UTC),  # price_as_of
        3.1e12,
        3.2e12,
        32.1,
        45.0,
        28.0,
        0.035,
        8.1,
        24.0,
        1.8,
        0.25,
        0.46,
        0.30,
        0.28,
        1.5,
        0.005,
        True,  # is_complete_ttm
        date(2026, 7, 9),  # session
        Decimal("211.9"),  # valuation_price
    ]
    row = dict(enumerate(base))
    for name, val in overrides.items():
        idx = {"current_price": 0, "pe_ratio": 4, "fcf_yield": 7, "market_cap_live": 2}[name]
        row[idx] = val
    return tuple(row[i] for i in range(len(_VALUATION_FIELDS)))


class TestShapeValuation:
    def test_absent_row_is_statused_not_errored(self) -> None:
        # Quotes-gated view (#1857 class): absence is structural.
        out = _shape_valuation(None)
        assert out == {"available": False, "reason": "no_live_quote"}

    def test_present_row_shapes_all_fields(self) -> None:
        out = _shape_valuation(_valuation_row())
        assert out["available"] is True
        assert out["current_price"] == pytest.approx(212.4)
        assert out["pe_ratio"] == pytest.approx(32.1)
        assert out["price_as_of"] == "2026-07-09T20:00:00+00:00"
        assert out["is_complete_ttm"] is True

    def test_session_and_valuation_price_reach_the_context(self) -> None:
        # #3850: the count-based multiples' price base reaches the writer, typed for JSON.
        assert _VALUATION_FIELDS[-2:] == ("session", "valuation_price")
        out = _shape_valuation(_valuation_row())
        assert out["session"] == "2026-07-09"
        assert isinstance(out["valuation_price"], float)
        assert out["valuation_price"] == pytest.approx(211.9)
        json.dumps(out)

    def test_dual_class_nulls_pass_through(self) -> None:
        # #1664 suppression: NULL shares-distorted columns stay None.
        out = _shape_valuation(_valuation_row(market_cap_live=None, fcf_yield=None))
        assert out["available"] is True
        assert out["market_cap_live"] is None
        assert out["fcf_yield"] is None


# analytics_json (iar_v1) fixture mirroring the persisted shape.


def _analytics() -> dict[str, Any]:
    return {
        "schema": "iar_v1",
        "piotroski": {
            "score": 6,
            "band": "neutral",
            "reason": None,
            "suppressed": False,
            "components_available": 9,
            "components": {"cfo_positive": True},
        },
        "altman_z": {"z": 7.28, "band": "safe", "reason": None, "suppressed": False},
        "positioning": {
            "insider_net_90d": {"signal": 0.4956, "net_shares": -3912.0, "asof": "2026-04-13"},
            "inst_13f_qoq": {"signal": 0.0, "delta_shares_pct": -0.9996, "asof": "2026-06-30"},
            "short_interest": {"signal": 0.7914, "short_pct": 0.1272, "falling": True},
        },
        "peer_grade": {
            "peer_key": "7",
            "peer_n": 312,
            "basis": "run_eligible_sector",
            "families": {"value": {"hybrid": 0.73, "absolute": 0.62, "percentile": 0.99}},
        },
    }


_SCORED_AT = datetime(2026, 7, 9, 3, 37, tzinfo=UTC)


class TestShapeAnalyticsEvidence:
    def test_null_analytics_is_absent_not_malformed(self) -> None:
        # scores row exists, analytics_json NULL → absent evidence.
        assert _shape_analytics_evidence(None, _SCORED_AT, "v1.3") is None

    def test_non_dict_analytics_is_malformed_not_absent(self) -> None:
        # Present-but-wrong-type ≠ absent (spec §Block C distinction).
        assert _shape_analytics_evidence(["not", "a", "dict"], _SCORED_AT, "v1.3") == {"reason": "malformed"}

    def test_compaction_drops_components_and_absolute(self) -> None:
        out = _shape_analytics_evidence(_analytics(), _SCORED_AT, "v1.3-balanced")
        assert out is not None
        assert out["as_of"] == "2026-07-09T03:37:00+00:00"
        assert out["model_version"] == "v1.3-balanced"
        piotroski = out["piotroski"]
        assert isinstance(piotroski, dict)
        assert piotroski["score"] == 6
        assert "components" not in piotroski
        peer = out["peer_grade"]
        assert isinstance(peer, dict)
        families = peer["families"]
        assert isinstance(families, dict)
        assert families["value"] == {"hybrid": 0.73, "percentile": 0.99}

    def test_undated_positioning_entry_kept(self) -> None:
        # 818/3,906 dev rows: non-null insider signal, no asof — forwarded.
        out = _shape_analytics_evidence(_analytics(), _SCORED_AT, "v1.3")
        assert out is not None
        positioning = out["positioning"]
        assert isinstance(positioning, dict)
        assert positioning["short_interest"]["signal"] == pytest.approx(0.7914)
        assert "asof" not in positioning["short_interest"]

    def test_out_of_range_signal_fails_closed(self) -> None:
        analytics = _analytics()
        analytics["positioning"]["insider_net_90d"]["signal"] = 1.2
        out = _shape_analytics_evidence(analytics, _SCORED_AT, "v1.3")
        assert out is not None
        positioning = out["positioning"]
        assert isinstance(positioning, dict)
        assert positioning["insider_net_90d"] == {"reason": "malformed"}
        # Sibling entries unaffected.
        assert positioning["inst_13f_qoq"]["signal"] == pytest.approx(0.0)

    def test_malformed_sub_block_fails_closed(self) -> None:
        analytics = _analytics()
        analytics["piotroski"] = "garbage"
        analytics["peer_grade"] = 42
        out = _shape_analytics_evidence(analytics, _SCORED_AT, "v1.3")
        assert out is not None
        assert out["piotroski"] == {"reason": "malformed"}
        assert out["peer_grade"] == {"reason": "malformed"}
        # Well-formed siblings still forwarded.
        altman = out["altman_z"]
        assert isinstance(altman, dict)
        assert altman["band"] == "safe"

    def test_scored_at_none_tolerated(self) -> None:
        out = _shape_analytics_evidence(_analytics(), None, "v1.3")
        assert out is not None
        assert out["as_of"] is None

    def test_unknown_schema_fails_closed(self) -> None:
        # A future iar_v2 must not be compacted under v1 assumptions.
        analytics = _analytics()
        analytics["schema"] = "iar_v2"
        out = _shape_analytics_evidence(analytics, _SCORED_AT, "v1.3")
        assert out == {"reason": "unsupported_schema", "schema": "iar_v2"}

    def test_bool_signal_fails_closed(self) -> None:
        # bool is an int subclass — {"signal": true} must be malformed, not 1.0.
        analytics = _analytics()
        analytics["positioning"]["short_interest"]["signal"] = True
        out = _shape_analytics_evidence(analytics, _SCORED_AT, "v1.3")
        assert out is not None
        positioning = out["positioning"]
        assert isinstance(positioning, dict)
        assert positioning["short_interest"] == {"reason": "malformed"}

    def test_non_dict_families_marks_peer_grade_malformed(self) -> None:
        # Corruption ≠ missing evidence: families must be a dict (empty OK).
        analytics = _analytics()
        analytics["peer_grade"]["families"] = "corrupt"
        out = _shape_analytics_evidence(analytics, _SCORED_AT, "v1.3")
        assert out is not None
        assert out["peer_grade"] == {"reason": "malformed"}

    def test_non_dict_family_entry_marked_malformed(self) -> None:
        analytics = _analytics()
        analytics["peer_grade"]["families"]["quality"] = 0.7
        out = _shape_analytics_evidence(analytics, _SCORED_AT, "v1.3")
        assert out is not None
        peer = out["peer_grade"]
        assert isinstance(peer, dict)
        families = peer["families"]
        assert isinstance(families, dict)
        assert families["quality"] == {"reason": "malformed"}
        assert families["value"] == {"hybrid": 0.73, "percentile": 0.99}

    def test_empty_families_dict_is_not_malformed(self) -> None:
        # absolute_only rows persisted outside a run cohort have families={}.
        analytics = _analytics()
        analytics["peer_grade"]["families"] = {}
        out = _shape_analytics_evidence(analytics, _SCORED_AT, "v1.3")
        assert out is not None
        peer = out["peer_grade"]
        assert isinstance(peer, dict)
        assert peer["families"] == {}


class TestShapeMarketEvidence:
    def test_statused_source_figures_and_peer_medians_reach_the_writer(self) -> None:
        out = _shape_market_evidence(
            short_interest=(Decimal("1250000"), Decimal("1300000"), Decimal("3.2"), Decimal("-3.8"), date(2026, 7, 15)),
            insider=(Decimal("8000"), Decimal("120000.50"), date(2026, 7, 14), 0),
            fair_value_band={
                "available": True,
                "as_of_date": "2026-07-15",
                "basis": {
                    "multiples": {
                        "pe": {"peer": {"p50": 18.5}},
                        "pb": {"peer": {"p50": 2.4}},
                    }
                },
            },
        )

        assert out["as_of"] == "2026-07-15"
        assert out["short_interest"] == {
            "status": "ok",
            "as_of": "2026-07-15",
            "shares": 1250000.0,
            "previous_shares": 1300000.0,
            "days_to_cover": 3.2,
            "change_percent": -3.8,
        }
        assert out["insider_net_90d"] == {
            "status": "ok",
            "as_of": "2026-07-14",
            "window_days": 90,
            "net_shares": 8000.0,
            "net_value": 120000.5,
            "rows_missing_price": 0,
        }
        assert out["peer_median_multiples"] == {
            "status": "ok",
            "as_of": "2026-07-15",
            "multiples": {"pe": 18.5, "pb": 2.4},
        }

    def test_unavailable_sources_remain_statused_not_zero_filled(self) -> None:
        out = _shape_market_evidence(None, None, {"available": False, "reason": "no_band"})

        assert out["as_of"] is None
        assert out["short_interest"] == {"status": "unavailable", "as_of": None}
        assert out["insider_net_90d"] == {"status": "unavailable", "as_of": None, "window_days": 90}
        assert out["peer_median_multiples"] == {"status": "unavailable", "as_of": None, "reason": "no_band"}

    def test_malformed_or_unstamped_values_are_not_usable_evidence(self) -> None:
        out = _shape_market_evidence(
            short_interest=("not-a-number", None, None, None, "2026-07-15"),
            insider=(None, None, date(2026, 7, 14), 0),
            fair_value_band={
                "available": True,
                "as_of_date": None,
                "basis": {"multiples": {"pe": {"peer": {"p50": 18.5}}}},
            },
        )

        short_interest = out["short_interest"]
        insider = out["insider_net_90d"]
        assert isinstance(short_interest, dict)
        assert isinstance(insider, dict)
        assert short_interest["status"] == "incomplete_snapshot"
        assert short_interest["as_of"] is None
        assert insider["status"] == "incomplete_trade_value"
        assert out["peer_median_multiples"] == {
            "status": "incomplete_snapshot",
            "as_of": None,
            "multiples": {"pe": 18.5},
        }

    def test_missing_trade_prices_make_insider_value_partial(self) -> None:
        out = _shape_market_evidence(
            short_interest=None,
            insider=(Decimal("8000"), Decimal("120000.50"), date(2026, 7, 14), 2),
            fair_value_band={"available": False, "reason": "no_band"},
        )

        assert out["insider_net_90d"] == {
            "status": "partial_trade_value",
            "as_of": "2026-07-14",
            "window_days": 90,
            "net_shares": 8000.0,
            "net_value": 120000.5,
            "rows_missing_price": 2,
        }

    def test_missing_trade_price_does_not_mask_missing_net_shares(self) -> None:
        out = _shape_market_evidence(
            short_interest=None,
            insider=(None, Decimal("120000.50"), date(2026, 7, 14), 2),
            fair_value_band={"available": False, "reason": "no_band"},
        )

        insider = out["insider_net_90d"]
        assert isinstance(insider, dict)
        assert insider["status"] == "incomplete_trade_value"

    def test_writer_may_cite_partial_insider_shares_not_value(self) -> None:
        assert "partial_trade_value" in _WRITER_SYSTEM
        assert "net_shares can be cited" in _WRITER_SYSTEM
        assert "net_value cannot" in _WRITER_SYSTEM


class TestShapeTaState:
    def test_no_price_history_returns_none(self) -> None:
        assert _shape_ta_state(None) is None

    def test_golden_regime_and_price_above(self) -> None:
        out = _shape_ta_state(_price_row(close=24.5, sma_50=23.0, sma_200=21.0))
        assert out is not None
        assert out["sma_50_200_regime"] == "golden"
        assert out["price_vs_sma200"] == "above"
        assert out["rsi_14"] == pytest.approx(55.2)

    def test_death_regime_and_price_below(self) -> None:
        out = _shape_ta_state(_price_row(close=18.0, sma_50=20.0, sma_200=22.0))
        assert out is not None
        assert out["sma_50_200_regime"] == "death"
        assert out["price_vs_sma200"] == "below"

    def test_equal_smas_yield_none_not_a_third_regime(self) -> None:
        # Internal compute_indicators emits "none" here; the context contract
        # is golden/death/null only (spec §Block D).
        out = _shape_ta_state(_price_row(sma_50=21.0, sma_200=21.0))
        assert out is not None
        assert out["sma_50_200_regime"] is None

    def test_missing_smas_yield_none_signals(self) -> None:
        # <200d history: sma_200 NULL → both derived signals absent.
        out = _shape_ta_state(_price_row(sma_50=None, sma_200=None))
        assert out is not None
        assert out["sma_50_200_regime"] is None
        assert out["price_vs_sma200"] is None
        assert out["sma_50"] is None


class TestNewsSpikeRatioGuard:
    """PR #2082 review — a spike fully concentrated in the 7d window
    (m30 == m7 → baseline 0) must not fire and must not divide."""

    def test_concentrated_spike_no_baseline_returns_none(self) -> None:
        from app.services.thesis import _news_spike_ratio

        assert _news_spike_ratio(10.0, 10.0) is None
        assert _news_spike_ratio(10.0, 9.0) is None  # negative baseline

    def test_fired_ratio_matches_detail_math(self) -> None:
        from app.services.thesis import _news_spike_ratio

        # m7=7, m30=30 → baseline 1/day, 7d rate 1/day → ratio 1 < 3 → None
        assert _news_spike_ratio(7.0, 30.0) is None
        # m7=7, m30=8.5 (baseline ≈0.065) → ratio ≈15.3 over floor → fires
        ratio = _news_spike_ratio(7.0, 8.5)
        assert ratio is not None and ratio == pytest.approx(15.33, abs=0.01)


class TestPriceMovePctGuard:
    """PR #2082 review round-2 — same single-source shape as news_spike."""

    def test_nonpositive_mint_close_returns_none(self) -> None:
        from app.services.thesis import _price_move_pct

        assert _price_move_pct(50.0, 0.0) is None
        assert _price_move_pct(50.0, -1.0) is None

    def test_fired_pct_matches_detail_math(self) -> None:
        from app.services.thesis import _price_move_pct

        assert _price_move_pct(65.0, 100.0) == pytest.approx(-0.35)
        assert _price_move_pct(105.0, 100.0) is None  # +5% under threshold


class TestSubjectIdentityGate:
    """#2431 — the memo must name the company it is about.

    ⚠ The bug this closes is not cosmetic. The writer produced memos titled
    "Microsoft Corporation (MSFT)" and "Apple Inc. (AAPL)" on an OTEX row while
    rendering OTEX's own figures, and the stored valuation band was anchored to
    the confabulated company's price — `portfolio.py` reads `base_value` as an
    exit trigger, so the row is not inert.

    ⚠⚠ The system prompt ALREADY forbids this in capitals and the writer prompt
    names the subject on its first line. Compliance on prompt v6 was 0 of 127.
    These tests exist because an instruction the model ignores is not a control.
    """

    SUBJECT = {"symbol": "OTEX", "company_name": "Open Text Corp"}

    @pytest.mark.parametrize(
        ("memo", "why"),
        [
            ("OTEX trades at 9x trailing earnings.", "the symbol, on a word boundary"),
            ("Open Text Corp is a compounder.", "the full name as stored"),
            ("OpenText Corporation delivers strong FCF.", "the company's own one-word spelling"),
            ("open text corp — cash generative", "case-insensitive"),
            ("A long memo. Later on, OTEX looks cheap.", "not required to be in the first sentence"),
        ],
    )
    def test_a_memo_naming_its_subject_passes(self, memo: str, why: str) -> None:
        assert _memo_names_subject(memo, self.SUBJECT), why

    @pytest.mark.parametrize(
        ("memo", "why"),
        [
            ("### **Apple Inc. (AAPL)** Apple demonstrates strong fundamentals.", "a different real company"),
            ("Investment Memo: Microsoft Corporation (MSFT)", "the observed OTEX failure verbatim"),
            ("### **Company Analysis: XYZ Corp (NYSE: XYZ)**", "a template placeholder as the subject"),
            ("The subject is a turnaround candidate trading below book.", "never names anyone at all"),
        ],
    )
    def test_a_memo_that_never_names_its_subject_is_refused(self, memo: str, why: str) -> None:
        assert not _memo_names_subject(memo, self.SUBJECT), why

    def test_a_common_word_symbol_does_not_match_ordinary_prose(self) -> None:
        """⚠⚠ Codex checkpoint 2. 2,186 of 12,696 symbols are <= 3 characters
        and many are ordinary words. A bare case-insensitive match would let an
        Apple memo satisfy an ON Semiconductor row on the word "on"."""
        subject = {"symbol": "ON", "company_name": "ON Semiconductor Corp"}
        assert not _memo_names_subject("Apple is executing on AI across the estate.", subject)

    def test_a_short_symbol_still_matches_where_a_TICKER_appears(self) -> None:
        subject = {"symbol": "ON", "company_name": "ON Semiconductor Corp"}
        assert _memo_names_subject("The subject (ON) trades at 12x.", subject)
        assert _memo_names_subject("NASDAQ: ON is cyclical.", subject)

    def test_a_shared_leading_token_does_not_carry_the_match(self) -> None:
        """⚠⚠ Codex checkpoint 2, and the reason the fallback is a PREFIX of the
        name rather than its leading token: 3,360 companies (26.5%) share a
        >= 5-character lead with a different issuer. "Apple Hospitality REIT"
        must not accept a memo about Apple Inc."""
        subject = {"symbol": "APLE", "company_name": "Apple Hospitality REIT Inc"}
        assert not _memo_names_subject("### **Apple Inc. (AAPL)** Apple demonstrates strong fundamentals.", subject)
        assert _memo_names_subject("Apple Hospitality REIT owns select-service hotels.", subject)

    def test_naming_a_peer_alongside_the_subject_is_fine(self) -> None:
        """⚠ PRESENCE, not exclusivity — the system prompt explicitly allows
        "versus <peer>" comparisons, so a gate demanding the subject be the only
        company named would reject correct memos."""
        assert _memo_names_subject("OTEX trades at a discount versus Microsoft and Adobe.", self.SUBJECT)

    def test_a_generic_leading_token_does_not_carry_the_match_alone(self) -> None:
        """⚠ The >= 5 bound on the leading token, which is measured and not
        chosen: "Open" is the lead of "Open Text Corp" and is far too generic —
        a memo about anything can say "open". The six-character prefix
        ("opente") is what identifies this subject."""
        assert not _memo_names_subject("The company has an open architecture and open standards.", self.SUBJECT)

    def test_a_short_leading_token_still_matches_via_the_full_name(self) -> None:
        assert _memo_names_subject("Open Text's renewals are sticky.", self.SUBJECT)

    @pytest.mark.parametrize(
        ("company", "memo"),
        [
            ("Axalta Coating Systems Ltd", "Axalta exhibits robust fundamentals."),
            ("Costco Wholesale Corp", "Costco maintains strong fundamentals."),
        ],
    )
    def test_the_short_form_of_a_long_name_passes(self, company: str, memo: str) -> None:
        """⚠ These two are not hypotheticals — they were the ONLY false
        positives across 487 known-good v1-v4 memos before the leading-token
        clause, and they are why it exists."""
        assert _memo_names_subject(memo, {"symbol": "ZZZZ", "company_name": company})

    @pytest.mark.parametrize(
        ("memo", "subject", "expected", "why"),
        [
            (
                "BP reported strong earnings.",
                {"symbol": "BP", "company_name": "BP plc"},
                True,
                "a 2-char symbol whose name is also short must still work in plain prose",
            ),
            ("MMM raised guidance.", {"symbol": "MMM", "company_name": "3M"}, True, "3M"),
            ("Gap Inc. comped positive.", {"symbol": "GAP", "company_name": "Gap, Inc."}, True, "Gap by name"),
            (
                "Apple saw the valuation gap widen.",
                {"symbol": "GAP", "company_name": "Gap, Inc."},
                False,
                "the English word 'gap' is not the company Gap -- this is why the short-name match is case-SENSITIVE",
            ),
            (
                "Tesco grew market share.",
                {"symbol": "TSCO", "company_name": "Tesco"},
                True,
                "'Tesco' must not be mangled to 'tes' by treating 'co' as a suffix",
            ),
            ("Citigroup trades below book.", {"symbol": "C", "company_name": "Citigroup"}, True, "not 'citi'"),
        ],
    )
    def test_short_names_and_token_suffixes(self, memo: str, subject: dict[str, str], expected: bool, why: str) -> None:
        """⚠⚠ Review round on #2434, and both findings were FALSE POSITIVES —
        the direction that matters for a narrowing gate. Measured on the real
        universe before fixing: substring suffix-stripping mangles **1,820 of
        12,696** names, and **97** instruments have both a short symbol and a
        name too short to carry the check (3M, Gap, NOV, AES, FMC)."""
        assert _memo_names_subject(memo, subject) is expected, why

    def test_the_validator_refuses_the_whole_output(self) -> None:
        """End-to-end through the real validator, not just the predicate."""
        bad = dict(_VALID_WRITER)
        bad["memo_markdown"] = "### Investment Memo: Microsoft Corporation (MSFT)"
        with pytest.raises(ValueError, match="never names its subject"):
            _validate_writer_output(bad, subject=self.SUBJECT)

    def test_no_subject_supplied_does_not_gate(self) -> None:
        """⚠ Fails OPEN on a missing subject deliberately: the check is about a
        memo against ITS context, and with no context there is nothing to
        contradict. The schema gates still apply."""
        _validate_writer_output(dict(_VALID_WRITER), subject=None)
