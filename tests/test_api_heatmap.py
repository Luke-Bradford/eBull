"""GET /rankings/heatmap (#1912): wiring, validation and response shape."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.db import get_conn
from app.main import app
from app.services.universe_heatmap import HeatmapResult, HeatmapRow

_NOW = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)


@pytest.fixture
def client() -> Iterator[TestClient]:
    def _dep() -> Iterator[MagicMock]:
        yield MagicMock()

    app.dependency_overrides[get_conn] = _dep
    yield TestClient(app)
    app.dependency_overrides.pop(get_conn, None)


def _result() -> HeatmapResult:
    rows = [
        HeatmapRow(1, "AAPL", "Apple Inc", "Technology", 3.0e12, 0.012, "close", 190.5, "USD", 0.8, 0.9),
        HeatmapRow(2, "NODATA", "No Data Co", None, None, None, None, None, None, None, None),
    ]
    return HeatmapResult(rows=rows, total_in_scope=7, omitted_count=5, without_market_cap=1, scored_at=_NOW)


def test_heatmap_returns_rows_and_envelope(client: TestClient) -> None:
    with patch("app.api.scores.load_heatmap", return_value=_result()) as load:
        resp = client.get("/rankings/heatmap?scope=top_score&top_n=20&limit=50")
    assert resp.status_code == 200
    body = resp.json()
    assert load.call_args.kwargs["scope"] == "top_score"
    assert load.call_args.kwargs["top_n"] == 20
    assert load.call_args.kwargs["limit"] == 50
    assert body["scope"] == "top_score"
    assert body["total_in_scope"] == 7
    assert body["omitted_count"] == 5
    assert body["without_market_cap"] == 1
    assert body["items"][0]["symbol"] == "AAPL"
    assert body["items"][0]["pct_change"] == 0.012
    # A row with no data is still returned, with nulls for the grey cell.
    assert body["items"][1]["pct_change"] is None
    assert body["items"][1]["market_cap"] is None


def test_heatmap_defaults_to_universe(client: TestClient) -> None:
    with patch("app.api.scores.load_heatmap", return_value=_result()) as load:
        assert client.get("/rankings/heatmap").status_code == 200
    assert load.call_args.kwargs["scope"] == "universe"
    assert load.call_args.kwargs["operator_id"] is None


@pytest.mark.parametrize("query", ["scope=everything", "limit=0", "limit=99999", "top_n=0"])
def test_heatmap_rejects_bad_params(client: TestClient, query: str) -> None:
    assert client.get(f"/rankings/heatmap?{query}").status_code == 422
