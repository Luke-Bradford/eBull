from __future__ import annotations

from datetime import date, datetime
from typing import cast

import psycopg

from app.api.macro_regime import get_current_macro_regime


def test_current_macro_regime_endpoint_returns_an_explicit_unavailable_payload(monkeypatch) -> None:
    monkeypatch.setattr("app.api.macro_regime.read_current_macro_regime", lambda _conn: None)

    response = get_current_macro_regime(cast(psycopg.Connection[object], object()))

    assert response.available is False


def test_current_macro_regime_endpoint_returns_a_typed_auditable_payload(monkeypatch) -> None:
    recorded_at = datetime(2026, 12, 6, 12, 0)
    monkeypatch.setattr(
        "app.api.macro_regime.read_current_macro_regime",
        lambda _conn: {
            "as_of_date": date(2026, 12, 1),
            "regime": "expansion",
            "rule_set_version": "oecd-business-cycle-clock-v1",
            "source_snapshot_ids": {"fred_pmi": 42},
            "created_at": recorded_at,
        },
    )

    response = get_current_macro_regime(cast(psycopg.Connection[object], object()))

    assert response.available is True
    assert response.as_of_date == date(2026, 12, 1)
    assert response.source_snapshot_ids == {"fred_pmi": 42}
    assert response.created_at == recorded_at
