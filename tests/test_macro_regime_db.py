from __future__ import annotations

from datetime import date
from typing import Any

import psycopg
import pytest

from app.services import macro_regime
from app.services.macro_regime import DerivedMacroRegime, MacroRegime, record_current_macro_regime


def _seed_snapshot(conn: psycopg.Connection[Any], *, dataset_key: str, series_key: str) -> int:
    row = conn.execute(
        """INSERT INTO reference_data_snapshots
            (source, dataset_key, source_url, response_sha256, payload, parser_version,
             parse_status, parsed_at, row_count, missing_count, first_observation, last_observation)
            VALUES ('fred', %s, %s, repeat('0', 64), decode('01', 'hex'), 'macro-regime-test-v1',
                    'accepted', now(), 1, 0, DATE '2026-04-01', DATE '2026-04-01')
            RETURNING snapshot_id""",
        (dataset_key, f"https://example.test/{dataset_key}.csv"),
    ).fetchone()
    assert row is not None
    snapshot_id = int(row[0])
    conn.execute(
        """INSERT INTO reference_data_observations
            (snapshot_id, series_key, observation_date, value, unit)
            VALUES (%s, %s, DATE '2026-04-01', 1, 'index')""",
        (snapshot_id, series_key),
    )
    return snapshot_id


def test_record_current_macro_regime_uses_the_backfill_fingerprint_and_is_idempotent(
    ebull_test_conn: psycopg.Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The SQL backfill and live writer share a canonical JSONB fingerprint."""
    snapshot_ids = {
        dataset_key: _seed_snapshot(ebull_test_conn, dataset_key=dataset_key, series_key=series_key)
        for dataset_key, series_key in macro_regime.MACRO_REGIME_REQUIRED_DATASETS.items()
    }
    monkeypatch.setattr(
        macro_regime,
        "derive_macro_regime",
        lambda _observations: DerivedMacroRegime(date(2026, 4, 1), MacroRegime.EXPANSION),
    )
    try:
        assert record_current_macro_regime(ebull_test_conn, snapshot_ids=snapshot_ids) is MacroRegime.EXPANSION
        assert record_current_macro_regime(ebull_test_conn, snapshot_ids=snapshot_ids) is MacroRegime.EXPANSION

        rows = ebull_test_conn.execute(
            """SELECT source_snapshot_fingerprint, md5(source_snapshot_ids::text)
                FROM macro_regime_daily
                WHERE as_of_date = DATE '2026-04-01' AND rule_set_version = %s""",
            (macro_regime.RULE_SET_VERSION,),
        ).fetchall()
        assert len(rows) == 1
        assert rows[0][0] == rows[0][1]
    finally:
        ebull_test_conn.execute(
            "DELETE FROM macro_regime_daily WHERE as_of_date = DATE '2026-04-01' AND rule_set_version = %s",
            (macro_regime.RULE_SET_VERSION,),
        )
        ebull_test_conn.execute(
            "DELETE FROM reference_data_observations WHERE snapshot_id = ANY(%s)",
            (list(snapshot_ids.values()),),
        )
        ebull_test_conn.execute(
            "DELETE FROM reference_data_snapshots WHERE snapshot_id = ANY(%s)", (list(snapshot_ids.values()),)
        )
        ebull_test_conn.commit()
