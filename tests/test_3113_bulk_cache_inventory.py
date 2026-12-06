"""#3113 — dry-run inventory of the SEC bulk cache.

The inventory decides what *would* be reclaimable and why; it never deletes.
Consumption is proved by a committed consumer record newer than the bytes on
disk, never inferred from file age.
"""

from __future__ import annotations

import hashlib
import os
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

from app.services.sec_bulk_cache_inventory import (
    ConsumptionProof,
    Disposition,
    FileKind,
    InventoryPlan,
    classify_cache,
    decide_backfill,
    declared_consumers,
    load_bootstrap_activity,
    load_consumption_proof,
    refresh_family,
)
from app.services.sec_bulk_download import _local_digest_certifies as local_digest_certifies
from app.services.sec_bulk_download import purge_archive_artifacts

NOW = datetime(2026, 9, 16, 12, 0, tzinfo=UTC)


def _seed(bulk: Path, name: str, size: int = 100, *, sidecars: bool = True, age_s: int = 86_400 * 3) -> Path:
    zip_path = bulk / name
    payload = b"z" * size
    zip_path.write_bytes(payload)
    if sidecars:
        (bulk / f"{name}.sha256").write_text(hashlib.sha256(payload).hexdigest())
        (bulk / f"{name}.etag").write_text('"abc"')
    _age(zip_path, age_s)
    return zip_path


def _age(path: Path, age_s: int) -> None:
    ts = (NOW - timedelta(seconds=age_s)).timestamp()
    os.utime(path, (ts, ts))


def _proof(name: str, *, done_age_s: int = 3600) -> ConsumptionProof:
    stages = {stage: NOW - timedelta(seconds=done_age_s) for stage in declared_consumers(name)}
    return ConsumptionProof(archive_name=name, committed_at=stages)


def _entry(plan: InventoryPlan, name: str):
    return next(e for e in plan.entries if e.name == name)


def test_consumed_archive_and_its_sidecars_are_reclaimable(tmp_path: Path) -> None:
    _seed(tmp_path, "insider_2025q1.zip", 500)
    plan = classify_cache(tmp_path, consumed={"insider_2025q1.zip": _proof("insider_2025q1.zip")}, now=NOW)
    assert _entry(plan, "insider_2025q1.zip").disposition is Disposition.RECLAIMABLE
    assert _entry(plan, "insider_2025q1.zip.sha256").disposition is Disposition.RECLAIMABLE
    assert plan.reclaimable_bytes == plan.total_bytes


def test_unconsumed_archive_is_retained_never_inferred_from_age(tmp_path: Path) -> None:
    _seed(tmp_path, "insider_2025q1.zip", 500, age_s=86_400 * 400)
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    entry = _entry(plan, "insider_2025q1.zip")
    assert entry.disposition is Disposition.RETAINED
    assert "sec_insider_ingest_from_dataset" in entry.reason and entry.reason.startswith("unconsumed")
    assert plan.reclaimable_bytes == 0


def test_consumption_older_than_the_bytes_on_disk_does_not_count(tmp_path: Path) -> None:
    # A refresh landed a newer version after the last ingest: the on-disk
    # version has never been consumed.
    _seed(tmp_path, "companyfacts.zip", 500, age_s=60)
    plan = classify_cache(tmp_path, consumed={"companyfacts.zip": _proof("companyfacts.zip", done_age_s=7200)}, now=NOW)
    entry = _entry(plan, "companyfacts.zip")
    assert entry.disposition is Disposition.RETAINED
    assert "newer than the last committed consumer" in entry.reason


def test_every_declared_consumer_must_have_committed(tmp_path: Path) -> None:
    _seed(tmp_path, "fsds_2025q4.zip", 500)
    assert declared_consumers("fsds_2025q4.zip") == ("sec_fsds_class_shares_ingest", "sec_fsds_dimensional_ingest")
    partial = ConsumptionProof(
        archive_name="fsds_2025q4.zip",
        committed_at={"sec_fsds_class_shares_ingest": NOW - timedelta(hours=1)},
    )
    plan = classify_cache(tmp_path, consumed={"fsds_2025q4.zip": partial}, now=NOW)
    entry = _entry(plan, "fsds_2025q4.zip")
    assert entry.disposition is Disposition.RETAINED
    assert "sec_fsds_dimensional_ingest" in entry.reason


def test_submissions_zip_with_an_unrecorded_consumer_is_never_proved(tmp_path: Path) -> None:
    # The S16 drain reads submissions.zip but writes no consumer record, so the
    # archive can never be proved consumed until it does.
    _seed(tmp_path, "submissions.zip", 500)
    only_ingest = ConsumptionProof(
        archive_name="submissions.zip",
        committed_at={"sec_submissions_ingest": NOW - timedelta(hours=1)},
    )
    plan = classify_cache(tmp_path, consumed={"submissions.zip": only_ingest}, now=NOW)
    assert _entry(plan, "submissions.zip").disposition is Disposition.RETAINED


def test_failed_scope_and_active_bootstrap_are_excluded_even_when_consumed(tmp_path: Path) -> None:
    _seed(tmp_path, "nport_2025q1.zip", 500)
    proof = {"nport_2025q1.zip": _proof("nport_2025q1.zip")}
    failed = classify_cache(tmp_path, consumed=proof, failed={"nport_2025q1.zip"}, now=NOW)
    assert "failed" in _entry(failed, "nport_2025q1.zip").reason
    assert failed.reclaimable_bytes == 0
    active = classify_cache(tmp_path, consumed=proof, bootstrap_running=True, now=NOW)
    assert "bootstrap in flight" in _entry(active, "nport_2025q1.zip").reason
    assert active.reclaimable_bytes == 0


def test_orphan_sidecars_and_stale_partials_are_reclaimable_with_reasons(tmp_path: Path) -> None:
    (tmp_path / "insider_2024q1.zip.sha256").write_text("deadbeef")
    (tmp_path / "insider_2024q1.zip.etag.tmp.123").write_text("x")
    partial = tmp_path / "nport_2025q2.zip.partial"
    partial.write_bytes(b"p" * 300)
    _age(partial, 86_400)
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    sha = _entry(plan, "insider_2024q1.zip.sha256")
    assert sha.kind is FileKind.SHA_SIDECAR
    assert sha.disposition is Disposition.RECLAIMABLE
    assert "orphan" in sha.reason
    assert _entry(plan, "insider_2024q1.zip.etag.tmp.123").disposition is Disposition.RECLAIMABLE
    stale = _entry(plan, "nport_2025q2.zip.partial")
    assert stale.kind is FileKind.PARTIAL
    assert stale.disposition is Disposition.RECLAIMABLE


def test_fresh_partial_is_an_active_download_and_is_kept(tmp_path: Path) -> None:
    partial = tmp_path / "nport_2025q2.zip.partial"
    partial.write_bytes(b"p" * 300)
    _age(partial, 30)
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    assert _entry(plan, "nport_2025q2.zip.partial").disposition is Disposition.RETAINED


def test_sidecar_beside_a_live_partial_is_not_an_orphan(tmp_path: Path) -> None:
    (tmp_path / "companyfacts.zip.etag").write_text('"old"')
    partial = tmp_path / "companyfacts.zip.partial"
    partial.write_bytes(b"p")
    _age(partial, 30)
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    assert _entry(plan, "companyfacts.zip.etag").disposition is Disposition.RETAINED


def test_run_manifest_and_unknown_files_are_never_reclaimable(tmp_path: Path) -> None:
    (tmp_path / ".run_manifest.json").write_text("{}")
    (tmp_path / "notes.txt").write_text("hi")
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    assert plan.reclaimable_bytes == 0
    assert _entry(plan, ".run_manifest.json").kind is FileKind.MANIFEST


def test_dry_run_never_modifies_the_directory(tmp_path: Path) -> None:
    _seed(tmp_path, "insider_2025q1.zip", 500)
    (tmp_path / "x.zip.sha256").write_text("o")
    before = sorted((p.name, p.stat().st_size, p.stat().st_mtime_ns) for p in tmp_path.iterdir())
    classify_cache(tmp_path, consumed={"insider_2025q1.zip": _proof("insider_2025q1.zip")}, now=NOW)
    after = sorted((p.name, p.stat().st_size, p.stat().st_mtime_ns) for p in tmp_path.iterdir())
    assert before == after


def test_reclaimable_archive_covered_by_a_scheduled_refresh_is_flagged_as_recreated(tmp_path: Path) -> None:
    # The refresh job HEADs SEC and fetches when no local copy exists, so
    # evicting a refreshed archive without changing the refresh just re-downloads it.
    _seed(tmp_path, "companyfacts.zip", 500)
    plan = classify_cache(tmp_path, consumed={"companyfacts.zip": _proof("companyfacts.zip")}, now=NOW)
    entry = _entry(plan, "companyfacts.zip")
    assert entry.disposition is Disposition.RECLAIMABLE
    assert entry.recreated_by == "sec_companyfacts_bulk_refresh"
    assert plan.recreated_bytes == 500
    assert refresh_family("insider_2025q1.zip") == "sec_quarterly_datasets_bulk_refresh"
    assert refresh_family("fsnds_2025_07_notes.zip") == "sec_quarterly_datasets_bulk_refresh"


def test_evict_and_restore_round_trip_against_a_temporary_copy(tmp_path: Path) -> None:
    bulk = tmp_path / "bulk"
    cold = tmp_path / "cold"
    bulk.mkdir()
    cold.mkdir()
    archive = _seed(bulk, "insider_2025q1.zip", 4096)
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    shutil.copy2(archive, cold / archive.name)

    plan = classify_cache(bulk, consumed={archive.name: _proof(archive.name)}, now=NOW)
    for entry in plan.entries:
        assert entry.disposition is Disposition.RECLAIMABLE
    purge_archive_artifacts(bulk, archive.name)
    assert not archive.exists()

    # Restore: bytes come back identical, and the identity check that gates
    # reuse only certifies once the sidecar is rewritten from the restored bytes.
    shutil.copy2(cold / archive.name, archive)
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == digest
    assert local_digest_certifies(archive) is False
    (bulk / f"{archive.name}.sha256").write_text(digest)
    assert local_digest_certifies(archive) is True


def test_backfill_is_deferred_when_headroom_is_short(tmp_path: Path) -> None:
    _seed(tmp_path, "nport_2025q1.zip", 1000)
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    gib = 1024**3
    ok = decide_backfill(
        plan, request_bytes=2 * gib, budget_bytes=20 * gib, free_bytes=100 * gib, reserve_bytes=2 * gib
    )
    assert ok.allowed is True
    over_budget = decide_backfill(
        plan, request_bytes=30 * gib, budget_bytes=20 * gib, free_bytes=100 * gib, reserve_bytes=2 * gib
    )
    assert over_budget.allowed is False
    assert "budget" in over_budget.reason
    low_disk = decide_backfill(
        plan, request_bytes=2 * gib, budget_bytes=20 * gib, free_bytes=3 * gib, reserve_bytes=2 * gib
    )
    assert low_disk.allowed is False
    assert "reserved" in low_disk.reason


def test_failed_consumer_stage_holds_the_archive_despite_an_older_clean_commit(tmp_path: Path) -> None:
    _seed(tmp_path, "nport_2025q1.zip", 500)
    proof = {"nport_2025q1.zip": _proof("nport_2025q1.zip")}
    plan = classify_cache(tmp_path, consumed=proof, failed_stages={"sec_nport_ingest_from_dataset"}, now=NOW)
    entry = _entry(plan, "nport_2025q1.zip")
    assert entry.disposition is Disposition.RETAINED
    assert "sec_nport_ingest_from_dataset" in entry.reason


def test_unconsumed_reason_names_every_missing_consumer(tmp_path: Path) -> None:
    _seed(tmp_path, "submissions.zip", 500)
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    reason = _entry(plan, "submissions.zip").reason
    assert "sec_submissions_ingest" in reason and "sec_first_install_drain" in reason


def test_sidecar_beside_a_stale_partial_is_an_orphan(tmp_path: Path) -> None:
    (tmp_path / "companyfacts.zip.etag").write_text('"old"')
    partial = tmp_path / "companyfacts.zip.partial"
    partial.write_bytes(b"p")
    _age(partial, 3 * 60 * 60)
    plan = classify_cache(tmp_path, consumed={}, now=NOW)
    assert _entry(plan, "companyfacts.zip.partial").disposition is Disposition.RECLAIMABLE
    assert _entry(plan, "companyfacts.zip.etag").disposition is Disposition.RECLAIMABLE


def test_naive_commit_timestamp_is_treated_as_utc(tmp_path: Path) -> None:
    _seed(tmp_path, "nport_2025q1.zip", 500)
    naive = (NOW - timedelta(hours=1)).replace(tzinfo=None)
    proof = ConsumptionProof("nport_2025q1.zip", {c: naive for c in declared_consumers("nport_2025q1.zip")})
    plan = classify_cache(tmp_path, consumed={"nport_2025q1.zip": proof}, now=NOW)
    assert _entry(plan, "nport_2025q1.zip").disposition is Disposition.RECLAIMABLE


class _Result:
    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


class _FakeConn:
    """Answers each query by a keyword in its SQL; records the SQL seen."""

    def __init__(self, answers: dict[str, list[tuple]]) -> None:
        self._answers = answers
        self.sql: list[str] = []

    def execute(self, sql: str, *_args):
        self.sql.append(sql)
        for key, rows in self._answers.items():
            if key in sql:
                return _Result(rows)
        raise AssertionError(f"unexpected query: {sql}")


def test_load_bootstrap_activity_reports_running_and_failed_stages() -> None:
    conn = _FakeConn({"EXISTS": [(True,)], "bootstrap_stages": [("a_stage",), ("b_stage",)]})
    activity = load_bootstrap_activity(conn)  # type: ignore[arg-type]
    assert activity.running is True
    assert activity.failed_stages == frozenset({"a_stage", "b_stage"})
    # Pending/running stages hold only while the newest run is not complete.
    assert "r.status <> 'complete'" in conn.sql[1]


def test_load_bootstrap_activity_with_no_runs_is_empty() -> None:
    conn = _FakeConn({"EXISTS": [(False,)], "bootstrap_stages": []})
    activity = load_bootstrap_activity(conn)  # type: ignore[arg-type]
    assert activity.running is False
    assert activity.failed_stages == frozenset()


def test_load_consumption_proof_groups_commits_by_archive() -> None:
    t = NOW - timedelta(hours=2)
    conn = _FakeConn({"bootstrap_archive_results": [("x.zip", "s1", t), ("x.zip", "s2", t), ("y.zip", "s1", t)]})
    proof = load_consumption_proof(conn)  # type: ignore[arg-type]
    assert proof["x.zip"].committed_at == {"s1": t, "s2": t}
    assert set(proof) == {"x.zip", "y.zip"}
