"""Dry-run inventory of the SEC bulk-archive cache (#3113).

The cache at ``<data_dir>/sec/bulk`` holds *working inputs*, not a permanent
collection. This module answers one question without touching a file: which
files could be evicted, and why or why not.

Rules (the fetch / consume / evict contract, see
``docs/etl/bulk-cache-lifecycle-3113.md``):

* An archive is reclaimable only when EVERY declared consumer has committed a
  record NEWER than the bytes on disk. File age is never evidence.
* Active (bootstrap in flight, fresh ``.partial``), failed and unconsumed
  files are retained, each with a stated reason.
* Orphan sidecars and stale ``.partial`` files are reclaimable without a
  consumption proof: they are not data.
* A reclaimable archive that a scheduled refresh job still covers is flagged
  ``recreated_by``: evicting it without changing that refresh would only
  re-download it on the next fire.

Nothing here unlinks. Eviction stays in
``sec_bulk_download.purge_archive_artifacts``, the single expression of "what
an archive's files are".
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Final

import psycopg

from app.services.sec_bulk_download import RUN_MANIFEST_NAME

# A ``.partial`` younger than this may be an in-flight download. The largest
# measured transfer (submissions.zip, ~1.5 GB) completes in under 8 minutes.
PARTIAL_GRACE_SECONDS: Final[int] = 2 * 60 * 60


class FileKind(StrEnum):
    ARCHIVE = "archive"
    PARTIAL = "partial"
    SHA_SIDECAR = "sha256_sidecar"
    ETAG_SIDECAR = "etag_sidecar"
    SIDECAR_TMP = "sidecar_tmp"
    MANIFEST = "manifest"
    OTHER = "other"


class Disposition(StrEnum):
    RECLAIMABLE = "reclaimable"
    RETAINED = "retained"


@dataclass(frozen=True)
class ConsumptionProof:
    """Committed consumer records for one archive name.

    ``committed_at`` maps a consumer stage key to the commit time of its most
    recent record (``bootstrap_archive_results.completed_at``).
    """

    archive_name: str
    committed_at: Mapping[str, datetime]


@dataclass(frozen=True)
class InventoryEntry:
    name: str
    bytes: int
    kind: FileKind
    disposition: Disposition
    reason: str
    recreated_by: str | None = None


@dataclass(frozen=True)
class InventoryPlan:
    entries: tuple[InventoryEntry, ...]

    @property
    def total_bytes(self) -> int:
        return sum(e.bytes for e in self.entries)

    @property
    def reclaimable_bytes(self) -> int:
        return sum(e.bytes for e in self.entries if e.disposition is Disposition.RECLAIMABLE)

    @property
    def retained_bytes(self) -> int:
        return self.total_bytes - self.reclaimable_bytes

    @property
    def recreated_bytes(self) -> int:
        """Reclaimable archive bytes that a scheduled refresh would fetch again."""
        return sum(
            e.bytes for e in self.entries if e.disposition is Disposition.RECLAIMABLE and e.recreated_by is not None
        )


@dataclass(frozen=True)
class BackfillDecision:
    allowed: bool
    reason: str


_SUBMISSIONS: Final[str] = "submissions.zip"
_COMPANYFACTS: Final[str] = "companyfacts.zip"

# Consumer stage keys are the ``stage_key`` each ingester writes to
# ``bootstrap_archive_results``. ``sec_first_install_drain`` (S16) and the
# FSNDS notes ingester read an archive but record no result, so an archive they
# need can never be proved consumed until they do: retained, by design.
_CONSUMERS_BY_PREFIX: Final[tuple[tuple[str, tuple[str, ...]], ...]] = (
    ("form13f_", ("sec_13f_ingest_from_dataset",)),
    ("insider_", ("sec_insider_ingest_from_dataset",)),
    ("nport_", ("sec_nport_ingest_from_dataset",)),
    ("fsds_", ("sec_fsds_class_shares_ingest", "sec_fsds_dimensional_ingest")),
    ("fsnds_", ("sec_fsnds_notes_ingest",)),
)


def declared_consumers(archive_name: str) -> tuple[str, ...]:
    """Stage keys that must each commit before ``archive_name`` may be evicted."""
    if archive_name == _SUBMISSIONS:
        return ("sec_submissions_ingest", "sec_first_install_drain")
    if archive_name == _COMPANYFACTS:
        return ("sec_companyfacts_ingest",)
    for prefix, consumers in _CONSUMERS_BY_PREFIX:
        if archive_name.startswith(prefix):
            return consumers
    return ()


def refresh_family(archive_name: str) -> str | None:
    """Scheduled job that re-fetches ``archive_name`` when it is missing, else None."""
    from app.workers.scheduler import (
        JOB_SEC_COMPANYFACTS_BULK_REFRESH,
        JOB_SEC_QUARTERLY_DATASETS_BULK_REFRESH,
        JOB_SEC_SUBMISSIONS_BULK_REFRESH,
    )

    if archive_name == _SUBMISSIONS:
        return JOB_SEC_SUBMISSIONS_BULK_REFRESH
    if archive_name == _COMPANYFACTS:
        return JOB_SEC_COMPANYFACTS_BULK_REFRESH
    if declared_consumers(archive_name):
        return JOB_SEC_QUARTERLY_DATASETS_BULK_REFRESH
    return None


def _kind_and_owner(name: str) -> tuple[FileKind, str | None]:
    """Classify ``name`` and return the archive name it belongs to, if any."""
    if name == RUN_MANIFEST_NAME:
        return FileKind.MANIFEST, None
    if name.endswith(".zip"):
        return FileKind.ARCHIVE, name
    if name.endswith(".zip.partial"):
        return FileKind.PARTIAL, name[: -len(".partial")]
    if name.endswith(".zip.sha256"):
        return FileKind.SHA_SIDECAR, name[: -len(".sha256")]
    if name.endswith(".zip.etag"):
        return FileKind.ETAG_SIDECAR, name[: -len(".etag")]
    for marker in (".zip.sha256.tmp.", ".zip.etag.tmp."):
        head, sep, _pid = name.partition(marker)
        if sep:
            return FileKind.SIDECAR_TMP, head + ".zip"
    return FileKind.OTHER, None


def _as_utc(value: datetime) -> datetime:
    """Treat a naive timestamp as UTC so it compares with aware file mtimes."""
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _archive_verdict(
    name: str,
    mtime: datetime,
    *,
    proof: ConsumptionProof | None,
    failed: Collection[str],
    failed_stages: Collection[str],
    bootstrap_running: bool,
) -> tuple[Disposition, str]:
    if bootstrap_running:
        return Disposition.RETAINED, "bootstrap in flight: inputs held until recovery completes"
    if name in failed:
        return Disposition.RETAINED, "failed or retrying scope: held for recovery"
    consumers = declared_consumers(name)
    if not consumers:
        return Disposition.RETAINED, "no declared consumer: not a recognised archive"
    blocked = [c for c in consumers if c in failed_stages]
    if blocked:
        return Disposition.RETAINED, f"failed or retrying scope: consumer(s) {', '.join(blocked)} not clean"
    committed = proof.committed_at if proof is not None else {}
    missing = [c for c in consumers if c not in committed]
    if missing:
        return Disposition.RETAINED, f"unconsumed: declared consumer(s) not committed: {', '.join(missing)}"
    earliest_commit = min(_as_utc(committed[c]) for c in consumers)
    if earliest_commit < mtime:
        return Disposition.RETAINED, "unconsumed: this version is newer than the last committed consumer"
    return Disposition.RECLAIMABLE, f"consumed by all declared consumers ({', '.join(consumers)})"


def classify_cache(
    bulk_dir: Path,
    *,
    consumed: Mapping[str, ConsumptionProof],
    failed: Collection[str] = (),
    failed_stages: Collection[str] = (),
    bootstrap_running: bool = False,
    now: datetime | None = None,
) -> InventoryPlan:
    """Classify every file under ``bulk_dir``. Read-only.

    ``failed`` names archives held for recovery; ``failed_stages`` names
    consumer stage keys whose latest run did not finish cleanly, which holds
    every archive that stage consumes.
    """
    now = now or datetime.now(UTC)
    files = sorted(p for p in bulk_dir.iterdir() if p.is_file()) if bulk_dir.is_dir() else []
    stats = {p.name: p.stat() for p in files}
    kinds = {p.name: _kind_and_owner(p.name) for p in files}

    def _partial_is_live(name: str) -> bool:
        age = (now - datetime.fromtimestamp(stats[name].st_mtime, UTC)).total_seconds()
        return bootstrap_running or age < PARTIAL_GRACE_SECONDS

    # A sidecar is kept only beside an archive or a partial that may still be
    # written; a stale partial is itself reclaimable and owns nothing.
    live_owners = {
        owner
        for name, (kind, owner) in kinds.items()
        if kind is FileKind.ARCHIVE or (kind is FileKind.PARTIAL and _partial_is_live(name))
    }

    archive_verdicts: dict[str, tuple[Disposition, str]] = {}
    for fname, (kind, _owner) in kinds.items():
        if kind is FileKind.ARCHIVE:
            mtime = datetime.fromtimestamp(stats[fname].st_mtime, UTC)
            archive_verdicts[fname] = _archive_verdict(
                fname,
                mtime,
                proof=consumed.get(fname),
                failed=failed,
                failed_stages=failed_stages,
                bootstrap_running=bootstrap_running,
            )

    entries: list[InventoryEntry] = []
    for path in files:
        name = path.name
        size = stats[name].st_size
        kind, owner = kinds[name]
        if kind is FileKind.ARCHIVE:
            disposition, reason = archive_verdicts[name]
            recreated = refresh_family(name) if disposition is Disposition.RECLAIMABLE else None
            entries.append(InventoryEntry(name, size, kind, disposition, reason, recreated))
        elif kind is FileKind.PARTIAL:
            if _partial_is_live(name):
                entries.append(
                    InventoryEntry(name, size, kind, Disposition.RETAINED, "possibly an active download (recent)")
                )
            else:
                entries.append(
                    InventoryEntry(
                        name, size, kind, Disposition.RECLAIMABLE, "abandoned partial download: no writer for >2h"
                    )
                )
        elif kind in (FileKind.SHA_SIDECAR, FileKind.ETAG_SIDECAR, FileKind.SIDECAR_TMP):
            assert owner is not None
            if owner not in live_owners:
                entries.append(
                    InventoryEntry(name, size, kind, Disposition.RECLAIMABLE, "orphan sidecar: no archive or partial")
                )
            elif owner in archive_verdicts and archive_verdicts[owner][0] is Disposition.RECLAIMABLE:
                entries.append(
                    InventoryEntry(name, size, kind, Disposition.RECLAIMABLE, "sidecar of a reclaimable archive")
                )
            else:
                entries.append(
                    InventoryEntry(name, size, kind, Disposition.RETAINED, "sidecar of a retained archive or download")
                )
        elif kind is FileKind.MANIFEST:
            entries.append(
                InventoryEntry(name, size, kind, Disposition.RETAINED, "run manifest: provenance for the ingesters")
            )
        else:
            entries.append(InventoryEntry(name, size, kind, Disposition.RETAINED, "unrecognised file: left alone"))
    return InventoryPlan(entries=tuple(entries))


def decide_backfill(
    plan: InventoryPlan,
    *,
    request_bytes: int,
    budget_bytes: int,
    free_bytes: int,
    reserve_bytes: int,
) -> BackfillDecision:
    """Admit or defer a backfill that wants ``request_bytes`` of cache.

    ``reserve_bytes`` is the headroom kept for current-data refreshes. A
    replacement lands atomically beside the old file, so it is at least the
    largest single archive.
    """
    after = plan.retained_bytes + request_bytes
    if after > budget_bytes:
        return BackfillDecision(False, f"defer: cache would be {after} B, over the {budget_bytes} B byte budget")
    if free_bytes - request_bytes < reserve_bytes:
        return BackfillDecision(
            False, f"defer: would leave {free_bytes - request_bytes} B free, under the {reserve_bytes} B reserved"
        )
    return BackfillDecision(True, "admit: within byte budget and reserved headroom")


@dataclass(frozen=True)
class BootstrapActivity:
    """Live bootstrap state that gates eviction."""

    running: bool
    failed_stages: frozenset[str]


def load_bootstrap_activity(conn: psycopg.Connection) -> BootstrapActivity:
    """Whether a bootstrap is running, and which stages of the latest run failed.

    Only the newest run counts for failures: an old clean commit must not mask
    a newer failed run, and an old failure is superseded by a later run.
    """
    running_row = conn.execute("SELECT EXISTS (SELECT 1 FROM bootstrap_runs WHERE status = 'running')").fetchone()
    # No run at all means no consumption proof either, so every archive is
    # already held as unconsumed; the empty gate loses nothing.
    # Error always holds. Pending/running hold only while the run is not
    # complete: a finished run has nothing left to dispatch.
    rows = conn.execute(
        """
        SELECT s.stage_key
        FROM bootstrap_stages s
        JOIN bootstrap_runs r ON r.id = s.bootstrap_run_id
        WHERE s.bootstrap_run_id = (SELECT MAX(id) FROM bootstrap_runs)
          AND (s.status = 'error'
               OR (s.status IN ('pending', 'running') AND r.status <> 'complete'))
        """
    ).fetchall()
    return BootstrapActivity(running=bool(running_row and running_row[0]), failed_stages=frozenset(r[0] for r in rows))


def load_consumption_proof(conn: psycopg.Connection) -> dict[str, ConsumptionProof]:
    """Latest committed consumer record per (archive, stage) from bootstrap runs."""
    rows = conn.execute(
        """
        SELECT archive_name, stage_key, MAX(completed_at)
        FROM bootstrap_archive_results
        GROUP BY archive_name, stage_key
        """
    ).fetchall()
    grouped: dict[str, dict[str, datetime]] = {}
    for archive_name, stage_key, completed_at in rows:
        grouped.setdefault(archive_name, {})[stage_key] = completed_at
    return {name: ConsumptionProof(name, stages) for name, stages in grouped.items()}


__all__ = [
    "BackfillDecision",
    "BootstrapActivity",
    "ConsumptionProof",
    "Disposition",
    "FileKind",
    "InventoryEntry",
    "InventoryPlan",
    "classify_cache",
    "declared_consumers",
    "decide_backfill",
    "load_bootstrap_activity",
    "load_consumption_proof",
    "refresh_family",
]
