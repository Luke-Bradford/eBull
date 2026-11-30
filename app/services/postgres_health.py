"""Postgres health metrics collection (#1208 Phase 4 Sub 4).

Surfaces the five operator signals that Phases 1-3 of #1208 lacked a
live readout for:

- `pg_database_size('ebull')` against a 60 GB warn threshold (matches
  the pre-push hook gate at `.githooks/pre-push`; rebased by #1556 then
  #1436 follow-up).
- Leaked `ebull_test_*` DB count + names (Phase 2 enforced zero leaks
  but had no operator surface).
- WAL: `wal_dir_bytes` (size of pg_wal/ on disk) against a 4 GB
  absolute bloat alarm (effective `max_wal_size=1 GB` via the
  docker-compose `command:` flag, #1410), plus
  `wal_since_checkpoint_bytes` as the informational burst-pressure
  signal.
- Autovacuum top-10 by `n_dead_tup` (Phase 3's partition + retention
  motivation).
- `financial_facts_raw_default` row count (informational) plus a
  parser-junk row count against the 5000-row alarm (Phase 3 §4.1.1;
  #1221 — the breach flag keys on the junk count so legitimate
  forward-projected XBRL schedule rows past the partition ceiling
  never false-positive the alarm).

Service-no-commit invariant + autocommit-conn contract: the service
opens its OWN connection with `autocommit=True` so each metric query
runs in its own implicit tx. Without autocommit, a
single SQL error (e.g. `pg_monitor` role required for `pg_ls_waldir`
on a non-superuser DB) puts the entire tx in `ABORTED` state and
every subsequent query fails with `current transaction is aborted`.

See `docs/superpowers/specs/2026-05-19-phase4-postgres-health.md` for
the full design + Codex 1a/1b iteration history.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import psycopg

from app.config import settings
from app.db.pg_settings import LISTENER_APPLICATION_NAMES

logger = logging.getLogger(__name__)


# ── Thresholds — single source of truth ──────────────────────────
#
# DB_SIZE_WARN_BYTES is also pinned in `.githooks/pre-push`. The
# `tests/test_pre_push_hook_bloat_warn.py::test_pre_push_hook_threshold_matches_db_size_warn`
# test asserts the two stay aligned by parsing the hook file.
#
# Rebased 10 GB -> 30 GB (#1556, 2026-06-10): the 10 GB value predates
# the bulk-first SEC redesign and had been permanently breached by
# genuine live data (always-red alarm = operator noise, same failure
# class as #1221). Measured genuine baseline after the #1349 cusips
# grain collapse + the #1014 primary_doc payload sweep + VACUUM FULL:
# 15 GB (2026-06-10).
#
# Rebased 30 GB -> 60 GB (2026-06-25, #1436 follow-up): the swept-15 GB
# baseline no longer holds — the now-fully-ingested SEC ownership corpus
# is genuine live data at 44 GB. Breakdown (investigated 2026-06-25):
# filing_raw_documents 18 GB (dominated by ~27 GB-raw def14a_body, which
# is CONSCIOUSLY retention-excluded in
# `raw_payload_retention.SWEPT_DOCUMENT_KINDS` because the Item 403
# ownership rewash consumer re-parses the stored body) + retention-bounded
# 13F/N-PORT observation partitions (~11 GB). Dead-tuple ratios are low
# (autovacuum healthy) — NOT bloat. The raw_payload_retention_sweep is
# current (only ~274 MB eligible). 60 GB ~= 1.4x headroom over the 44 GB
# real baseline; the alarm again means "growing unexpectedly", not "the
# DB contains the data we deliberately ingested". A future def14a-body
# retention/recompression decision (settled-decision change, operator
# sign-off) is the only material lever to shrink it.

DB_SIZE_WARN_BYTES: int = 60 * 1024 * 1024 * 1024  # 60 GB
# 4 GB absolute pg_wal disk-bloat alarm. Effective max_wal_size is 1 GB
# (docker-compose `command:` flag, #1410), so steady-state pg_wal sits
# well below this even during bootstrap write bursts; crossing 4 GB
# signals a stuck WAL archiver / replication slot or runaway WAL, not
# normal checkpoint pressure.
WAL_WARN_BYTES: int = 4 * 1024 * 1024 * 1024  # 4 GB
DEFAULT_PARTITION_WARN_ROWS: int = 5000
# #1564 — max age of the baseline sample still allowed to back a
# "7-day growth" figure. 7d target + 3d slack: a daily sampler that
# misses up to 3 consecutive days still yields a baseline; beyond that
# the growth field reports None rather than mislabelling (e.g.) a 30-day
# delta as 7-day. The exact baseline date is exposed alongside so the
# operator always sees the true window.
DB_SIZE_GROWTH_BASELINE_MAX_AGE_DAYS: int = 10

# #1221 — sanity window mirrored from the parser-side guard
# (`app/providers/implementations/sec_fundamentals.py::_PERIOD_MIN/_PERIOD_MAX`,
# #1218). Duplicated here rather than imported so this service never
# pulls the provider module; the
# `tests/test_postgres_health_junk_window.py::test_junk_window_matches_parser_guard`
# test asserts the two stay aligned (same pattern as DB_SIZE_WARN_BYTES
# vs the pre-push hook above).
FACTS_PERIOD_MIN: date = date(1900, 1, 1)
FACTS_PERIOD_MAX: date = date(2100, 1, 1)


# ── Data shapes ──────────────────────────────────────────────────


@dataclass(frozen=True)
class AutovacuumTableLag:
    relname: str
    last_autovacuum: datetime | None
    last_analyze: datetime | None
    n_dead_tup: int
    n_live_tup: int
    dead_fraction: float | None  # dead / (dead + live), bounded [0, 1]; null when both zero


@dataclass(frozen=True)
class ListenerConnectionCount:
    """Count of LISTEN connections carrying a given ``application_name``
    (#1472 PR3). One per known listener label; ``count`` 0 means that
    process is not currently running, ``count > 1`` is a duplicate-instance
    listener."""

    application_name: str
    count: int


@dataclass(frozen=True)
class RawPayloadKindSize:
    """Raw filing payload storage for one ``document_kind`` (#2774).

    ``logical_bytes`` is the uncompressed text size of live payloads;
    ``physical_bytes`` is the stored datum size (``pg_column_size``, after TOAST
    compression), which is what compaction can give back. ``fetched_7d_logical_bytes``
    is the logical size of live payloads fetched in the last 7 days: the growth
    signal, with no history table needed."""

    document_kind: str
    retention_class: str
    live_rows: int
    swept_rows: int
    logical_bytes: int
    physical_bytes: int
    fetched_7d_logical_bytes: int


@dataclass(frozen=True)
class PostgresHealthSnapshot:
    db_size_bytes: int | None
    db_size_pretty: str | None
    db_size_warn_threshold_bytes: int
    db_size_breached_warn: bool | None
    # #1564 — 7-day on-disk growth trend (informational, NO breach flag).
    # ``db_size_growth_7d_bytes`` = current db_size_bytes minus the most-recent
    # daily sample on-or-before 7 days ago (None on cold start <7d history, a
    # failed db_size probe, or a baseline staler than
    # DB_SIZE_GROWTH_BASELINE_MAX_AGE_DAYS). ``db_size_growth_7d_baseline_date``
    # is the exact ``sampled_on`` of that baseline so the operator sees the true
    # window even when the sampler skipped days.
    db_size_growth_7d_bytes: int | None
    db_size_growth_7d_baseline_date: date | None
    leaked_test_db_count: int | None
    leaked_test_db_names: list[str] | None
    # #1444 — total on-disk size of leaked ``ebull_test_*`` DBs. Bloat
    # visibility: a large value warns the operator BEFORE the next crash
    # recovery has to fsync-walk those files (the multi-hour-stall risk).
    # Size is the connection-free proxy for file/relation count —
    # counting relations would require connecting to each leaked DB,
    # which can hang on a ``datconnlimit=-2`` corpse (#1393).
    leaked_test_db_total_bytes: int | None
    leaked_test_db_total_pretty: str | None
    wal_dir_bytes: int | None
    wal_dir_pretty: str | None
    wal_since_checkpoint_bytes: int | None
    wal_warn_threshold_bytes: int
    wal_breached_warn: bool | None  # keys on wal_dir_bytes
    last_checkpoint_at: datetime | None
    autovacuum_top10: list[AutovacuumTableLag] | None
    financial_facts_raw_default_rows: int | None
    # #1221 — rows in DEFAULT matching the parser-rejection predicate
    # (out-of-window period_end/period_start, or start > end). Post-#1218
    # the parser blocks these at ingest, so this stays 0 unless the
    # guard regresses. The breach flag keys on THIS count, not the raw
    # row count — legitimate forward-projected schedule rows past the
    # 2040 partition ceiling (sql/175) sit in DEFAULT without alarming.
    financial_facts_raw_default_junk_rows: int | None
    financial_facts_raw_default_warn_threshold: int
    financial_facts_raw_default_breached_warn: bool | None
    # #1472 PR3 — per-application_name count of eBull LISTEN connections,
    # zero-filled across every known listener label. ``listener_duplicate_detected``
    # keys on any label with count > 1 (a duplicate-instance listener; the
    # RCA's ebull_credential_health ×3). Warn-only: a transient reconnect can
    # momentarily show 2.
    listener_connections: list[ListenerConnectionCount] | None
    listener_duplicate_detected: bool | None
    metric_errors: list[str]
    collected_at: datetime
    # #2774 — total on-disk size of filing_raw_documents (heap + TOAST + indexes)
    # and its per-kind breakdown, so raw-payload growth is visible.
    raw_payload_relation_bytes: int | None = None
    raw_payload_by_kind: list[RawPayloadKindSize] | None = None


# ── Per-metric query callables ───────────────────────────────────


def _safe[T](
    conn: psycopg.Connection[tuple],
    name: str,
    fn: Callable[[psycopg.Connection[tuple]], T],
    errors: list[str],
) -> T | None:
    """Run one metric probe under autocommit isolation. On any failure,
    append a `<name>: <ExceptionClassName>` line to `errors` and
    return None. The autocommit conn keeps a failure local to this
    single query — the next probe still works.

    Catches `Exception` (not just `psycopg.Error`) so a defensive
    `assert row is not None` inside a probe, a `KeyError` on an
    unexpected column shape, or any other non-DB exception still
    flows through the isolation wrapper instead of escaping to the
    API handler as an unhandled 500 (bot review #1216).
    """
    try:
        return fn(conn)
    except Exception as exc:  # noqa: BLE001 — isolation wrapper, see docstring
        msg = f"{name}: {type(exc).__name__}"
        logger.warning("postgres_health probe %s failed: %s", name, exc)
        errors.append(msg)
        return None


def _q_db_size(conn: psycopg.Connection[tuple]) -> tuple[int, str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT pg_database_size(current_database()),        pg_size_pretty(pg_database_size(current_database()))"
        )
        row = cur.fetchone()
    assert row is not None
    return int(row[0]), str(row[1])


def _q_db_size_growth_7d_baseline(conn: psycopg.Connection[tuple]) -> tuple[int, date] | None:
    """Most-recent ``pg_size_sample`` row on or before 7 days ago (#1564).

    Returns ``(db_size_bytes, sampled_on)`` or None when no such sample exists
    (cold start — <7 days of history). The staleness floor (don't call a too-old
    baseline "7-day growth") is applied by ``compute_db_size_growth_7d``, not
    here, so the decision stays in a pure, table-tested function.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT db_size_bytes, sampled_on FROM pg_size_sample "
            " WHERE sampled_on <= CURRENT_DATE - INTERVAL '7 days' "
            " ORDER BY sampled_on DESC LIMIT 1"
        )
        row = cur.fetchone()
    if row is None:
        return None
    return int(row[0]), row[1]


def compute_db_size_growth_7d(
    current_bytes: int | None,
    baseline: tuple[int, date] | None,
    *,
    today: date,
) -> tuple[int | None, date | None]:
    """Pure 7-day growth decision (#1564).

    Returns ``(current_bytes - baseline_bytes, baseline_date)`` only when both
    inputs are present AND the baseline is no older than
    ``DB_SIZE_GROWTH_BASELINE_MAX_AGE_DAYS`` (so a sampler gap can't mislabel a
    30-day delta as 7-day). Otherwise ``(None, None)``. A negative result is
    legitimate (e.g. a retention sweep / VACUUM FULL shrank the DB).
    """
    if current_bytes is None or baseline is None:
        return None, None
    baseline_bytes, baseline_date = baseline
    if baseline_date < today - timedelta(days=DB_SIZE_GROWTH_BASELINE_MAX_AGE_DAYS):
        return None, None
    return current_bytes - baseline_bytes, baseline_date


def _q_leaked_test_dbs(conn: psycopg.Connection[tuple]) -> list[str]:
    with conn.cursor() as cur:
        cur.execute(
            # ``_`` is a LIKE wildcard; escape it (ESCAPE '!') so the
            # predicate matches the literal ``ebull_test_`` prefix only —
            # consistent with force_drop_invalid_test_dbs (bot #1446).
            "SELECT datname FROM pg_database "
            " WHERE datname LIKE 'ebull!_test!_%' ESCAPE '!' "
            "   AND datname != 'ebull_test_template' "
            " ORDER BY datname"
        )
        return [str(r[0]) for r in cur.fetchall()]


def _q_leaked_test_db_bytes(conn: psycopg.Connection[tuple]) -> tuple[int, str]:
    """Total on-disk size of leaked ``ebull_test_*`` DBs (#1444).

    Guarded by a short ``statement_timeout`` so a wedged
    ``pg_database_size`` on a ``datconnlimit=-2`` corpse (the #1393 hang)
    surfaces as a caught timeout via the ``_safe`` wrapper instead of
    blocking the whole health endpoint. The conn is autocommit + reused
    across probes, so the timeout is reset in a ``finally``.
    """
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = '2s'")
        try:
            cur.execute(
                # ESCAPE '!' so the literal ``_`` are matched, not LIKE
                # wildcards (bot #1446; mirrors _q_leaked_test_dbs above).
                "SELECT COALESCE(sum(pg_database_size(datname)), 0)::bigint, "
                "       pg_size_pretty(COALESCE(sum(pg_database_size(datname)), 0)::bigint) "
                "  FROM pg_database "
                " WHERE datname LIKE 'ebull!_test!_%' ESCAPE '!' "
                "   AND datname != 'ebull_test_template'"
            )
            row = cur.fetchone()
        finally:
            # RESET (not ``SET = 0``) restores the role/cluster default
            # rather than hard-disabling the timeout for the autocommit
            # conn's later probes (Codex #1444).
            cur.execute("RESET statement_timeout")
    assert row is not None
    return int(row[0]), str(row[1])


def _q_wal_dir(conn: psycopg.Connection[tuple]) -> tuple[int, str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COALESCE(sum(size), 0)::bigint, "
            "       pg_size_pretty(COALESCE(sum(size), 0)::bigint) "
            "  FROM pg_ls_waldir()"
        )
        row = cur.fetchone()
    assert row is not None
    return int(row[0]), str(row[1])


def _q_wal_since_checkpoint(conn: psycopg.Connection[tuple]) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), redo_lsn)::bigint   FROM pg_control_checkpoint()")
        row = cur.fetchone()
    assert row is not None
    return int(row[0])


def _q_last_checkpoint(conn: psycopg.Connection[tuple]) -> datetime:
    with conn.cursor() as cur:
        cur.execute("SELECT checkpoint_time FROM pg_control_checkpoint()")
        row = cur.fetchone()
    assert row is not None
    return row[0]  # type: ignore[no-any-return]


def _q_autovacuum_top10(conn: psycopg.Connection[tuple]) -> list[AutovacuumTableLag]:
    # ORDER BY ... LIMIT 10 still requires a full scan + top-K sort
    # over pg_stat_user_tables. Cheap on our ~100-table dev cluster;
    # revisit if the user-table count balloons (Codex 1b LOW #1).
    with conn.cursor() as cur:
        cur.execute(
            "SELECT relname, last_autovacuum, last_analyze, "
            "       n_dead_tup, n_live_tup "
            "  FROM pg_stat_user_tables "
            " ORDER BY n_dead_tup DESC NULLS LAST "
            " LIMIT 10"
        )
        rows = cur.fetchall()
    out: list[AutovacuumTableLag] = []
    for relname, last_av, last_an, n_dead, n_live in rows:
        n_dead_i = int(n_dead) if n_dead is not None else 0
        n_live_i = int(n_live) if n_live is not None else 0
        denom = n_dead_i + n_live_i
        ratio = (n_dead_i / denom) if denom > 0 else None
        out.append(
            AutovacuumTableLag(
                relname=str(relname),
                last_autovacuum=last_av,
                last_analyze=last_an,
                n_dead_tup=n_dead_i,
                n_live_tup=n_live_i,
                dead_fraction=ratio,
            )
        )
    return out


def _q_listener_connections(conn: psycopg.Connection[tuple]) -> list[ListenerConnectionCount]:
    """Count eBull LISTEN connections per ``application_name`` (#1472 PR3).

    Returns one entry per KNOWN listener label (zero-filled when absent),
    so a duplicate-instance listener (count > 1) is detectable. A label
    with count 0 means that process is not currently running (e.g. the
    jobs labels when only the API serves this endpoint). All eBull
    connections use the same role, so ``application_name`` is fully
    visible in ``pg_stat_activity`` without ``pg_monitor``.

    Scoped to ``datname = current_database()``: ``pg_stat_activity`` is
    cluster-wide, but the API + jobs listeners both connect to the same
    ``ebull`` database, so this still counts every real listener while
    excluding stray labelled connections in transient ``ebull_test_*``
    databases (which would otherwise inflate the prod count — and make the
    probe cross-talk between xdist test workers sharing the cluster).
    """
    names = sorted(LISTENER_APPLICATION_NAMES)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT application_name, count(*)::int "
            "  FROM pg_stat_activity "
            " WHERE application_name = ANY(%s) "
            "   AND datname = current_database() "
            " GROUP BY application_name",
            (names,),
        )
        observed = {str(r[0]): int(r[1]) for r in cur.fetchall()}
    return [ListenerConnectionCount(application_name=n, count=observed.get(n, 0)) for n in names]


def _q_raw_payload_relation_bytes(conn: psycopg.Connection[tuple]) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_total_relation_size('filing_raw_documents')")
        row = cur.fetchone()
    assert row is not None
    return int(row[0])


def _q_raw_payload_by_kind(conn: psycopg.Connection[tuple]) -> list[RawPayloadKindSize]:
    """Per-kind live/swept rows and bytes (#2774). Largest physical first."""
    # Local imports: rewash_filings pulls in every ingester, which this module
    # must not load at import time.
    from app.services.raw_filings import retention_class_for
    from app.services.rewash_filings import registered_specs

    rewash_kinds = set(registered_specs())
    # One pass over the heap. pg_column_size reads a TOASTed value's pointer, not
    # its chunks, so the tens of GB of TOAST are not read. The timeout keeps a
    # slow scan from stalling the endpoint: it surfaces as a metric error instead
    # (the _q_leaked_test_db_bytes pattern).
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = '10s'")
        try:
            cur.execute(_RAW_PAYLOAD_BY_KIND_SQL)
            rows = cur.fetchall()
        finally:
            cur.execute("RESET statement_timeout")
    return [
        RawPayloadKindSize(
            document_kind=str(kind),
            retention_class=retention_class_for(str(kind), rewash_kinds=rewash_kinds),
            live_rows=int(live),
            swept_rows=int(swept),
            logical_bytes=int(logical),
            physical_bytes=int(physical),
            fetched_7d_logical_bytes=int(recent),
        )
        for kind, live, swept, logical, physical, recent in rows
    ]


_RAW_PAYLOAD_BY_KIND_SQL = """
SELECT document_kind,
       COUNT(*) FILTER (WHERE payload IS NOT NULL),
       COUNT(*) FILTER (WHERE payload IS NULL),
       COALESCE(SUM(byte_count), 0),
       COALESCE(SUM(pg_column_size(payload)), 0),
       COALESCE(SUM(byte_count) FILTER (WHERE fetched_at >= NOW() - INTERVAL '7 days'), 0)
FROM filing_raw_documents
GROUP BY document_kind
ORDER BY 5 DESC, 1
"""


def _q_default_partition_rows(conn: psycopg.Connection[tuple]) -> int:
    # Full seq scan on the DEFAULT partition. Sits at 0 on dev
    # post-#1314 cleanup; scan stays cheap until the 5000-row alarm
    # fires, at which point the operator has bigger problems than scan
    # cost.
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM financial_facts_raw_default")
        row = cur.fetchone()
    assert row is not None
    return int(row[0])


def _q_default_partition_junk_rows(conn: psycopg.Connection[tuple]) -> int:
    # #1221 — count only rows the #1218 data-shape sanity guard
    # (`_classify_period_rejection`'s window + ordering legs) would have
    # rejected: out-of-window dates or start > end. The classifier's
    # retention-cutoff leg is DELIBERATELY not mirrored: retention
    # rejections are in-window historical dates that route to real
    # partitions, never to DEFAULT — and they are policy, not junk.
    # Anything else in DEFAULT is a legitimate forward-projected row
    # past the partition ceiling.
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM financial_facts_raw_default "
            " WHERE period_end < %(pmin)s "
            "    OR period_end >= %(pmax)s "
            "    OR (period_start IS NOT NULL "
            "        AND (period_start < %(pmin)s "
            "             OR period_start >= %(pmax)s "
            "             OR period_start > period_end))",
            {"pmin": FACTS_PERIOD_MIN, "pmax": FACTS_PERIOD_MAX},
        )
        row = cur.fetchone()
    assert row is not None
    return int(row[0])


# ── Public entrypoint ────────────────────────────────────────────


def collect_postgres_health(
    *,
    database_url: str | None = None,
    db_size_warn_threshold_bytes: int = DB_SIZE_WARN_BYTES,
    wal_warn_threshold_bytes: int = WAL_WARN_BYTES,
    default_partition_warn_rows: int = DEFAULT_PARTITION_WARN_ROWS,
) -> PostgresHealthSnapshot:
    """Collect every PG health metric into one snapshot.

    Opens its own `psycopg.connect(url, autocommit=True)` so each
    metric query runs in its own implicit tx — a SQL error on one
    metric never aborts the others.

    Thresholds are injectable for tests (above-threshold assertions
    on a small test DB need a low threshold). Production callers pass
    no overrides; defaults are the module-level constants.

    A connection-level failure (psycopg cannot open the conn at all)
    propagates as `psycopg.Error` — the API layer translates it into
    a 503 per the fail-closed posture documented at
    `app/api/system.py:24`.
    """
    url = database_url or settings.database_url
    errors: list[str] = []

    db_size_bytes: int | None = None
    db_size_pretty: str | None = None
    leaked_names: list[str] | None = None
    leaked_bytes: int | None = None
    leaked_pretty: str | None = None
    wal_dir_bytes: int | None = None
    wal_dir_pretty: str | None = None
    wal_since_ckpt: int | None = None
    last_ckpt: datetime | None = None
    top10: list[AutovacuumTableLag] | None = None
    default_rows: int | None = None
    default_junk_rows: int | None = None
    listener_conns: list[ListenerConnectionCount] | None = None
    raw_relation_bytes: int | None = None
    raw_by_kind: list[RawPayloadKindSize] | None = None

    with psycopg.connect(url, autocommit=True) as conn:
        result = _safe(conn, "db_size", _q_db_size, errors)
        if result is not None:
            db_size_bytes, db_size_pretty = result

        # #1564 — 7-day growth trend. Probe the baseline sample; the delta
        # (vs the live db_size_bytes above) + staleness floor are computed by
        # the pure compute_db_size_growth_7d below.
        growth_baseline = _safe(conn, "db_size_growth_7d_baseline", _q_db_size_growth_7d_baseline, errors)

        leaked_names = _safe(conn, "leaked_test_dbs", _q_leaked_test_dbs, errors)

        leaked_size = _safe(conn, "leaked_test_db_bytes", _q_leaked_test_db_bytes, errors)
        if leaked_size is not None:
            leaked_bytes, leaked_pretty = leaked_size

        wal_result = _safe(conn, "wal_dir", _q_wal_dir, errors)
        if wal_result is not None:
            wal_dir_bytes, wal_dir_pretty = wal_result

        wal_since_ckpt = _safe(conn, "wal_since_checkpoint", _q_wal_since_checkpoint, errors)
        last_ckpt = _safe(conn, "last_checkpoint", _q_last_checkpoint, errors)
        top10 = _safe(conn, "autovacuum_top10", _q_autovacuum_top10, errors)
        default_rows = _safe(conn, "default_partition_rows", _q_default_partition_rows, errors)
        default_junk_rows = _safe(conn, "default_partition_junk_rows", _q_default_partition_junk_rows, errors)
        listener_conns = _safe(conn, "listener_connections", _q_listener_connections, errors)
        raw_relation_bytes = _safe(conn, "raw_payload_relation_bytes", _q_raw_payload_relation_bytes, errors)
        raw_by_kind = _safe(conn, "raw_payload_by_kind", _q_raw_payload_by_kind, errors)

    db_size_breached: bool | None = None if db_size_bytes is None else db_size_bytes > db_size_warn_threshold_bytes
    db_size_growth_7d_bytes, db_size_growth_7d_baseline_date = compute_db_size_growth_7d(
        db_size_bytes, growth_baseline, today=datetime.now(UTC).date()
    )
    wal_breached: bool | None = None if wal_dir_bytes is None else wal_dir_bytes > wal_warn_threshold_bytes
    # #1221 — breach keys on the parser-junk count, not the raw row
    # count; raw count stays informational.
    default_breached: bool | None = (
        None if default_junk_rows is None else default_junk_rows > default_partition_warn_rows
    )
    leaked_count: int | None = None if leaked_names is None else len(leaked_names)
    listener_dup: bool | None = None if listener_conns is None else any(lc.count > 1 for lc in listener_conns)

    return PostgresHealthSnapshot(
        db_size_bytes=db_size_bytes,
        db_size_pretty=db_size_pretty,
        db_size_warn_threshold_bytes=db_size_warn_threshold_bytes,
        db_size_breached_warn=db_size_breached,
        db_size_growth_7d_bytes=db_size_growth_7d_bytes,
        db_size_growth_7d_baseline_date=db_size_growth_7d_baseline_date,
        leaked_test_db_count=leaked_count,
        leaked_test_db_names=leaked_names,
        leaked_test_db_total_bytes=leaked_bytes,
        leaked_test_db_total_pretty=leaked_pretty,
        wal_dir_bytes=wal_dir_bytes,
        wal_dir_pretty=wal_dir_pretty,
        wal_since_checkpoint_bytes=wal_since_ckpt,
        wal_warn_threshold_bytes=wal_warn_threshold_bytes,
        wal_breached_warn=wal_breached,
        last_checkpoint_at=last_ckpt,
        autovacuum_top10=top10,
        financial_facts_raw_default_rows=default_rows,
        financial_facts_raw_default_junk_rows=default_junk_rows,
        financial_facts_raw_default_warn_threshold=default_partition_warn_rows,
        financial_facts_raw_default_breached_warn=default_breached,
        listener_connections=listener_conns,
        listener_duplicate_detected=listener_dup,
        metric_errors=errors,
        collected_at=datetime.now(UTC),
        raw_payload_relation_bytes=raw_relation_bytes,
        raw_payload_by_kind=raw_by_kind,
    )
