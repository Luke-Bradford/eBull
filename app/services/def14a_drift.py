"""DEF 14A vs Form 4 cumulative drift detector (#769 PR 3 of N).

Compares each named insider's DEF 14A snapshot (the latest
``def14a_beneficial_holdings`` row per (instrument, holder)) against
the equivalent Form 4 cumulative running total + Form 3 baseline.
Emits ``def14a_drift_alerts`` rows when the absolute drift exceeds
the warning threshold so the ops monitor (#13) can render a
per-issuer reconciliation health indicator.

Three drift outcomes:

  * ``info`` — DEF 14A names a holder that has NO matching Form 4
    filer. Most common reasons: officer never traded post-baseline
    (and Form 3 isn't on file either), DEF 14A holder name is a
    name variant the matcher didn't catch (per #769 the holder→CIK
    auto-resolution is out of scope for v1; a curated mapping seed
    table is a follow-up). Either way the operator should see the
    gap.
  * ``warning`` — drift >= 5%. Likely a missed Form 4 transaction or
    a baseline mis-classification.
  * ``critical`` — drift >= 25%. Strong signal of a systematic
    coverage gap; flagged loudly so the operator triages first.

Holder-name match is exact case-insensitive equality after
normalising both sides via :func:`_normalise_name` — strips
trailing role suffixes (``", CEO"`` / ``" - Director"`` /
``" — Director"`` / ``" – Director"``). The detector deliberately
does NOT do fuzzy substring matching: ``"Ann"`` would silently
match ``"Joanne Smith"`` and ``"John Doe"`` would silently match
``"John Doe Jr"``. Variants that genuinely refer to the same
person (mid-life name changes, suffix differences) fall through
to the info-severity coverage gap, which the v2 curated holder→
filer mapping seed table will resolve.

The match (and the filer's CIK) comes from
:func:`resolve_holder_to_filer`. The shares compared come from the
filer's ``ownership_insiders_current`` Form 4 / Form 3 rows, summed
over D/I (#3883): the observation layer has already summed a filer's
trusts and holding lines where the filing's arithmetic allows it and
refused the ambiguous groups. One raw line would measure a holder
with a direct line and trusts, or several classes, against one of
them. A refused or ambiguous group makes the comparison not evaluable
(no drift, no alert) — see :func:`_filer_observed_total`.

Match accepts ``filer_cik IS NULL`` rows: legacy / backfilled
Form 4 rows can have NULL CIK and a zero-drift reconciliation on
such a row is still a real reconciliation, not a coverage gap.

Idempotent + self-clearing: re-running the detector on the same
accession promotes existing alert rows in place via UPSERT, AND
clears stale alerts when the underlying drift has since been
resolved (the detector deletes any row whose new severity is
``None``). An operator who wants to suppress an alert temporarily
should mark the source row instead of deleting from
``def14a_drift_alerts``, since the next detector run would
re-emit it.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import psycopg.rows

from app.services.holder_name_resolver import (
    normalise_name,
    resolve_holder_to_filer,
)
from app.services.ownership_rollup import (
    ADDITIVE_NATURES,
    INSIDER_DUAL_PIPELINE_DECOLLISION_SQL,
    TABLE_I_CODE_BY_NATURE,
    InsiderLineBalances,
    insider_line_balances,
    line_components,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Public dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DriftAlert:
    """One drift finding. Mirrors the table column set 1:1 so the
    detector can build the row dict directly from the dataclass."""

    instrument_id: int
    holder_name: str
    matched_filer_cik: str | None
    def14a_shares: Decimal | None
    form4_cumulative: Decimal | None
    drift_pct: Decimal | None
    severity: str  # 'info' | 'warning' | 'critical'
    accession_number: str
    as_of_date: date | None


@dataclass(frozen=True)
class DriftReport:
    """Per-run rollup. Drives the ops monitor's coverage chip and
    the run-status logging. ``alerts`` is the full set the detector
    persisted (or refreshed) on this pass."""

    holders_evaluated: int
    alerts_emitted: int
    alerts_by_severity: dict[str, int]


# ---------------------------------------------------------------------------
# Thresholds
# ---------------------------------------------------------------------------


# Drift fraction (not percent) thresholds. Stored on the alert row
# as a fraction so ``Decimal('0.05')`` = 5%; the ops monitor's UI
# multiplies by 100 for display. Issue #769's "drift > 5% surfaces
# on ops monitor" maps to >= ``WARNING_THRESHOLD``.
WARNING_THRESHOLD: Decimal = Decimal("0.05")
CRITICAL_THRESHOLD: Decimal = Decimal("0.25")

# Sentinel — DEF 14A holder rows whose ``issuer_cik`` is the
# placeholder from the ingester (#769 PR 2) for instruments without
# an ``instrument_sec_profile`` row. Skipped during detection
# because the issuer-side context is incomplete.
_CIK_MISSING_SENTINEL = "CIK-MISSING"


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _classify_severity(
    *,
    matched: bool,
    drift_pct: Decimal | None,
) -> str | None:
    """Map a (matched, drift) tuple to a severity tag, or ``None``
    when the drift is below the warning threshold AND a Form 4
    match was found.

    Returning ``None`` lets the caller skip emitting alerts for
    holders that reconcile cleanly — the alert table is intended as
    "open issues", not a full audit log of every reconciliation
    pass."""
    if not matched:
        # Holder visible on the proxy but no Form 4 match — coverage
        # gap, surfaces as info-severity.
        return "info"
    if drift_pct is None:
        return None
    if drift_pct >= CRITICAL_THRESHOLD:
        return "critical"
    if drift_pct >= WARNING_THRESHOLD:
        return "warning"
    return None


def _compute_drift_pct(
    *,
    def14a_shares: Decimal | None,
    form4_cumulative: Decimal | None,
) -> Decimal | None:
    """Compute |def14a - form4| / def14a as a Decimal fraction.

    Returns ``None`` when:
      * Either side is NULL (cannot compute).
      * ``def14a_shares == 0`` AND ``form4_cumulative == 0`` (both
        zero is a clean reconciliation, not a divide-by-zero
        failure).
      * ``def14a_shares == 0`` while ``form4_cumulative != 0`` —
        infinite drift; the detector treats this as a critical
        finding via a pinned ``Decimal('999')`` so the severity
        classifier still fires loudly. Codex pre-push review of
        the parser caught the equivalent issue with bare ``*``
        percentages — same pattern here.
    """
    if def14a_shares is None or form4_cumulative is None:
        return None
    if def14a_shares == 0:
        if form4_cumulative == 0:
            return None
        return Decimal("999")
    diff = abs(def14a_shares - form4_cumulative)
    # Saturate at the same 999 sentinel: a tiny DEF 14A figure against a
    # large Form 4 cumulative can push the ratio past NUMERIC(10,4)'s
    # 10^6 ceiling (#966 full-population seed run overflowed on dev).
    # Any drift this side of 25% is critical regardless — the magnitude
    # beyond the sentinel carries no additional signal.
    return min(diff / def14a_shares, Decimal("999"))


_normalise_name = normalise_name
_resolve_holder_match = resolve_holder_to_filer
# Keep the underscore-prefixed names for in-module callers; the
# canonical implementation now lives in
# ``app.services.holder_name_resolver`` so the ownership-rollup
# service (#789) shares the same match semantics. Codex spec review
# flagged the duplication risk before #789 landed.


@dataclass(frozen=True)
class _InstrumentInsiders:
    """One instrument's Form 4 / Form 3 ``_current`` rows plus their line balances, read once per
    instrument for every DEF 14A holder of it."""

    rows: list[dict[str, Any]]
    line_balances: InsiderLineBalances


def _read_instrument_insiders(conn: psycopg.Connection[tuple], instrument_id: int) -> _InstrumentInsiders:
    """The rows the ownership page's insiders read starts from: ``form4`` / ``form3`` winners per
    (filer, ownership nature), with the dual-pipeline de-collision applied."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            f"""
            SELECT oc.holder_cik, oc.holder_name, oc.ownership_nature, oc.source_accession, oc.shares,
                   (oc.source_document_id !~ ':(NDT|NDH):') AS nature_from_table_i
            FROM ownership_insiders_current oc
            WHERE oc.instrument_id = %(iid)s
              AND oc.source IN ('form4', 'form3')
              AND oc.shares IS NOT NULL
              AND NOT ({INSIDER_DUAL_PIPELINE_DECOLLISION_SQL})
            """,
            {"iid": instrument_id},
        )
        rows = list(cur.fetchall())
    return _InstrumentInsiders(rows=rows, line_balances=insider_line_balances(conn, instrument_id))


def _filer_observed_total(
    insiders: _InstrumentInsiders,
    *,
    matched_cik: str | None,
    holder_name: str,
) -> Decimal | None:
    """The matched filer's shares as the observation layer holds them (#3883), or ``None`` when
    they are not evaluable.

    The total is the ownership rollup's for a Form 4 / Form 3 owner
    (``ownership_rollup._source_rows_and_total``): the ``direct`` + ``indirect`` rows SUM, and a
    ``beneficial`` row (a DERA row labelled by the reporting relationship, not D/I) restates the
    same stake, so the total is the larger of that sum and the largest such row.

    The writers compute each (filer, D/I) value from the filing's lines and refuse an ambiguous
    group: a refused holding group writes nothing, a refused vehicle sum keeps its latest line. So
    the comparison is not evaluable when:

      * the filer has no row (a refused group, or no observation at all);
      * a row is one line of several its writer did not sum: its (accession, filer, D/I) has two
        or more line balances and none of the writers' sums of them equals the row
        (:func:`line_components`, as the rollup decomposes it);
      * the ``direct`` and ``indirect`` rows may be one block under two labels
        (:func:`_label_flipped`).
    """
    if matched_cik is not None:
        rows = [r for r in insiders.rows if r["holder_cik"] == matched_cik]
    else:
        normalised = normalise_name(holder_name)
        rows = [
            r for r in insiders.rows if r["holder_cik"] is None and normalise_name(str(r["holder_name"])) == normalised
        ]
    if not rows:
        return None
    for r in rows:
        code = TABLE_I_CODE_BY_NATURE.get(str(r["ownership_nature"]))
        if not (r["nature_from_table_i"] and r["holder_cik"] and code):
            continue
        lines = insiders.line_balances.get((str(r["source_accession"] or ""), str(r["holder_cik"]), code))
        if lines and len(lines) >= 2 and not line_components(lines, Decimal(r["shares"])):
            return None
    if _label_flipped(rows, insiders.line_balances):
        return None
    additive = [Decimal(r["shares"]) for r in rows if r["ownership_nature"] in ADDITIVE_NATURES]
    overlap = [Decimal(r["shares"]) for r in rows if r["ownership_nature"] not in ADDITIVE_NATURES]
    return max(sum(additive, Decimal(0)), max(overlap, default=Decimal(0)))


def _label_flipped(rows: list[dict[str, Any]], line_balances: InsiderLineBalances) -> bool:
    """Whether the filer's ``direct`` and ``indirect`` rows come from different filings, neither of
    which reports the other nature (#3883).

    Hagedorn Partnership at SMG on dev: a 2026 Form 4 reports its block as ``D`` 13,137,641, a 2024
    one as ``I`` 13,444,724. Each row is the latest of its nature, so both survive and their sum
    doubles the stake. The ownership page folds this later, in its control-group pass; here the
    comparison is skipped. Each filing must have line balances for the filer, so a dataset-only
    row (no lines read) never trips it.
    """
    by_nature = {str(r["ownership_nature"]): r for r in rows if r["nature_from_table_i"] and r["holder_cik"]}
    direct, indirect = by_nature.get("direct"), by_nature.get("indirect")
    if direct is None or indirect is None or direct["source_accession"] == indirect["source_accession"]:
        return False
    cik = str(direct["holder_cik"])
    d_acc, i_acc = str(direct["source_accession"] or ""), str(indirect["source_accession"] or "")
    if (d_acc, cik, "D") not in line_balances or (i_acc, cik, "I") not in line_balances:
        return False
    return (d_acc, cik, "I") not in line_balances and (i_acc, cik, "D") not in line_balances


def _delete_alert(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int,
    holder_name: str,
    accession_number: str,
) -> None:
    """Clear any stale alert row for a (instrument, holder,
    accession) tuple that has since reconciled cleanly. Idempotent:
    no-op when the row never existed.
    """
    conn.execute(
        """
        DELETE FROM def14a_drift_alerts
        WHERE instrument_id = %(iid)s
          AND holder_name = %(name)s
          AND accession_number = %(accession)s
        """,
        {"iid": instrument_id, "name": holder_name, "accession": accession_number},
    )


def _reconcile_alert_rows(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int | None,
) -> None:
    """One set-based DELETE converging the alert table to
    latest-accession-only rows for holders that still exist (#966).

    Covers BOTH lingering classes in one statement (review WARNING on
    the earlier per-holder DELETE-in-loop shape — 23k round trips per
    global run):

      * superseded accessions (Codex ckpt-1 HIGH) — the correlated
        subquery returns the holder's latest accession and
        ``IS DISTINCT FROM`` deletes rows minted from any other;
      * vanished/renamed holders (Codex ckpt-2 HIGH) — a rewash
        DELETE+re-INSERT can drop the holder from
        ``def14a_beneficial_holdings`` entirely, the subquery returns
        NULL, and ``IS DISTINCT FROM`` (NULL-safe) deletes the orphan.

    Scoped to the run's instrument filter; idempotent.
    """
    conn.execute(
        """
        DELETE FROM def14a_drift_alerts a
        WHERE (%(iid)s::BIGINT IS NULL OR a.instrument_id = %(iid)s::BIGINT)
          AND a.accession_number IS DISTINCT FROM (
            SELECT h.accession_number
            FROM def14a_beneficial_holdings_attributed h
            WHERE h.instrument_id = a.instrument_id
              AND h.holder_name = a.holder_name
              AND h.issuer_cik <> %(sentinel)s
              AND h.shares IS NOT NULL
            ORDER BY h.as_of_date DESC NULLS LAST, h.accession_number DESC
            LIMIT 1
          )
        """,
        {"iid": instrument_id, "sentinel": _CIK_MISSING_SENTINEL},
    )


def _upsert_alert(conn: psycopg.Connection[tuple], alert: DriftAlert) -> None:
    """Idempotent INSERT — refreshes ``detected_at`` on conflict.

    Guarded (#966 Codex ckpt-2 MED): the INSERT is conditional on the
    alert's accession still being the holder's LATEST row in
    ``def14a_beneficial_holdings`` at write time. Two detectors
    processing different accessions of the same issuer serialize per
    accession only — without the guard, a detector that read before a
    newer accession landed could re-mint a stale alert after the newer
    run's purge. With it, the stale write is a no-op in either commit
    order. The subquery mirrors ``_select_latest_def14a_holders``'s
    ordering exactly.
    """
    conn.execute(
        """
        INSERT INTO def14a_drift_alerts (
            instrument_id, holder_name, matched_filer_cik,
            def14a_shares, form4_cumulative, drift_pct,
            severity, accession_number, as_of_date
        )
        SELECT
            %(iid)s, %(name)s, %(cik)s,
            %(def14a)s, %(form4)s, %(drift)s,
            %(severity)s, %(accession)s, %(as_of)s
        WHERE %(accession)s = (
            SELECT h.accession_number
            FROM def14a_beneficial_holdings_attributed h
            WHERE h.instrument_id = %(iid)s
              AND h.holder_name = %(name)s
              AND h.issuer_cik <> %(sentinel)s
              AND h.shares IS NOT NULL
            ORDER BY h.as_of_date DESC NULLS LAST, h.accession_number DESC
            LIMIT 1
        )
        ON CONFLICT (instrument_id, holder_name, accession_number) DO UPDATE SET
            matched_filer_cik = EXCLUDED.matched_filer_cik,
            def14a_shares = EXCLUDED.def14a_shares,
            form4_cumulative = EXCLUDED.form4_cumulative,
            drift_pct = EXCLUDED.drift_pct,
            severity = EXCLUDED.severity,
            as_of_date = EXCLUDED.as_of_date,
            detected_at = NOW()
        """,
        {
            "iid": alert.instrument_id,
            "name": alert.holder_name,
            "cik": alert.matched_filer_cik,
            "def14a": alert.def14a_shares,
            "form4": alert.form4_cumulative,
            "drift": alert.drift_pct,
            "severity": alert.severity,
            "accession": alert.accession_number,
            "as_of": alert.as_of_date,
            "sentinel": _CIK_MISSING_SENTINEL,
        },
    )


# ---------------------------------------------------------------------------
# Detector entry points
# ---------------------------------------------------------------------------


def _select_latest_def14a_holders(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int | None = None,
) -> list[dict[str, Any]]:
    """Return the latest DEF 14A holder rows per (instrument,
    holder), excluding rows with the CIK-MISSING sentinel.

    DISTINCT ON (instrument_id, holder_name) keyed on
    ``as_of_date DESC`` so re-filings or amendments use the most
    recent snapshot. Rows without numeric shares (defer-to-prior-
    cover-page entries) are skipped — there's nothing to drift-
    check.

    The optional ``instrument_id`` filter uses an
    ``%(iid)s IS NULL`` short-circuit so the SQL is a fixed literal
    string (pyright's LiteralString contract) regardless of whether
    the caller passes a scoping value.
    """
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (instrument_id, holder_name)
                instrument_id, holder_name, holder_role,
                shares, accession_number, as_of_date
            FROM def14a_beneficial_holdings_attributed
            WHERE issuer_cik <> %(sentinel)s
              AND instrument_id IS NOT NULL
              AND shares IS NOT NULL
              AND (%(iid)s::BIGINT IS NULL OR instrument_id = %(iid)s::BIGINT)
            ORDER BY instrument_id, holder_name, as_of_date DESC NULLS LAST,
                     accession_number DESC
            """,
            {"sentinel": _CIK_MISSING_SENTINEL, "iid": instrument_id},
        )
        return list(cur.fetchall())


def detect_drift(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int | None = None,
) -> DriftReport:
    """Run the drift detector across DEF 14A holders.

    ``instrument_id=None`` evaluates every holder in the system;
    otherwise scopes to a single issuer (used by ad-hoc re-runs and
    PR 4's per-instrument reconciliation view).

    Caller is responsible for committing — this function writes
    via ``_upsert_alert`` but does NOT commit, so a batch
    invocation can wrap multiple runs in one transaction. Tests
    explicitly commit after each call.
    """
    holders = _select_latest_def14a_holders(conn, instrument_id=instrument_id)

    holders_evaluated = 0
    alerts_emitted = 0
    by_severity: dict[str, int] = {"info": 0, "warning": 0, "critical": 0}
    # Holders arrive ordered by instrument, so one instrument's insider read serves all of them.
    insiders_iid: int | None = None
    insiders: _InstrumentInsiders | None = None

    for row in holders:
        holders_evaluated += 1
        iid = int(row["instrument_id"])
        holder_name = str(row["holder_name"])
        def14a_shares: Decimal | None = row["shares"]
        accession = str(row["accession_number"])
        as_of: date | None = row["as_of_date"]

        # The resolver decides the match and the filer; the shares come from the filer's
        # observations, not the one raw line the resolver found (#3883).
        matched, matched_cik, _line_shares = _resolve_holder_match(conn, instrument_id=iid, holder_name=holder_name)
        form4_cumulative: Decimal | None = None
        if matched:
            if insiders is None or insiders_iid != iid:
                insiders, insiders_iid = _read_instrument_insiders(conn, iid), iid
            form4_cumulative = _filer_observed_total(insiders, matched_cik=matched_cik, holder_name=holder_name)

        drift_pct = _compute_drift_pct(def14a_shares=def14a_shares, form4_cumulative=form4_cumulative)
        severity = _classify_severity(matched=matched, drift_pct=drift_pct)
        if severity is None:
            # Reconciliation is now clean — clear any stale alert
            # row for this (instrument, holder, accession) so a
            # since-resolved finding doesn't sit in the table
            # forever. Codex pre-push review caught the prior code
            # that silently left stale rows after the underlying
            # drift was fixed.
            _delete_alert(
                conn,
                instrument_id=iid,
                holder_name=holder_name,
                accession_number=accession,
            )
            continue

        _upsert_alert(
            conn,
            DriftAlert(
                instrument_id=iid,
                holder_name=holder_name,
                matched_filer_cik=matched_cik,
                def14a_shares=def14a_shares,
                form4_cumulative=form4_cumulative,
                drift_pct=drift_pct,
                severity=severity,
                accession_number=accession,
                as_of_date=as_of,
            ),
        )
        alerts_emitted += 1
        by_severity[severity] += 1

    # Single set-based reconcile (superseded accessions + vanished
    # holders) — see _reconcile_alert_rows.
    _reconcile_alert_rows(conn, instrument_id=instrument_id)

    return DriftReport(
        holders_evaluated=holders_evaluated,
        alerts_emitted=alerts_emitted,
        alerts_by_severity=by_severity,
    )


# ---------------------------------------------------------------------------
# Reader (exposed for the ops monitor view + ad-hoc admin queries)
# ---------------------------------------------------------------------------


def iter_alerts(
    conn: psycopg.Connection[tuple],
    *,
    instrument_id: int | None = None,
    severity: str | None = None,
    limit: int = 100,
) -> Iterator[dict[str, Any]]:
    """Yield drift alert rows in detected_at-DESC order.

    ``severity`` filter accepts ``'info'`` / ``'warning'`` /
    ``'critical'`` or ``None`` for all. ``instrument_id`` scopes
    to a single issuer.
    """
    # Always pass NULL params for unspecified filters and rely on
    # ``%(param)s IS NULL`` short-circuits in the WHERE clause —
    # avoids dynamic SQL composition (which trips pyright's
    # LiteralString check) while keeping the filter logic
    # parameter-driven and SQL-injection-safe.
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            """
            SELECT alert_id, instrument_id, holder_name, matched_filer_cik,
                   def14a_shares, form4_cumulative, drift_pct, severity,
                   accession_number, as_of_date, detected_at
            FROM def14a_drift_alerts
            WHERE (%(iid)s::BIGINT IS NULL OR instrument_id = %(iid)s::BIGINT)
              AND (%(severity)s::TEXT IS NULL OR severity = %(severity)s::TEXT)
            ORDER BY detected_at DESC, alert_id DESC
            LIMIT %(limit)s
            """,
            {"iid": instrument_id, "severity": severity, "limit": limit},
        )
        for row in cur.fetchall():
            yield dict(row)
