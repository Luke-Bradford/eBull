"""#2351 M3 — store DEF 14A Item 403 lines at (holder, class) grain and bind them to instruments.

``def14a_beneficial_holdings`` keeps one row per (accession, holder) and the ingest fans it
out to every instrument sharing the issuer CIK, so a holder's other class lines had nowhere
to go. This module stores every class-grain line the M1 extractor locates
(``def14a_item403_class_lines``) and, per legacy row, the M2 decision
(``def14a_binding.decide_row``): only ``withhold`` and ``rebind`` are stored
(``def14a_class_bindings``). The ``*_attributed`` views (sql/527) apply them, so readers
change nothing. keep / confirmed is the absence of a row: the legacy exposure.

Source rule: Item 403(a)/(b) (17 CFR 229.403) — amount and percent are figures of the class
in column 1, *Title of class*. No published rule maps a proxy's class wording to a
registered class; the binding is fixed by construction and frozen by
``BINDING_RULE_VERSION`` (stored on every row). The line store's cache is keyed on the body's
SHA-256 and ``EXTRACTOR_VERSION``: change M1's output and bump it.

Spec: docs/proposals/ownership/2026-09-24-2351-def14a-class-grain-model.md (M3),
docs/proposals/ownership/2026-09-24-2351-m2-binding.md.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any, Final

import psycopg

from app.services.def14a_binding import (
    BINDING_RULE_VERSION,
    Decision,
    Identity,
    common_identity,
    decide_row,
    line_evidence,
)
from app.services.def14a_drift import detect_drift
from app.services.def14a_item403_lines import AmountCell, Item403Line, item403_lines
from app.services.def14a_recipients import (
    REASON_NON_COMMON_SIBLING,
    REASON_OTHER_COVER,
    Cover,
    Desired,
    FetchText,
    RunReport,
    Sibling,
    resolve_cover,
)
from app.services.ownership_observations import refresh_def14a_current, refresh_esop_current
from app.services.raw_payload_retention import verified_body

logger = logging.getLogger(__name__)

# Bump when ``item403_lines`` output changes: it invalidates every cached body.
EXTRACTOR_VERSION: Final = 1
_SLICE2_REASONS: Final = (REASON_NON_COMMON_SIBLING, REASON_OTHER_COVER)
_LEDGER_REASON_INDEX: Final = 3  # compute_desired's ledger tuple: (instrument, accession, cik, reason, ...)

BindingKey = tuple[int, str, str]  # (instrument_id, accession_number, holder_name)


# ---------------------------------------------------------------------------
# Line store
# ---------------------------------------------------------------------------


def _cell_json(c: AmountCell) -> dict[str, Any]:
    return {
        "first_column": c.first_column,
        "captions": list(c.captions),
        "interior": list(c.interior),
        "raw_text": c.raw_text,
        "shares": None if c.shares is None else str(c.shares),
        "percent": None if c.percent is None else str(c.percent),
    }


def _cell_from_json(d: dict[str, Any]) -> AmountCell:
    return AmountCell(
        first_column=int(d["first_column"]),
        captions=tuple(d["captions"]),
        interior=tuple(d["interior"]),
        raw_text=str(d["raw_text"]),
        shares=None if d["shares"] is None else Decimal(d["shares"]),
        percent=None if d["percent"] is None else Decimal(d["percent"]),
    )


def _line_row(accession: str, sha: str, ln: Item403Line, ordinal: int = 0) -> tuple[Any, ...]:
    return (
        accession,
        ln.holder_name,
        ln.table_ordinal,
        ln.grid_row,
        ordinal,
        ln.holder_role,
        ln.continuation,
        list(ln.row_class_cells),
        ln.section_label,
        sorted(ln.group_evidence),
        ln.class_state,
        json.dumps([_cell_json(c) for c in ln.amount_cells]),
        sha,
        EXTRACTOR_VERSION,
    )


def _stored_lines(conn: psycopg.Connection[Any], accession: str) -> list[Item403Line]:
    rows = conn.execute(
        """
        SELECT holder_name, holder_role, table_ordinal, grid_row, continuation, row_class_cells,
               section_label, group_evidence, class_state, amount_cells
          FROM def14a_item403_class_lines
         WHERE accession_number = %s
         ORDER BY table_ordinal, grid_row, line_ordinal, holder_name
        """,
        (accession,),
    ).fetchall()
    return [
        Item403Line(
            holder_name=str(r[0]),
            holder_role=None if r[1] is None else str(r[1]),
            table_ordinal=int(r[2]),
            grid_row=int(r[3]),
            continuation=bool(r[4]),
            row_class_cells=tuple(r[5]),
            section_label=None if r[6] is None else str(r[6]),
            group_evidence=frozenset(r[7]),
            amount_cells=tuple(_cell_from_json(c) for c in r[9]),
            class_state=str(r[8]),
        )
        for r in rows
    ]


@dataclass
class BodyLines:
    """One accession's lines. ``lines is None`` with ``available``: the body was read but
    M1 reported an error, so every row abstains. ``available=False``: not readable now, so
    the accession's stored bindings are kept."""

    available: bool
    lines: list[Item403Line] | None = None


def _current_sha(conn: psycopg.Connection[Any], accession: str) -> str | None:
    """The body's SHA-256 without fetching: a retained payload is hashed in SQL, a swept
    one carries its recorded hash."""
    row = conn.execute(
        """
        SELECT CASE WHEN payload IS NOT NULL
                    THEN encode(sha256(convert_to(payload, 'UTF8')), 'hex')
                    ELSE payload_sha256 END
          FROM filing_raw_documents
         WHERE accession_number = %s AND document_kind = 'def14a_body'
        """,
        (accession,),
    ).fetchone()
    return None if row is None or row[0] is None else str(row[0])


def load_body_lines(conn: psycopg.Connection[Any], accession: str, fetch_text: FetchText) -> BodyLines:
    """The accession's M1 lines, from the store when its body hash is unchanged, else
    extracted from the verified body and stored. Nothing unreadable is stored."""
    sha = _current_sha(conn, accession)
    if sha is not None:
        cached = conn.execute(
            """
            SELECT has_errors FROM def14a_class_line_bodies
             WHERE accession_number = %s AND body_sha256 = %s AND extractor_version = %s
            """,
            (accession, sha, EXTRACTOR_VERSION),
        ).fetchone()
        if cached is not None:
            return BodyLines(True, None if cached[0] else _stored_lines(conn, accession))
    body = verified_body(conn, accession_number=accession, document_kind="def14a_body", fetch_text=fetch_text)
    if body.text is None or body.sha256 is None:
        # No raw row / an index URL is a body that never existed: abstain, retrying changes nothing.
        return BodyLines(True, None) if body.reason in ("no_row", "index_url") else BodyLines(False)
    try:
        ext = item403_lines(body.text)
        errors = bool(ext.errors)
        lines = ext.lines
    except Exception:
        logger.exception("def14a_class_bindings: M1 failed for %s", accession)
        errors, lines = True, []
    with conn.transaction():
        conn.execute("DELETE FROM def14a_item403_class_lines WHERE accession_number = %s", (accession,))
        if not errors:
            ordinals: dict[tuple[str, int, int], int] = defaultdict(int)
            for ln in lines:
                slot = (ln.holder_name, ln.table_ordinal, ln.grid_row)
                ordinal = ordinals[slot]
                ordinals[slot] += 1
                conn.execute(
                    """
                    INSERT INTO def14a_item403_class_lines (
                        accession_number, holder_name, table_ordinal, grid_row, line_ordinal, holder_role,
                        continuation,
                        row_class_cells, section_label, group_evidence, class_state, amount_cells,
                        body_sha256, rule_version)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)
                    """,
                    _line_row(accession, body.sha256, ln, ordinal),
                )
        conn.execute(
            """
            INSERT INTO def14a_class_line_bodies
                (accession_number, body_sha256, extractor_version, line_count, has_errors)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (accession_number) DO UPDATE SET
                body_sha256 = EXCLUDED.body_sha256, extractor_version = EXCLUDED.extractor_version,
                line_count = EXCLUDED.line_count, has_errors = EXCLUDED.has_errors, computed_at = now()
            """,
            (accession, body.sha256, EXTRACTOR_VERSION, 0 if errors else len(lines), errors),
        )
    return BodyLines(True, None if errors else lines)


# ---------------------------------------------------------------------------
# Decisions
# ---------------------------------------------------------------------------


def _has_class_evidence(lines: list[Item403Line]) -> bool:
    return any(t.startswith(("class:", "series:")) or t == "preferred" for ln in lines for t in line_evidence(ln))


def binding_row(
    *,
    instrument_id: int,
    accession: str,
    holder: str,
    issuer_cik: str,
    decision: Decision,
    cover: Cover | None,
    identity: Identity | None,
    lines: list[Item403Line],
) -> tuple[Any, ...] | None:
    """The ledger row for a decision that changes exposure, else None (keep / confirmed)."""
    if decision.outcome not in ("withhold", "rebind"):
        return None
    used = set(decision.lines)
    evidence = {
        "reason": decision.reason,
        "identity": None if identity is None else [identity.designator, identity.title],
        "lines": [
            {
                "table_ordinal": ln.table_ordinal,
                "grid_row": ln.grid_row,
                "group_evidence": sorted(line_evidence(ln)),
                "first_columns": [c.first_column for c in ln.amount_cells],
            }
            for ln in lines
            if (ln.table_ordinal, ln.grid_row) in used
        ],
    }
    return (
        instrument_id,
        accession,
        holder,
        issuer_cik,
        decision.outcome,
        decision.reason,
        decision.shares if decision.outcome == "rebind" else None,
        BINDING_RULE_VERSION,
        None if cover is None else cover.accession,
        None if identity is None else identity.title,
        json.dumps(evidence, sort_keys=True),
    )


@dataclass
class BindingReport:
    accessions: int = 0
    accessions_unavailable: int = 0
    accessions_blocked: int = 0
    inserted: int = 0
    updated: int = 0
    deleted: int = 0
    instruments_refreshed: int = 0
    instruments_failed: list[int] = field(default_factory=list)


@dataclass
class _Legacy:
    instrument_id: int
    accession: str
    holder: str
    shares: Decimal | None


@dataclass
class DesiredBindings:
    rows: dict[BindingKey, tuple[Any, ...]] = field(default_factory=dict)
    # Stored bindings of these accessions / instruments are never deleted this run.
    keep_accessions: set[str] = field(default_factory=set)
    keep_pairs: set[tuple[int, str]] = field(default_factory=set)
    keep_instruments: set[int] = field(default_factory=set)


def _population(conn: psycopg.Connection[Any]) -> tuple[dict[int, str], dict[str, list[Sibling]]]:
    """Instrument → its single sec CIK, and CIK → siblings. An instrument with zero or
    several sec CIKs has no siblings and abstains (spec: abstained:cik)."""
    rows = conn.execute(
        """
        SELECT e.instrument_id, min(e.identifier_value), i.symbol
          FROM external_identifiers e JOIN instruments i USING (instrument_id)
         WHERE e.provider = 'sec' AND e.identifier_type = 'cik'
         GROUP BY e.instrument_id, i.symbol
        HAVING count(DISTINCT e.identifier_value) = 1
         ORDER BY 1
        """
    ).fetchall()
    cik_of: dict[int, str] = {}
    siblings: dict[str, list[Sibling]] = defaultdict(list)
    for iid, cik, symbol in rows:
        cik_of[int(iid)] = str(cik)
        siblings[str(cik)].append(Sibling(instrument_id=int(iid), symbol=str(symbol)))
    return cik_of, siblings


def compute_bindings(
    conn: psycopg.Connection[Any], fetch_text: FetchText, desired: Desired, report: BindingReport
) -> DesiredBindings:
    """One decision per legacy row (spec steps 1-7); only exposure-changing ones are kept."""
    out = DesiredBindings()
    cik_of, siblings_of = _population(conn)
    legacy = [
        _Legacy(int(i), str(a), str(h), None if s is None else Decimal(s))
        for i, a, h, s in conn.execute(
            "SELECT instrument_id, accession_number, holder_name, shares FROM def14a_beneficial_holdings"
        ).fetchall()
    ]
    dates: dict[str, date | None] = dict(
        conn.execute(
            """
            SELECT provider_filing_id, min(filing_date) FROM filing_events
             WHERE provider = 'sec' AND provider_filing_id = ANY(%s) GROUP BY 1
            """,
            (sorted({r.accession for r in legacy}),),
        ).fetchall()
    )
    slice2 = {k for k, row in desired.accessions.items() if row[_LEDGER_REASON_INDEX] in _SLICE2_REASONS}
    by_accession: dict[str, list[_Legacy]] = defaultdict(list)
    for r in legacy:
        by_accession[r.accession].append(r)

    for accession, rows in sorted(by_accession.items()):
        report.accessions += 1
        pending = [
            r
            for r in rows
            if r.instrument_id in cik_of
            and (r.instrument_id, accession) not in slice2
            and r.instrument_id not in desired.keep_instruments
            and (r.instrument_id, accession) not in desired.keep
        ]
        out.keep_instruments |= desired.keep_instruments & {r.instrument_id for r in rows}
        out.keep_pairs |= {(r.instrument_id, accession) for r in rows if (r.instrument_id, accession) in desired.keep}
        if not pending:
            continue
        body = load_body_lines(conn, accession, fetch_text)
        if not body.available:
            report.accessions_unavailable += 1
            out.keep_accessions.add(accession)
            continue
        if body.lines is None or not _has_class_evidence(body.lines):
            continue  # abstained:body / abstained:no_class_evidence — no exposure change
        by_cik: dict[str, list[_Legacy]] = defaultdict(list)
        for r in pending:
            by_cik[cik_of[r.instrument_id]].append(r)
        for cik, cik_rows in by_cik.items():
            sibs = siblings_of[cik]
            proxy_date = dates.get(accession)
            if proxy_date is None:
                report.accessions_blocked += 1
                out.keep_pairs |= {(r.instrument_id, accession) for r in cik_rows}
                continue
            res = resolve_cover(
                conn, fetch_text, issuer_cik=cik, sibling_ids=[s.instrument_id for s in sibs], proxy_date=proxy_date
            )
            if res.unresolved:
                report.accessions_blocked += 1
                out.keep_pairs |= {(r.instrument_id, accession) for r in cik_rows}
                continue
            if res.cover is None:
                continue  # abstained:no_cover
            by_holder: dict[str, list[Item403Line]] = defaultdict(list)
            for ln in body.lines:
                by_holder[ln.holder_name].append(ln)
            for r in cik_rows:
                me = next(s for s in sibs if s.instrument_id == r.instrument_id)
                identity = common_identity(me, sibs, res.cover)
                if not isinstance(identity, Identity):
                    continue  # abstained:identity
                held = by_holder.get(r.holder, [])
                decision = decide_row(legacy_shares=r.shares, identity=identity, lines=held)
                row = binding_row(
                    instrument_id=r.instrument_id,
                    accession=accession,
                    holder=r.holder,
                    issuer_cik=cik,
                    decision=decision,
                    cover=res.cover,
                    identity=identity,
                    lines=held,
                )
                if row is not None:
                    out.rows[(r.instrument_id, accession, r.holder)] = row
    return out


# ---------------------------------------------------------------------------
# Apply
# ---------------------------------------------------------------------------

_COLS: Final = (
    "instrument_id, accession_number, holder_name, issuer_cik, outcome, reason, rebound_shares, "
    "rule_version, cover_accession, cover_title, evidence"
)


def _stored(conn: psycopg.Connection[Any]) -> dict[BindingKey, tuple[Any, ...]]:
    rows = conn.execute(f"SELECT {_COLS} FROM def14a_class_bindings").fetchall()  # noqa: S608 — constant column list
    out: dict[BindingKey, tuple[Any, ...]] = {}
    for r in rows:
        evidence = json.dumps(r[10], sort_keys=True) if not isinstance(r[10], str) else r[10]
        out[(int(r[0]), str(r[1]), str(r[2]))] = (*r[:10], evidence)
    return out


def _same(stored: tuple[Any, ...], want: tuple[Any, ...]) -> bool:
    return json.loads(stored[10]) == json.loads(want[10]) and stored[:10] == want[:10]


def _apply_instrument(
    conn: psycopg.Connection[Any],
    instrument_id: int,
    *,
    upserts: list[tuple[Any, ...]],
    deletes: list[tuple[str, str]],
) -> None:
    with conn.transaction():
        for accession, holder in deletes:
            conn.execute(
                "DELETE FROM def14a_class_bindings WHERE instrument_id = %s AND accession_number = %s"
                " AND holder_name = %s",
                (instrument_id, accession, holder),
            )
        for row in upserts:
            conn.execute(
                f"""
                INSERT INTO def14a_class_bindings ({_COLS})
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (instrument_id, accession_number, holder_name) DO UPDATE SET
                    issuer_cik = EXCLUDED.issuer_cik, outcome = EXCLUDED.outcome, reason = EXCLUDED.reason,
                    rebound_shares = EXCLUDED.rebound_shares, rule_version = EXCLUDED.rule_version,
                    cover_accession = EXCLUDED.cover_accession, cover_title = EXCLUDED.cover_title,
                    evidence = EXCLUDED.evidence
                """,  # noqa: S608 — constant column list
                row,
            )
        refresh_def14a_current(conn, instrument_id=instrument_id)
        refresh_esop_current(conn, instrument_id=instrument_id)
        detect_drift(conn, instrument_id=instrument_id)


def run_class_bindings(conn: psycopg.Connection[Any], fetch_text: FetchText, desired: Desired) -> BindingReport:
    """Recompute every binding, diff against the ledger, apply per instrument.

    ``desired`` is the suppression run's ``compute_desired`` result: its blocked sets and
    slice 2 / 2b rows are the shipped decisions this run builds on. ``conn`` must be
    autocommit: each line-store write and per-instrument apply commits on its own.
    """
    report = BindingReport()
    want = compute_bindings(conn, fetch_text, desired, report)
    stored = _stored(conn)
    per_instrument: dict[int, tuple[list[tuple[Any, ...]], list[tuple[str, str]]]] = {}

    def slot(iid: int) -> tuple[list[tuple[Any, ...]], list[tuple[str, str]]]:
        return per_instrument.setdefault(iid, ([], []))

    for key, row in want.rows.items():
        if key not in stored:
            slot(key[0])[0].append(row)
            report.inserted += 1
        elif not _same(stored[key], row):
            slot(key[0])[0].append(row)
            report.updated += 1
    for key in stored:
        iid, accession, holder = key
        if (
            key not in want.rows
            and accession not in want.keep_accessions
            and (iid, accession) not in want.keep_pairs
            and iid not in want.keep_instruments
        ):
            slot(iid)[1].append((accession, holder))
            report.deleted += 1
    for iid, (upserts, deletes) in sorted(per_instrument.items()):
        try:
            _apply_instrument(conn, iid, upserts=upserts, deletes=deletes)
            report.instruments_refreshed += 1
        except Exception:
            logger.exception("def14a_class_bindings: apply failed for instrument %d", iid)
            report.instruments_failed.append(iid)
    return report


def run_with_desired(conn: psycopg.Connection[Any], fetch_text: FetchText, report: RunReport) -> BindingReport:
    """Job entry after the suppression run: its ``desired`` feeds the shared blocked sets."""
    if report.desired is None:
        return BindingReport()
    return run_class_bindings(conn, fetch_text, report.desired)
