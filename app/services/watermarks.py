"""External data watermark store (#269).

Every incremental-fetch adapter uses the same helper to remember
"what was the newest thing we saw last time from this provider."
Replaces the pattern of each job rolling its own bespoke storage.

Usage pattern:

    from app.services.watermarks import get_watermark, set_watermark

    wm = get_watermark(conn, "sec.tickers", "global")
    headers = {}
    if wm and wm.response_hash:
        headers["If-Modified-Since"] = wm.watermark  # Last-Modified value

    resp = http.get(url, headers=headers)
    if resp.status_code == 304:
        return  # nothing changed

    body_hash = sha256(resp.content).hexdigest()
    if wm and wm.response_hash == body_hash:
        return  # identical body, provider didn't serve 304 (e.g. FMP)

    # Do the work — upsert / ingest
    ...

    set_watermark(
        conn,
        source="sec.tickers",
        key="global",
        watermark=resp.headers.get("Last-Modified", ""),
        watermark_at=parse_http_date(resp.headers.get("Last-Modified")),
        response_hash=body_hash,
    )

The ``source`` identifier is a stable short string — one per
"data source under a specific fetch contract." Document new sources
in docs/superpowers/plans/2026-04-17-lightweight-etl-audit.md so
future adapters reuse names rather than inventing variants.

The ``watermark`` value is opaque to this module. Callers interpret
it (ETag string, accession_number, ISO date) in their own domain.
This module is pure key-value storage.

Source-key namespaces in use
============================

The ``source`` identifier is a stable short string. To avoid silent
semantic collisions when one endpoint is read by two distinct fetch
contracts (e.g. SEC submissions.json is read by BOTH the master-index
planner — which stores "top accession seen" — AND by the per-CIK
poll — which stores the HTTP ``Last-Modified`` header), every
distinct-semantics consumer uses its OWN source name.

Current namespaces:

* ``sec.tickers`` / ``global``                       — company_tickers.json
  watermark stores HTTP ``Last-Modified``; ``response_hash`` carries
  sha256 of body for secondary dedup on FMP-style providers.
* ``companies_house.filing-history-stream`` / ``global`` — opaque Companies
  House Streaming API ``timepoint``; written in the same transaction as each
  filing event. ``companies_house.filing-backfill`` / ``<instrument_id>`` —
  terminal marker that REST history backfill ran for that instrument; the
  stream clears them all after a 416 cursor reset to close the gap.
* ``sec.master-index`` / ``<YYYY-MM-DD>``            — daily master.idx.
* ``sec.submissions`` / ``<cik>``                    — stores TOP ACCESSION
  observed (NOT Last-Modified). Read by the master-index planner at
  ``app/services/fundamentals/__init__.py:2030`` to decide whether a
  cik needs a refresh fetch. DO NOT REUSE this key for HTTP conditional-
  GET — the semantics are different and a write under one contract
  would corrupt the other.
* ``sec.last_modified.<endpoint>`` / ``<cik or page_name>``  — DEDICATED
  namespace for HTTP ``If-Modified-Since`` / ``Last-Modified`` round-
  tripping. ``watermark`` holds the literal Last-Modified string the
  server returned (sent verbatim back as If-Modified-Since next tick).
  Item 7 of ``docs/proposals/etl/run-8-readiness-fixes.md``:
    * ``sec.last_modified.per_cik_poll`` — per-CIK submissions.json
      poll at ``app/jobs/sec_per_cik_poll.py``. Key =
      ``<10-digit cik>:<manifest source>`` (#3110). ⚠ It was the bare CIK,
      which was wrong for the same reason ``sec.submissions`` must not be
      reused here: ``submissions.json`` is an ENTITY-wide response but the
      poll parses only ONE source out of it, so a CIK-wide validator let
      source A's fetch certify source B as current without B's filings ever
      being examined. **The key must describe what was PROCESSED, not what
      was fetched.**
      ⚠⚠ Nothing was migrated because there was nothing to migrate: this
      namespace held **zero rows** across 1,949 poll runs since 2026-06-03.
      ``data.sec.gov`` JSON APIs send NO ``Last-Modified`` and NO ``ETag``
      (measured 2026-09-16 on submissions + companyfacts), so the watermark
      can never be written and the conditional-GET path is INERT in
      production. See ``.claude/skills/data-sources/sec-edgar.md`` §1.
    * ``sec.last_modified.submissions_files`` — secondary submissions
      page walker at ``app/services/sec_submissions_files_walk.py``.
      Key = ``<cik>:<page_name>``.
* ``sec.13f.filer-directory`` / ``<quarter>``        — discovery sweep.
* ``companies_house.filing-history-stream`` / ``global`` — Streaming API
  filing-history cursor. ``watermark`` is the opaque stream ``timepoint``;
  the bounded scheduled consumer in ``app.services.companies_house_stream``
  commits it with each filing-event write. Never share the REST credential
  with this contract: the Streaming API uses its own key.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg.pq import TransactionStatus


@dataclass(frozen=True)
class Watermark:
    """Snapshot of a stored watermark row."""

    source: str
    key: str
    watermark: str
    watermark_at: datetime | None
    fetched_at: datetime
    response_hash: str | None


def get_watermark(
    conn: psycopg.Connection,  # type: ignore[type-arg]
    source: str,
    key: str,
) -> Watermark | None:
    """Return the stored watermark row for (source, key), or None if
    no watermark has ever been recorded.

    None return is a hot-path signal to the caller: "no prior state,
    do full backfill instead of incremental fetch." Do not treat
    a missing row as an error.
    """
    row = conn.execute(
        """
        SELECT source, key, watermark, watermark_at, fetched_at, response_hash
        FROM external_data_watermarks
        WHERE source = %s AND key = %s
        """,
        (source, key),
    ).fetchone()
    if row is None:
        return None
    return Watermark(
        source=row[0],
        key=row[1],
        watermark=row[2],
        watermark_at=row[3],
        fetched_at=row[4],
        response_hash=row[5],
    )


def set_watermark(
    conn: psycopg.Connection,  # type: ignore[type-arg]
    *,
    source: str,
    key: str,
    watermark: str,
    watermark_at: datetime | None = None,
    response_hash: str | None = None,
) -> None:
    """Upsert the watermark row for (source, key).

    Callers MUST invoke this inside their own transaction. The watermark
    write and the actual data upsert must land atomically — a crash
    mid-ingest that committed the watermark but not the data would
    cause the next run to skip work that was never finished.

    Enforced at runtime: raises RuntimeError if the connection is not
    currently in an open transaction (INTRANS status). Autocommit
    connections and idle connections both fail the check. This turns
    a silent correctness hazard into a loud boot-time signal.
    """
    status = conn.info.transaction_status
    if status != TransactionStatus.INTRANS:
        # INTRANS is the ONLY valid status. All other values fail:
        #   IDLE     — autocommit or no transaction opened
        #   UNKNOWN  — connection broken / closed
        #   ACTIVE   — a command is currently executing (bug: should not reach here)
        #   INERROR  — transaction is aborted; any write would raise
        #              "current transaction is aborted" — surface the
        #              true cause up front instead.
        if status == TransactionStatus.INERROR:
            detail = "transaction is in error state — rollback before retrying"
        else:
            detail = "wrap this call in `with conn.transaction():` along with the data write"
        raise RuntimeError(
            f"set_watermark must be called inside an open transaction "
            f"(got TransactionStatus={status}). The watermark write and "
            f"the data upsert must be atomic — otherwise a crash between "
            f"them leaves the watermark ahead of the data. {detail}."
        )
    conn.execute(
        """
        INSERT INTO external_data_watermarks (
            source, key, watermark, watermark_at, response_hash, fetched_at
        )
        VALUES (%s, %s, %s, %s, %s, NOW())
        ON CONFLICT (source, key) DO UPDATE SET
            watermark      = EXCLUDED.watermark,
            watermark_at   = EXCLUDED.watermark_at,
            response_hash  = EXCLUDED.response_hash,
            fetched_at     = EXCLUDED.fetched_at
        """,
        (source, key, watermark, watermark_at, response_hash),
    )


def list_keys(
    conn: psycopg.Connection,  # type: ignore[type-arg]
    source: str,
) -> list[str]:
    """Return all stored keys for ``source``. Used by adapters to
    enumerate "entities we have a prior watermark for" — typically
    CIKs that have been seen at least once — vs entities still
    needing initial backfill."""
    rows = conn.execute(
        "SELECT key FROM external_data_watermarks WHERE source = %s ORDER BY key",
        (source,),
    ).fetchall()
    return [r[0] for r in rows]


def delete_watermark(
    conn: psycopg.Connection,  # type: ignore[type-arg]
    source: str,
    key: str | None = None,
) -> None:
    """Delete the watermark row for (source, key), or every row of ``source``
    when ``key`` is None.

    Callers MUST invoke this inside their own transaction when the delete has
    to land atomically with other writes.
    """
    if key is None:
        conn.execute("DELETE FROM external_data_watermarks WHERE source = %s", (source,))
    else:
        conn.execute("DELETE FROM external_data_watermarks WHERE source = %s AND key = %s", (source, key))
