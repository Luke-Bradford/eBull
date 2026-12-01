"""Pure SEC submissions.json reader for the freshness scheduler (#866).

Issue #866 / spec §"#865 — submissions.json + daily-index readers"
(``docs/superpowers/specs/2026-05-04-etl-coverage-model.md``).

Distinct from the ``sec_edgar.SecFilingsProvider.fetch_submissions``
helper: this module is the small purely-functional surface the
freshness scheduler (#869 worker, #870 per-CIK polling, #871 first-
install drain) calls. The legacy provider still owns the FilingsProvider
contract for the operator filings UI; this layer is the new ETL plumbing.

The function the worker calls is ``check_freshness``:

    delta = check_freshness(
        http_get,
        cik="0000320193",
        last_known_filing_id="0000320193-25-000142",
        sources={"sec_form4", "sec_def14a"},
    )

``http_get`` is any callable ``(url, headers) -> tuple[int, bytes]`` so
the module is HTTP-client-agnostic — tests pass a fake; production
passes a wrapper around ``ResilientClient``.

Codex review v2 finding 7: ``check_freshness`` takes
``last_known_filing_id`` as an explicit arg. The provider stays pure;
the scheduler handles the DB lookup of the watermark.

submissions.json shape (truncated):

    {
      "cik": "320193",
      "filings": {
        "recent": {
          "accessionNumber": ["0000320193-26-000001", ...],
          "filingDate":      ["2026-01-15", ...],
          "form":            ["8-K", ...],
          "acceptanceDateTime": ["2026-01-15T16:30:00.000Z", ...],
          "primaryDocument": ["0000320193-26-000001-index.htm", ...]
        },
        "files": [
          { "name": "CIK0000320193-submissions-001.json",
            "filingFrom": "...", "filingTo": "..." }
        ]
      }
    }

The ``recent`` block carries the most-recent ~1000 accessions inline.
Older filings live in the secondary pages named in ``files[]``;
first-install / targeted-rebuild paths follow those pages.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any

from app.services.sec_manifest import (
    ManifestSource,
    is_amendment_form,
    map_form_to_source,
)

logger = logging.getLogger(__name__)


HttpGet = Callable[[str, dict[str, str]], tuple[int, bytes]]
"""HTTP getter: ``(url, headers) -> (status, body)``. Implementations
must respect the SEC 10 req/s fair-use cap externally — this module
makes no rate-limiting assumptions."""


HttpGetWithMeta = Callable[[str, dict[str, str]], tuple[int, bytes, "str | None"]]
"""Extended HTTP getter: ``(url, headers) -> (status, body, last_modified)``.

Item 7 of ``docs/proposals/etl/run-8-readiness-fixes.md`` (conditional-
GET via If-Modified-Since). The legacy ``HttpGet`` discards response
headers — fine for the unconditional fetch path, but not for callers
that need to round-trip the ``Last-Modified`` header into
``external_data_watermarks`` and re-send it as ``If-Modified-Since``
next tick. ``HttpGetWithMeta`` adds the third tuple element so the
job-level conditional-GET wrapper can drive the SEC 10 req/s budget
toward 304-skip on unchanged payloads.
"""


@dataclass(frozen=True)
class FilingIndexRow:
    """One discovered filing — minimal shape carried across the
    discovery layer (submissions.json, daily-index, getcurrent feed).
    Maps cleanly into ``record_manifest_entry`` kwargs."""

    accession_number: str
    cik: str
    form: str
    source: ManifestSource | None
    # ``None`` when the form is not in the manifest source set
    # (e.g. ``S-1``, ``CORRESP``); discovery layer can skip these.
    filed_at: datetime
    # No ``accepted_at`` (#3714): the submissions JSON / Atom acceptance moves by the ET offset between captures,
    # so ``sec_filing_manifest.accepted_at`` is written from the EDGAR header only (``sec_acceptance_refill``).
    primary_document_url: str | None
    is_amendment: bool
    # #3869: EDGAR's published Date Filed (submissions ``filingDate``, the index "Date Filed" column, the Atom
    # summary's ``Filed:``). ``filed_at`` keeps its mixed meaning; this is the date-only value, NULL when the
    # surface gave none or it did not parse. Never derived from an acceptance instant.
    filing_date: date | None = None


@dataclass(frozen=True)
class FreshnessDelta:
    """Result of a per-CIK freshness check.

    ``new_filings`` are accessions strictly newer than
    ``last_known_filing_id`` (or all when watermark is None / not in
    response). ``has_more_in_files`` is true when SEC's submissions.json
    paginates older filings into ``files[]`` — meaningful for
    first-install / rebuild paths only.

    ``files_pages`` carries the names of those secondary pages
    extracted from the same primary fetch. Callers (#936 rebuild)
    walk these without re-issuing the primary request — pre-#959
    rewrite, ``_walk_secondary_pages`` re-fetched the primary CIK
    JSON purely to read ``filings.files[]`` again, doubling the
    request count + creating a new failure mode."""

    cik: str
    new_filings: list[FilingIndexRow]
    last_filed_at: datetime | None
    has_more_in_files: bool
    files_pages: list[str] = field(default_factory=list)
    # Item 7 (#1233 run-8-readiness): conditional-GET fields. Default to
    # "unconditional path" semantics so all existing callers see no
    # behaviour change — ``not_modified=False`` + ``last_modified=None``.
    # ``check_freshness_conditional`` populates these when the caller
    # opts into the conditional path.
    not_modified: bool = False
    last_modified: str | None = None


def _zero_pad_cik(cik: str) -> str:
    """SEC submissions.json paths use 10-digit zero-padded CIK."""
    return cik.zfill(10)


def _parse_filed_at(filing_date: str, accepted: str | None) -> datetime:
    """Pick the most precise filing timestamp available.

    Prefer ``acceptanceDateTime`` (carries time-of-day in UTC) over
    ``filingDate`` (date-only). When only the date is available we
    anchor to 00:00 UTC — the freshness scheduler's cadence ceilings
    swallow the ~24h imprecision."""
    if accepted:
        # SEC emits ISO-ish strings; tolerate a trailing 'Z'.
        s = accepted.rstrip("Z")
        return datetime.fromisoformat(s).replace(tzinfo=UTC)
    return datetime.fromisoformat(filing_date).replace(tzinfo=UTC)


def _parse_filing_date(filing_date: str) -> date | None:
    """#3869: ``filingDate`` as a date, or None when it is not an ISO date."""
    try:
        return date.fromisoformat(filing_date)
    except ValueError:
        return None


def parse_submissions_page(
    body: dict[str, Any] | bytes | str,
    *,
    cik: str,
) -> tuple[list[FilingIndexRow], bool]:
    """Parse one submissions.json page (either the primary ``recent``
    block or a ``files[]`` secondary page) into rows.

    Both shapes carry the same parallel arrays — accessionNumber +
    filingDate + form + acceptanceDateTime + primaryDocument — so the
    pagination layer can call this per page without re-fetching.

    Returns ``(rows, has_more_in_files)``. ``has_more_in_files`` is
    only ever true on the primary page; secondary pages always return
    False.
    """
    if isinstance(body, (bytes, str)):
        payload: dict[str, Any] = json.loads(body)
    else:
        payload = body

    # Two valid shapes (Codex pre-push review #866):
    # 1. Primary page (``data.sec.gov/submissions/CIKNNN.json``):
    #    top-level dict with ``filings.recent`` carrying the parallel
    #    arrays + optional ``filings.files[]`` for older pages.
    # 2. Secondary page (``CIKNNN-submissions-NNN.json``): parallel
    #    arrays at the TOP level — no wrapping ``filings.recent``.
    # Detect whichever shape is present so first-install / rebuild
    # pagination doesn't silently drop older filings.
    if "accessionNumber" in payload:
        recent: dict[str, Any] = payload
        filings: dict[str, Any] = {}
    else:
        filings = payload.get("filings", {}) or {}
        recent = filings.get("recent", {}) or {}

    accessions: list[str] = recent.get("accessionNumber") or []
    filing_dates: list[str] = recent.get("filingDate") or []
    forms: list[str] = recent.get("form") or []
    accepted: list[str] = recent.get("acceptanceDateTime") or []
    primary_docs: list[str] = recent.get("primaryDocument") or []

    cik_padded = _zero_pad_cik(cik)
    rows: list[FilingIndexRow] = []
    for i, accession in enumerate(accessions):
        if not accession:
            continue
        form = (forms[i] if i < len(forms) else "").strip()
        if not form:
            continue
        filing_date = (filing_dates[i] if i < len(filing_dates) else "").strip()
        if not filing_date:
            continue
        accepted_str = (accepted[i] if i < len(accepted) else None) or None
        primary_doc = (primary_docs[i] if i < len(primary_docs) else None) or None
        primary_url: str | None = None
        if primary_doc:
            stripped_acc = accession.replace("-", "")
            primary_url = f"https://www.sec.gov/Archives/edgar/data/{int(cik_padded)}/{stripped_acc}/{primary_doc}"

        rows.append(
            FilingIndexRow(
                accession_number=accession,
                cik=cik_padded,
                form=form,
                source=map_form_to_source(form),
                filed_at=_parse_filed_at(filing_date, accepted_str),
                primary_document_url=primary_url,
                is_amendment=is_amendment_form(form),
                filing_date=_parse_filing_date(filing_date),
            )
        )

    has_more = bool(filings.get("files") or [])
    return rows, has_more


def select_new_filings(
    rows: Sequence[FilingIndexRow],
    *,
    sources: Iterable[ManifestSource] | None,
    last_known_filing_id: str | None,
) -> tuple[list[FilingIndexRow], datetime | None]:
    """Source-filter + watermark-truncate one parsed page. Returns
    ``(new_filings, last_filed_at)``.

    **The per-TRIPLE half of a freshness check, extracted so it has exactly
    one expression (#3109).** ``submissions.json`` is an entity-wide response
    — one CIK, every form — so fetch and parse are per-CIK while the source
    filter and the accession watermark are per ``(subject, source)`` triple.
    Splitting there lets ``sec_per_cik_poll`` fetch once per CIK and apply
    this tail per due subject, instead of re-fetching the same response for
    each of them.

    ⚠⚠ Both ``check_freshness`` and ``check_freshness_conditional`` call this
    rather than carrying their own copy, and so does the batching job. A
    second copy in the job is the drift hazard the #3110 review nitpick
    named: one rule written twice is how two expressions diverge later,
    silently and in the direction that hides filings.

    ``last_filed_at`` is ``max(filed_at)`` over the SOURCE-FILTERED rows
    **before** truncation — it describes the newest filing this subject can
    see, not the newest one that is new to it.

    Truncation semantics (carried over unchanged, limits included): SEC's
    ``recent`` array is newest-first, so we walk until the watermark
    accession appears and stop. A watermark absent from the response means
    it has rolled into the secondary pages, or the caller's watermark is
    wrong — return everything and let the idempotent accession-PK upsert
    sort it out. Metadata corrections to an already-known accession and
    SEC-side deletions are invisible to prefix truncation; that is
    pre-existing and is not addressed here (#3109 §4).
    """
    if sources is not None:
        wanted = set(sources)
        rows = [r for r in rows if r.source is not None and r.source in wanted]

    new_filings: list[FilingIndexRow] = []
    if last_known_filing_id is None:
        new_filings = list(rows)
    else:
        for row in rows:
            if row.accession_number == last_known_filing_id:
                break
            new_filings.append(row)
        else:
            new_filings = list(rows)

    return new_filings, max((r.filed_at for r in rows), default=None)


def check_freshness(
    http_get: HttpGet,
    *,
    cik: str,
    last_known_filing_id: str | None = None,
    sources: Iterable[ManifestSource] | None = None,
    user_agent: str = "eBull research/1.0 contact@example.com",
) -> FreshnessDelta:
    """Pure freshness probe for one CIK against SEC's submissions.json.

    Caller (the freshness scheduler) supplies the last-known accession
    so we can short-circuit returning an empty delta when nothing newer
    has been filed. ``sources`` filters by manifest source enum — pass
    ``{'sec_form4', 'sec_def14a'}`` to trim the result for a per-source
    poll.

    Pagination (``filings.files[]``): NOT followed here. The recent
    array carries enough for steady-state polling; first-install drain
    + targeted rebuild call ``parse_submissions_page`` on each
    secondary page directly.
    """
    cik_padded = _zero_pad_cik(cik)
    url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"
    headers = {
        "User-Agent": user_agent,
        "Accept-Encoding": "gzip, deflate",
    }

    status, body = http_get(url, headers)
    if status == 404:
        return FreshnessDelta(cik=cik_padded, new_filings=[], last_filed_at=None, has_more_in_files=False)
    if status != 200:
        raise RuntimeError(f"submissions.json fetch failed: status={status} cik={cik_padded}")

    rows, has_more = parse_submissions_page(body, cik=cik_padded)

    # Extract ``filings.files[*].name`` from the same primary body so
    # ``_walk_secondary_pages`` (#936) does not re-fetch the primary
    # JSON. Log on extract failure so a swallowed exception does not
    # silently skip the secondary walk — bot review BLOCKING on PR
    # #958: ``if delta.has_more_in_files and delta.files_pages:``
    # would silently no-op the rebuild's secondary-page recovery.
    files_pages: list[str] = []
    try:
        payload = json.loads(body) if isinstance(body, (bytes, str)) else body
        if isinstance(payload, dict):
            files_meta = (payload.get("filings", {}) or {}).get("files", []) or []
            for meta in files_meta:
                if isinstance(meta, dict):
                    name = meta.get("name")
                    if isinstance(name, str) and name:
                        files_pages.append(name)
    except (json.JSONDecodeError, TypeError) as exc:
        logger.warning(
            "check_freshness: files_pages extraction failed for cik=%s: %s "
            "(rows still parsed; rebuild's secondary walk will see empty list)",
            cik_padded,
            exc,
        )

    if has_more and not files_pages:
        # ``has_more_in_files=True`` from the row parse but
        # ``files_pages`` is empty — the row parse and the files
        # extraction disagreed about the same body. Either the body
        # mutated between parses (impossible — same bytes) or
        # ``filings.files`` was structurally surprising (non-dict
        # entries, missing ``name`` keys). Surface so the caller
        # doesn't silently drop the entire secondary walk.
        logger.warning(
            "check_freshness: cik=%s has_more_in_files=True but files_pages "
            "extracted empty — rebuild's secondary walk will be skipped",
            cik_padded,
        )

    # Source filter + watermark truncation — ``select_new_filings`` owns both
    # so this function and the batching job cannot drift (#3109).
    new_filings, last_filed_at = select_new_filings(rows, sources=sources, last_known_filing_id=last_known_filing_id)
    return FreshnessDelta(
        cik=cik_padded,
        new_filings=new_filings,
        last_filed_at=last_filed_at,
        has_more_in_files=has_more,
        files_pages=files_pages,
    )


def check_freshness_conditional(
    http_get_with_meta: HttpGetWithMeta,
    *,
    cik: str,
    last_known_filing_id: str | None = None,
    sources: Iterable[ManifestSource] | None = None,
    user_agent: str = "eBull research/1.0 contact@example.com",
    if_modified_since: str | None = None,
) -> FreshnessDelta:
    """Conditional-GET variant of ``check_freshness`` — Item 7 of
    ``docs/proposals/etl/run-8-readiness-fixes.md``.

    CAVEMAN: same job as ``check_freshness`` but the HTTP layer rounds
    ``Last-Modified`` back to the caller via ``HttpGetWithMeta`` and
    accepts an ``If-Modified-Since`` value to inject as a request
    header. On 304 the returned delta has ``not_modified=True`` +
    ``new_filings=[]`` and the caller MUST bump only ``watermark_at``
    in the watermark store (NOT ``watermark`` — the stored value is
    still the freshest Last-Modified we've seen).

    Backwards compatibility: this is a NEW function, not a signature
    change on ``check_freshness``. All existing callers (drain,
    rebuild, atom fast lane, daily-index reconcile) stay on the
    unconditional path.

    The body-parse path is identical to ``check_freshness``: same
    ``parse_submissions_page`` call, same source filter, same
    files_pages extraction, same watermark-aware truncation of
    ``new_filings``. Only the fetch surface differs.
    """
    cik_padded = _zero_pad_cik(cik)
    url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"
    headers: dict[str, str] = {
        "User-Agent": user_agent,
        "Accept-Encoding": "gzip, deflate",
    }
    if if_modified_since:
        headers["If-Modified-Since"] = if_modified_since

    status, body, last_modified = http_get_with_meta(url, headers)

    if status == 304:
        # CAVEMAN: server says "nothing new since your watermark." Skip
        # parse + skip downstream writes. Caller bumps watermark_at
        # only — the stored Last-Modified is still correct.
        return FreshnessDelta(
            cik=cik_padded,
            new_filings=[],
            last_filed_at=None,
            has_more_in_files=False,
            not_modified=True,
            last_modified=if_modified_since,
        )
    if status == 404:
        # ⚠⚠ ``last_modified`` is deliberately NOT carried off a 404 (#3109).
        # The caller stores the returned validator whenever every discovered
        # filing was recorded — and on a 404 that gate is trivially true at
        # ``0 == 0``, so passing the header through let a "no such CIK"
        # response install a validator that the next tick would send as
        # ``If-Modified-Since``. A 404 has nothing to certify.
        return FreshnessDelta(
            cik=cik_padded,
            new_filings=[],
            last_filed_at=None,
            has_more_in_files=False,
            last_modified=None,
        )
    if status != 200:
        raise RuntimeError(f"submissions.json fetch failed: status={status} cik={cik_padded}")

    rows, has_more = parse_submissions_page(body, cik=cik_padded)

    # Mirror the files_pages extraction in ``check_freshness`` — same
    # warning path on disagreement between row parse + files extraction.
    files_pages: list[str] = []
    try:
        payload = json.loads(body) if isinstance(body, (bytes, str)) else body
        if isinstance(payload, dict):
            files_meta = (payload.get("filings", {}) or {}).get("files", []) or []
            for meta in files_meta:
                if isinstance(meta, dict):
                    name = meta.get("name")
                    if isinstance(name, str) and name:
                        files_pages.append(name)
    except (json.JSONDecodeError, TypeError) as exc:
        logger.warning(
            "check_freshness_conditional: files_pages extraction failed for cik=%s: %s",
            cik_padded,
            exc,
        )

    if has_more and not files_pages:
        logger.warning(
            "check_freshness_conditional: cik=%s has_more_in_files=True but files_pages "
            "extracted empty — rebuild's secondary walk will be skipped",
            cik_padded,
        )

    # Source filter + watermark truncation — the SAME call ``check_freshness``
    # makes, not a mirrored copy of it (#3109).
    new_filings, last_filed_at = select_new_filings(rows, sources=sources, last_known_filing_id=last_known_filing_id)
    return FreshnessDelta(
        cik=cik_padded,
        new_filings=new_filings,
        last_filed_at=last_filed_at,
        has_more_in_files=has_more,
        files_pages=files_pages,
        not_modified=False,
        last_modified=last_modified,
    )
