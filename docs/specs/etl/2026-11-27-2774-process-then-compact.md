# #2774 — process-then-compact for retained SEC filing bodies

> Issue: **#2774**. Prior art: #1014 (sweep, `rehydrate_raw_document`), #1615 (born-compaction),
> #1617 (the three-class partition), #3899 (verified DEF/PRE 14A sweep, fetch-backed rewash).
> Code: `app/services/processing_receipts.py`. Tests: `tests/test_processing_receipts.py` (pure),
> `tests/test_processing_receipts_db.py` (db tier).

## 1. What this changes, and what it does not

- It adds **processing receipts**: durable proof that a body's typed outputs are complete for those
  exact bytes under the current extraction contract.
- It adds **receipt-gated compaction**: dry run by default. An executing run needs the kind in
  `COMPACTION_ADMITTED_KINDS`, which is **empty**. No body is deleted by this change.
- It adds a per-kind raw-payload size and growth signal to `/system/postgres-health`.
- It records, per retained kind, the extraction inventory, the readers and a
  **keep / compact / retain-until-resolved** verdict (§5).

It does not reverse the #1617 settled decision. A kind in the re-read class stays there until its
admission PR moves it, as #3899 did for `def14a_body`: the stored-body rewash becomes fetch-backed
(`verified_body`), the kind joins `SWEPT_DOCUMENT_KINDS`, and the partition tests move with it.

## 2. Source rules

- **Retention class.** `docs/settled-decisions.md` "Raw-payload retention (#1617)": a stored
  payload is legitimate only as re-read, housekept-and-negligible, or kept-and-negligible.
- **Immutability.** An EDGAR accession is immutable once filed; an amendment is a new accession
  (`raw_filings.stored_body` docstring). A body re-fetched from its `source_url` must hash-match
  the stored SHA-256, or the operator adjudicates (#1014, `RawPayloadIntegrityError`).
- **Operator refinement, 16 September 2026 (on the issue).** Keep typed facts and provenance.
  Keep original bytes only for a named current consumer, an approved research deliverable,
  reproducibility of a consequential decision, or unresolved extraction/retry. "An LLM might need
  it someday" is not a justification. A hash and URL are an identity receipt, not a backup.
  Logical bytes are not disk savings.
- **Form 13F.** One information table per accession (`sec_13f_hr.py` step 3 comment); PRN rows are
  excluded from share figures by the shared normaliser (`thirteen_f_normalise`).

## 3. Receipt contract

Table `filing_processing_receipts` (append-only; migration `sql/518_filing_processing_receipts.sql`).

| column | meaning |
|---|---|
| `provider`, `accession_number`, `document_kind` | stable provider filing identity and the body |
| `payload_sha256` | SHA-256 of the UTF-8 body the outputs were read for |
| `contract_version` | `<parser_version>+receipt-v1`; a parser bump changes it, so every prior receipt goes stale |
| `state` | `started`, `completed`, `failed` or `deferred` |
| `output_census` | row count per typed table for the accession |
| `output_digest` | SHA-256 over the census and the typed rows in canonical order; required when `completed` |
| `detail`, `recorded_at` | why, and when |

- **Current receipt** = the latest row for (provider, accession, kind). There is no second flag.
- **Compaction state** stays on `filing_raw_documents` (`payload_swept_at`, `payload_sha256`).
- **Lifecycle** (`processing_receipts.classify`):
  `net_new` (no receipt) · `started` · `current` · `stale` (other contract or other bytes) ·
  `failed` · `deferred` · `compacted` (current and swept). Payload presence never decides net-new.

### Process, then compact

1. The kind's writers commit typed outputs (existing paths).
2. `issue_receipts(kind)` takes the kind's write lock and the raw row's lock. It requires the raw
   row's `parser_version` to be the contract's (otherwise `parser_stale`: reprocess first). It reads
   the typed outputs and appends a receipt in one transaction. A re-run over current receipts
   selects nothing; a re-run that finds the same deferred or failed outputs writes nothing.
3. `compact_payloads(kind)` takes the same locks and re-derives census and digest from the live
   tables. It nulls the payload only when the current receipt is `completed` for these bytes under
   the current contract **and** both still match. A partial write, a changed value, a stale parser
   or a missing receipt leaves the body. Each row is one transaction, so a crash leaves it live.
4. Rehydrate (`rehydrate_raw_document`) and rewash (`verified_body`) re-fetch and require a SHA-256
   match; a mismatch fails closed for operator adjudication.

## 4. Running it (needs the dev DB)

```bash
# 1. Audit sample: denominator-aware coverage per kind, stratified (§6).
uv run python scripts/audit_2774_extraction_coverage.py --per-stratum 20 --out docs/research/2774-extraction-coverage.json
# 2. Receipts for the existing corpus (resumable: --after <last_accession>).
uv run python scripts/compact_2774_payloads.py issue --kind infotable_13f --max-rows 50000
# 3. Dry run: population by lifecycle state, eligible rows, logical and physical bytes.
uv run python scripts/compact_2774_payloads.py dry-run --kind infotable_13f
# 4. Destructive run: refused until the kind is admitted in COMPACTION_ADMITTED_KINDS.
uv run python scripts/compact_2774_payloads.py execute --kind infotable_13f --max-rows 5000 --i-have-operator-approval
```

## 5. Per-kind inventory and verdicts

Kinds whose body is retained today: the re-read class (`rewash_filings.registered_specs()`) and the
kept-and-negligible class. `tests/test_processing_receipts.py::test_every_retained_kind_has_a_verdict`
fails if a retained kind is missing from this table.

| kind | verdict | reader of the body | horizon / completion condition | retry and refetch |
|---|---|---|---|---|
| `infotable_13f` | **compact** | rewash `_apply_13f_infotable`; manifest re-drain `stored_body` reuse; CUSIP sweep `_rewash_13f_accession` (partial accessions only) | compact once the receipt is `completed` (ingest log `success`, census agrees). `partial` accessions are `deferred`: kept until their CUSIPs resolve | re-drain re-fetches when no body is present; admission PR makes the rewash fetch-backed through `verified_body` |
| `form4_xml` | **compact** | rewash `_apply_form4`; manifest re-drain `stored_body` reuse (`insider_345`) | after a Form 4 contract (next slice) issues `completed` receipts | same pattern as 13F; contract not written yet, so nothing is eligible |
| `form3_xml` | **compact** | rewash `_apply_form3`; manifest re-drain reuse | as Form 4 | as Form 4 |
| `form5_xml` | **compact** | rewash `_apply_form5`; manifest re-drain reuse | as Form 4 | as Form 4 |
| `primary_doc_13dg` | **retain-until-resolved** | rewash `_apply_blockholders`; manifest re-drain reuse (`sec_13dg`) | until the 13D/G link re-resolution work closes its stranded cohort; then a contract like 13F | re-drain reuse; small kind, low priority |
| `nport_xml` | **keep** | none (write-only) | kept-and-negligible; `KEPT_NEGLIGIBLE_MAX_PAYLOAD_BYTES` drift detector | re-fetch from EDGAR on rewash |
| `nt_body` | **keep** | none (write-only) | kept-and-negligible, 3–8 KB bodies | `sec_nt` re-fetches |
| `finra_short_interest_csv` | **keep** | none (write-only) | kept-and-negligible | FINRA re-fetch each cadence |
| `finra_regsho_daily_txt` | **keep** | none (write-only) | kept-and-negligible | FINRA re-fetch daily |

Already swept by earlier work, so not in this table: `primary_doc`, `prospectus_body`,
`tender_body`, `pre14a_body`, `def14a_body` (the largest class, #3899), `xbrl_cover_instance`.

### `infotable_13f` — the first contract

- **Source content.** Per `<infoTable>` row: issuer name, class title, CUSIP, FIGI, value,
  shares-or-principal amount and type (SH/PRN), put/call, investment discretion, other managers,
  voting authority (sole/shared/none).
- **Typed outputs** (`_ingest_single_accession`, `_apply_13f_infotable`):
  `institutional_holdings` (instrument, exposure, shares, value, dominant voting authority,
  period, filed_at); `ownership_institutions_observations` (`source='13f'`); the capture rows
  (`thirteen_f_capture`: line count, value total); `institutional_holdings_ingest_log` (status,
  counts); `unresolved_13f_cusips` (unresolved CUSIPs and issuer names).
- **Declared exclusions, with reasons.**
  - PRN rows: bond principal, not shares (normaliser).
  - CUSIPs that resolve to no instrument: not in the tradable universe. They are recorded in
    `unresolved_13f_cusips` and keep the accession `deferred`, so the body stays.
  - Investment discretion, other-manager numbers per row, FIGI, class title: no current reader.
    Accepted loss: a future feature needing them must re-fetch, hash-verified.
  - Voting authority is stored as the dominant label only; the three sub-amounts are not kept.
    Same accepted loss.
- **Downstream readers of the typed rows.** `ownership_rollup`, `ownership_history`,
  `ownership_drillthrough`, `instrument_analytics`, `pit_market_cap_build`, `api/instruments.py`.
- **Contract** (`_infotable_13f_outputs`). Census: holdings and observation rows. Digest: every
  holdings and observation value above plus the ingest-log status and count. `completed` needs
  log `success`, holdings count equal to the log's `holdings_inserted`, and one observation per
  holding, and no zero-holding result from a body that has `<infoTable>` rows (§6 result);
  anything else is `failed` with the reason, so the body stays.

## 6. Stratified audit

`scripts/audit_2774_extraction_coverage.py` samples each contracted kind by stratum: form (13F-HR,
13F-HR/A), filing year, filer size band (holdings count), and the malformed/partial strata (ingest
log `partial` / `failed`). For each sampled accession it re-parses the stored body with the
production parser and normaliser and compares the parsed population with the typed rows:

- denominator: parsed info-table rows, then rows left after declared exclusions;
- numerator: rows present in `institutional_holdings` with equal shares and value;
- reported per stratum with both numbers, plus each mismatch with its accession.

Row counts alone are never the coverage figure. The first denominator is the body's own
`<infoTable>` element count (`source_rows`), so a parser that returns nothing is a finding.

### 13F result, 30 Nov 2026 (`docs/research/2774-extraction-coverage.json`, 20 per stratum)

- **Parser loss on `success` accessions.** In every `success` stratum above 50 KB, most sampled
  bodies parse to 0 of their rows (for example `0002000324-26-001933`, 0 of 3,224;
  `0000752798-25-000010`, 0 of 22,167). Ingest logs them `success` with 0 holdings, so the census
  agrees with the log and cannot see the loss. Dev DB: 949 `success` accessions with 0 holdings,
  about 50 MB of bodies. The contract therefore marks `failed` any `success` with 0 holdings whose
  body has an `<infoTable>` row, and the body stays. The parser fix and re-ingest are a separate bug.
- **Single-row `success` bodies under 50 KB** often parse to 0 of 1 (the parser drops a both-zero
  row). These are also `failed` under the rule above and stay; they are small.
- **`partial` accessions** miss 30–40% of the rows that resolve today. Those CUSIPs resolved after
  ingest, which is what `deferred` covers: the CUSIP sweep re-reads the body. Small parser
  shortfalls (a few rows of thousands) are the declared empty-CUSIP and both-zero drops.
- **Value agreement.** Where a row is present, shares and value match: 1 mismatch across the sample
  (`0002072569-26-000007`) and 14 extra rows, all in `partial` accessions.

Verdict for admission: not yet. `infotable_13f` stays out of `COMPACTION_ADMITTED_KINDS` until the
parser loss is fixed and re-ingested and this audit shows no `success` stratum losing rows.

## 7. Admission checklist for one kind (reviewed before it joins `COMPACTION_ADMITTED_KINDS`)

1. The §6 audit for the kind, committed under `docs/research/`, with no unexplained mismatch.
2. Receipts issued for the corpus, with outcome counts.
3. A dry run with rows, logical and physical bytes by lifecycle state.
4. The kind's stored-body rewash made fetch-backed (`verified_body`), and the kind moved to
   `SWEPT_DOCUMENT_KINDS` with the #1617 partition tests, as #3899 did.
5. Explicit operator approval for the destructive run (irreversible data loss is the operator's
   decision).

## 8. Open items

- Receipt issue and the dry run need migration 518 applied to the dev DB, so they run after merge
  (§4 steps 2–3). The §6 audit is read-only and its 13F result is in `docs/research/`.
- Form 3/4/5 and 13D/G contracts are next slices; they follow the 13F pattern.
