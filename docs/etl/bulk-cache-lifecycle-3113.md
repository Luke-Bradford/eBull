# SEC bulk-cache lifecycle: fetch, consume, evict (#3113)

Status: evidence and design. **Nothing in this change deletes an archive or changes a refresh cadence.** Deletion scope needs explicit operator authorisation (Stage 2 below).

Tooling added: `app/services/sec_bulk_cache_inventory.py` (read-only classifier), `scripts/measure_3113_bulk_cache.py` (dry-run report), `tests/test_3113_bulk_cache_inventory.py`.

## 1. What was measured, and what was not

From the ticket's 2026-09-16 inventory (read-only):

| Measure | Value |
|---|---|
| Cache files / bytes under `sec/bulk` | 232 / 10,520,061,139 B (decimal 10.5 GB) |
| Submissions refresh transfer, 7 days | 4,690,747,738 B |
| Companyfacts refresh transfer, 7 days | 4,226,690,110 B |
| Combined, per day (7-day mean) | about 1.27 GB/day, about 465 GB/year |
| Last run: submissions | 1,563,825,138 B in about 286 s, about 5.5 MB/s |
| Last run: companyfacts | 1,408,993,016 B in about 450 s, about 3.1 MB/s |

`job_runs.row_count` for these jobs is bytes transferred, not records. They must be shown apart from processed records (section 7).

The script fills its safety inputs from the database: it reads whether a bootstrap is running and which stages of the newest run are error, pending or running, and holds every archive those stages consume. With `--no-db` it warns on stderr that these inputs are unchecked and, since nothing can be proved consumed, reclaims only orphan sidecars and stale partials.

Not measured here: this seat's sandbox cannot read the data directory, so the live per-file dry-run was not run against the real cache. Run `scripts/measure_3113_bulk_cache.py` on the host (read-only) to get the actual reclaimable bytes. The tool is covered by tests against temporary directories only.

## 2. Producer / consumer / evictor matrix

Producers: bootstrap `download_bulk_archives`, and three refresh jobs that HEAD SEC and fetch on ETag change (`sec_submissions_bulk_refresh` daily, `sec_companyfacts_bulk_refresh` daily, `sec_quarterly_datasets_bulk_refresh` monthly).

| Archive | Consumer(s) that record a result | Evicted by | Refresh job that re-fetches it |
|---|---|---|---|
| `submissions.zip` | `sec_submissions_ingest`; S16 `sec_first_install_drain` (reads it, **records nothing**) | S16 post-drain cleanup | submissions refresh |
| `companyfacts.zip` | `sec_companyfacts_ingest` | the ingester, on success | companyfacts refresh |
| `form13f_*.zip` | `sec_13f_ingest_from_dataset` | the ingester, on success | quarterly refresh |
| `insider_*.zip` | `sec_insider_ingest_from_dataset` | the ingester, on success | quarterly refresh |
| `nport_*.zip` | `sec_nport_ingest_from_dataset` | the ingester, on success | quarterly refresh |
| `fsds_*.zip` | `sec_fsds_class_shares_ingest` and `sec_fsds_dimensional_ingest` (both) | nothing (kept deliberately, because the two consumers share the files) | quarterly refresh |
| `fsnds_*_notes.zip` | `sec_fsnds_notes_ingest` (**records nothing**) | nothing | quarterly refresh |

Every eviction goes through `purge_archive_artifacts`, the single expression of what an archive's files are (zip, `.partial`, `.sha256`, `.etag`, PID-suffixed sidecar temporaries).

Findings:

1. **Recreation loop.** The refresh job fetches whenever the local zip is missing (`_refresh_one_async`: no local copy means nothing to reuse). An ingester evicts after success, so the next scheduled refresh downloads the same archive again. Evicting without changing the refresh moves no bytes off the wire. The dry-run reports these bytes as `recreated_by_refresh_bytes`.
2. **SEC republishes nightly**, so the ETag for the two big files changes every night. With no scheduled consumer between refreshes, the daily fetch has no reader. Whether any steady-state reader exists is the measurement Stage 0 collects. It is not assumed.
3. **Consumption evidence is thin.** The only consumption record is `bootstrap_archive_results`, written during bootstrap runs. The S16 drain and the FSNDS notes ingester record nothing, so those archives can never be proved consumed and the tool retains them. That is the safe default until they write a record.
4. **Fetched versus consumed.** Sidecars hold the fetched identity (`.etag`, `.sha256`). The consumer record carries a commit time. The tool treats an archive as consumed only when every declared consumer committed *after* the file's mtime, so a refreshed-but-never-ingested version is retained.
5. **Readers during replacement or deletion.** Refresh publishes by atomic rename, so a reader that already holds the old inode keeps working on POSIX. A reader that opens by name between delete and re-fetch fails with a missing file. The bootstrap fence (`_bootstrap_running`) stops refresh during a bootstrap, but ingesters have no lock against a manual refresh. The contract below closes that.

## 3. Fetch / consume / evict contract (non-overlap)

1. **Fetch** only for a named consumer: a bootstrap stage, or a requested backfill window. A refresh job with no scheduled consumer does not fetch.
2. **Consume**: the ingester records `(archive_name, stage_key, completed_at)` in `bootstrap_archive_results` in the same transaction as its writes.
3. **Evict** only when all declared consumers (`declared_consumers`) have a record newer than the file's mtime, no bootstrap is running, the scope is not failed or retrying, and no writer is active. The decision comes from `classify_cache`; the unlink goes through `purge_archive_artifacts`.
4. **Mutual exclusion**: fetch, consume and evict for one archive name take the same advisory lock (a `pg_advisory_lock` keyed on the archive name). A refresh that finds the lock held skips with a stated reason; it never replaces a file a consumer has open.
5. **No re-fetch after evict**: a refresh covers an archive only if a consumer is scheduled for it. Otherwise it is demand-fetched at the next backfill or bootstrap, and the dry-run flags any archive where this is not yet true.

## 4. Per-source policy

| Class | Archives | Policy |
|---|---|---|
| Proactive refresh | none proposed yet | A proactive refresh needs a scheduled consumer. Stage 0 measures whether any exists for `submissions.zip` (ownership/market-cap reads) and `companyfacts.zip` (fundamentals). Where discovery by Atom or daily-index already covers freshness, the nightly 1.4 to 1.6 GB bulk fetch is redundant. The per-company discovery overlap belongs to the existing redundant-discovery ticket. |
| Demand-fetched | `companyfacts.zip`, `submissions.zip`, quarterly sets inside the working window | Fetched for a bootstrap or an explicit backfill, evicted after the consumers commit. |
| Immutable historical windows | past `form13f_*`, `insider_*`, `nport_*`, `fsds_*`, `fsnds_*` quarters | Published once; later changes are corrections. Fetch on demand and verify against the live ETag only for correction-aware re-checks; no standing refresh. |

Do not disable a refresh on the job name alone. Stage 0 records, per archive family, transfer bytes, rows processed, cache hits (HEAD match, zero bytes) and catch-up time, and the decision is taken from that table.

## 5. Bounded historical backfill

- Unit of work: one archive window (a quarter or month), resumable by archive name, so a stop loses at most one window.
- Reserved capacity: current-data refreshes keep `reserve_bytes`, which is at least the largest single archive, because a replacement lands beside the old file (peak is old plus new).
- Preserve on ingest: filing date, publication date, first-seen date, amendment links, resolution gaps. A backfill that cannot supply a field leaves it null; it never invents one.
- Source floors: insider data sets begin 2006q1; earlier requests are hard 404s and are clamped, not retried. The newest window of each rolling set is optional because SEC posts it weeks after close.
- Existing retention caps can remove old rows the moment a horizon widens. Before any horizon is extended, trace each cap that reads the widened window and reconcile it with the backfill, or the backfill is deleted by the next retention run.
- Only ingest an old archive for a named downstream use.

## 6. Byte budget and refusal policy

`decide_backfill(plan, request_bytes, budget_bytes, free_bytes, reserve_bytes)` returns admit or defer:

- defer when retained cache bytes plus the request exceed `budget_bytes`;
- defer when free disk after the request falls under `reserve_bytes`.

Derive the numbers, not a day count:

- `reserve_bytes` = largest single archive (about 1.6 GB today) plus its sidecars.
- `budget_bytes` = peak working set of the largest scheduled bootstrap or backfill (the measured sum of archives that must coexist) plus `reserve_bytes`. The existing disk pre-flight floor (25 GB free) stays as the outer guard.
- A deferred backfill is recorded and surfaced; it is not retried silently.

The 10.5 GB figure is the measurement target. It is not asserted to be removable: the dry-run decides, file by file.

## 7. Dry-run tool, restore test, and cold storage

`classify_cache` returns each file with kind, disposition (reclaimable or retained), a reason, and `recreated_by`. Reclaimable: consumed archives (all consumers, newer than the file), their sidecars, orphan sidecars, and `.partial` files with no writer for 2 hours. Retained: unconsumed, failed, active, bootstrap-running, manifest, and unrecognised files. The test `test_evict_and_restore_round_trip_against_a_temporary_copy` evicts a temporary copy, restores it byte-identical, and shows the reuse check only certifies once the sidecar is rewritten from the restored bytes (the identity rule from the archive-identity fix).

Replay value and cold storage:

- Hash plus URL is not a backup: SEC changes or removes files. An archive that a research snapshot or a named reproducibility requirement references must be kept, or copied to a content-addressed cold store keyed by sha256.
- ZIPs are already compressed, so a second compression layer saves little; the cold store's value is identity and de-duplication. Measure the saving on one real archive before building anything. No new storage service is assumed: a directory beside the cache is enough.
- Typed data in Postgres is the working copy; cold archives are replay evidence only. Raw database payload compaction belongs to the payload-extraction ticket, not this one.

## 8. UI surfacing (specified, not built)

Reuse the existing ETL process adapters and health semantics. Add, per archive family:

- transfer bytes (from `job_runs.row_count` for the refresh jobs), shown apart from records processed;
- fetched version (sidecar etag and sha256 prefix) versus consumed version (latest consumer record time);
- oldest unprocessed item (archive fetched but not consumed, with its age);
- failed or retrying scopes.

The page question is "is this data current", not "did a downloader run". The data source is `classify_cache` plus `load_consumption_proof`; the API shape is left to the INCO seat and a follow-up ticket.

## 9. Staged rollout

0. **Measure (no behaviour change).** Run the dry-run on the host; record consumption per archive family over two weeks (transfer, rows, HEAD-match rate, catch-up time). Add consumer records to the S16 drain and FSNDS ingester.
1. **Stop the recreation loop.** Gate each refresh on a scheduled consumer (or demote it to demand-fetch). Verify transfer bytes drop and `recreated_by_refresh_bytes` is zero.
2. **Authorised eviction.** With explicit operator approval, evict orphan sidecars and abandoned partials first, then consumed historical ZIPs, always via the dry-run plan and `purge_archive_artifacts`. Report physical bytes before and after.
3. **Budgeted backfill.** Add `decide_backfill` admission and the per-archive advisory lock; backfill in resumable windows.
4. **Cold store** only for archives with a named reproducibility requirement.

Dependencies: the archive-identity fix is already in this tree (reuse needs a matching `.sha256`). Coordinate with the payload-extraction, redundant-discovery and neighbouring ETL tickets so that none of them duplicates the fetch/consume/evict contract.
