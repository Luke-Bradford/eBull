# Runbook — recover 13F holdings after CUSIP mappings land

A 13F-HR holding whose CUSIP has no `external_identifiers` mapping at ingest is
dropped into `unresolved_13f_cusips`, and the accession is logged `partial`. When the
mapping arrives later, the daily `cusip_extid_sweep` rewashes only the CUSIP's
`last_accession_number` (one filing), and the full rewash defers any filing that still
holds an unresolved CUSIP. So an instrument whose CUSIP resolved late gets its newest
filing back and little else: its older quarters stay near zero while peers show
thousands of holders.

## When to run it

After a batch of CUSIP mappings lands and the sweeps have drained (the OpenFIGI sweep
and `cusip_extid_sweep`). Symptom: an instrument's `institutional_holdings` count per
`period_of_report` is far below a peer's for older quarters but normal for the latest.

## 1. Dry run

```bash
PYTHONPATH=. uv run python -m scripts.backfill_2328_13f_resolved_cusips --plan --limit 100
```

Keep the dry run small: it holds one transaction for the whole walk.

Runs the real writer in one transaction and rolls it back. It prints the outcome counts,
the instruments with the most recovered rows, and before → after holdings per quarter
for `--symbols` (default GOOGL, GOOG, XOM, TSLA, KO).

## 2. Apply

```bash
PYTHONPATH=. uv run python -m scripts.backfill_2328_13f_resolved_cusips --apply
```

It walks every `partial` accession inside the 13F retention window, using the stored
infotable bodies: no SEC fetch. It commits every 50 accessions. If it stops, re-run
with the `--start-after` it printed. Every write is an upsert, so a re-run is safe.

Each statement is capped by `--statement-timeout` (default `60s`). A statement that runs
past it rolls back the current page and ends the run with `STOPPED` and the resume
point, exit code 1. Re-run from there, with a larger timeout if the same page stops again.

An accession that fails on its own (its lock is held by a live ingest, or its body does
not parse) does not stop the run. The resume point moves past it, so the run prints
`retry failed: --accessions <list>` and exits 1. Re-run with that `--accessions` list
(and `--apply`) to retry exactly those accessions.

## What it changes

Only rows of instruments a newly resolved CUSIP points at: `institutional_holdings`,
`ownership_institutions_observations`, `ownership_institutions_current`, and the
accession's `institutional_holdings_ingest_log` counts. It never deletes, and holdings
of other instruments are left as stored.

## If anything fails

The script exits 1 and logs each failed accession. Failures are isolated per accession,
so the rest of the run still lands. A body that will not parse is a parser issue: see
[after a parser change](runbook-after-parser-change.md).
