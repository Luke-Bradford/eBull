# Audit: per-row `conn.transaction()` loops (#2273)

The daily candle refresh (#2269) promised a per-instrument commit and had none. This audit classifies the other 33 loop sites listed on #2273.

## The rule

`with conn.transaction()` issues a real `BEGIN`/`COMMIT` in two cases:

- the connection is autocommit;
- the connection is not autocommit but is **idle**: nothing has run on it since the last commit.

It issues `SAVEPOINT`/`RELEASE` only when an implicit transaction is already open as the block starts. Any statement since the last commit opens one, a `SELECT` included. A savepoint is not durable until the outer transaction commits.

`tests/test_2273_transaction_loop_semantics.py` asserts all three cases on a real server. It checks from a second session, because in-process every write succeeds either way.

A site is defective only if both of these hold:

1. a statement opens a transaction before the block and nothing commits it until the end of the run;
2. the code's contract depends on per-row durability: a resume watermark, a monotone frontier, a stated per-row commit or a stated bounded transaction.

A loop that is one logical unit is correct as one transaction. Widening it would be a defect too.

## Verdicts

Line numbers are at the audit commit. Reproduce the population with `grep -rn "with conn.transaction()" app/`, then check each hit for an enclosing loop.

### Defective, fixed in this PR

| Site | Why | Fix |
|---|---|---|
| `filings.py` `refresh_filings`, from `daily_research_refresh` (SEC and Companies House) and `filings_history_seed` | The identifier `SELECT` opens a transaction, so a 2–12k-instrument SEC walk commits once. A bootstrap cancel (`BootstrapStageCancelled`) or a daemon restart discards every instrument's filings. The code counts "only after the transaction commits". | All three callers use `connect_job(autocommit=True)`. `refresh_filings` logs a WARNING on a non-autocommit connection, as `refresh_market_data` does. |
| `sec_submissions_files_walk.py` `walk_files_pages`, from `sec_submissions_files_walk_job` | The watermark preload opens a transaction, so every per-filing upsert and per-page Last-Modified watermark commits at the end of the walk. The watermark exists so the next run can 304-skip finished pages, and a restart loses it for every page. | `psycopg.connect(..., autocommit=True)`. |
| `drs_disclosure.py` `refresh_drs_disclosures`, from `drs_disclosure_refresh` | The sibling and manifest reads open a transaction. The run resumes from the newest stored observation, but no observation is stored until the run ends. The job never called `commit()`: psycopg's `with` exit commits on success. | `connect_job(autocommit=True)`. |
| `sec_13f_securities_list.py` `backfill_cusip_coverage`, which loops `sweep_resolvable_unresolved_cusips` | Its comment says each pass is capped at 1000 rows "to keep individual transactions bounded", then it loops over a backlog of up to ~377k rows with no commit between passes. | `conn.commit()` after each pass. The function already owns its commit. |

### Safe: a commit precedes or follows each block, or the connection is autocommit

| Site | Evidence |
|---|---|
| `jobs/finra_regsho_daily_refresh.py:280` | `conn.commit()` after the raw store, immediately before the block |
| `jobs/finra_short_interest_refresh.py:488` | same shape |
| `services/coverage.py:1806, 1872` `backfill_filings` | `conn.commit()  # M1 invariant` immediately before each block |
| `services/deferred_retry.py:300` (and its four sibling blocks) | `conn.commit()` after every block |
| `services/fundamentals/__init__.py:4414, 4489` `execute_refresh` | `conn.commit()` after every block |
| `services/fsds_dimensional_facts.py:375` | `conn.commit()` per accession |
| `services/financial_facts_retention.py:215` | `connect_job(autocommit=True)` |
| `services/raw_payload_retention.py:223` | `psycopg.connect(url, autocommit=True)` |
| `services/sec_manifest.py:985` `tombstone_stale_failed_upserts` | pre-loop `conn.commit()` (#1132), and the loop body runs nothing on `conn` outside the block |
| `workers/scheduler.py:6057` `execute_approved_orders` | a fresh connection per recommendation, then `conn.commit()` |

### Safe: the block is the first statement on an idle connection

| Site | Evidence |
|---|---|
| `services/sec_bulk_orchestrator_jobs.py:507, 679, 868` (13F, insider and N-PORT `_current` refreshes) | A fresh `psycopg.connect`. Between blocks only `bootstrap_cancel_requested()` runs, and it uses no connection. Each chunk commits. |
| `services/sec_companyfacts_ingest.py:268` `ingest_companyfacts_archive` | The start row is committed before the loop, and progress writes use their own connection, so each CIK commits. The docstring claimed the whole archive was "atomically visible". This PR corrects the docstring, not the code: per-CIK commits are the right behaviour for a large archive. |

### Atomic by design: the savepoint isolates errors

| Site | Why one transaction is right |
|---|---|
| `jobs/sec_manifest_worker.py:577` `_prefetch_bodies` | A read-only URL hook. The savepoint only keeps a failed hook from poisoning the connection. |
| `jobs/sec_per_cik_poll.py` (`_apply_delta_to_subject`, looped from `_probe_cik`) | Bounded to 100 CIK fetches per run. The docstring says a DB exception ends the run, as before batching. A lost run is re-polled next hour. |
| `services/cusip_resolver.py:1202, 1236` `sweep_resolvable_unresolved_cusips` | Documented "the caller is responsible for committing". One pass is at most 1000 rows. The multi-pass caller is the defect above. |
| `services/fair_value_band.py:1767` | Docstring: "per-instrument … under a SAVEPOINT". A derived, DB-only snapshot at one as-of date. |
| `services/price_quarantine_store.py:306` | Docstring: "THE WHOLE RUN IS ONE TRANSACTION, and that is deliberate". A census must not mix rule-set versions. |
| `services/scoring.py:1935` `_bulk_load_instrument_data` | Read-only. The savepoint absorbs a missing table. |
| `services/manifest_parsers/sec_10k.py:559` | A sibling fan-out inside one accession. The manifest worker commits per row (#1735). |
| `services/sec_nport_dataset_ingest.py:789` | Series upserts inside one archive's unit. The `_stg_nport` staging table lives until the commit. |
| `services/sec_submissions_ingest.py:427` `ingest_submissions_archive` | Docstring: one CIK's failure "must not abort the surrounding transaction". The bootstrap stage reruns the whole archive on failure. |
| `services/sec_submissions_ingest.py:728` `repair_cik_sidecar_from_archive` | An operator runbook run with the jobs stopped, idempotent per CIK. |
| `services/transaction_cost.py:405` | Docstring: "The SELECT and all per-instrument writes share a single transaction snapshot." |
| `services/fundamentals/__init__.py:3119` `normalize_financial_periods` | A service, so the caller sets the boundary. Its comment records that the per-instrument lock is held to the outer transaction when nested. `fundamentals_sync_bootstrap` runs the whole universe in one transaction, so it holds one advisory lock per instrument for the run. That is pure-DB and recomputable, and well under the lock table (`max_locks_per_transaction=1024` × `max_connections=30`). |

### Already fixed

`services/market_data.py` `refresh_market_data` (#2269).

## Not classified here

The same scan finds 28 further loop sites added after #2273 was filed. These are not classified:

`account_reconciliation_ledger.run_reconciliation_check`, `ai_trial_halts.enforce_trial_halts`, `ai_trial_pair_lifecycle.record_pair_lifecycle`, `backtest_run._write_rows` (2), `cusip_bridge_13dg.bind_13dg_cusips`, `dps_inline_scale_scan.run_discovery` (2) and `drain_renormalise_queue`, `filing_events_cleanup.cleanup_skip_tier_filing_events`, `fsnds_notes_facts.ingest_fsnds_notes_archive`, `fundamentals.refresh_financial_facts`, `manifest_pre_retention_sweep._sweep_one_source`, `market_data.refresh_quotes`, `ops_monitor.check_all_layers`, `processing_receipts.issue_receipts` and `compact_payloads`, `ranking_pot_look.compute_due_looks`, `ranking_pot_step.run_step_job`, `ranking_pot_v2_look.compute_due_looks`, `ranking_pot_v2_step.run_step_job`, `strategy_order_reconciliation.reconcile_backlog`, `strategy_outcome_resolution.run_outcome_resolution`, `strategy_signal_scan._publish_decision_calendars`, `thirteen_f_cusip_backfill.backfill_resolved_cusip_holdings` and `_backfill_page`, `scheduler.core_eligibility_refresh`.

Recommended follow-up: classify these by the rule above, then add the chokepoint lint that #2273 proposes. The lint flags a loop-nested `transaction()` whose owning connection is not autocommit, with an allowlist built from the "atomic by design" table.
