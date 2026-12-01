# #3913: the valuation view's P/E numerator follows JKP's NI*

**Ticket:** #3913 (refs #3903, #3609). **Status:** build spec, corpus rung.

`instrument_valuation.pe_ratio` divides market cap by TTM NI*, JKP's earnings total. It no longer divides by TTM
`NetIncomeLoss`. NI* is IB, else NI − `xido*` (JKP Table 5; #3609 Amendment 2b). The #3903 P/E spec shipped
`NetIncomeLoss` as a stated proxy ("The numerator is a proxy") because none of the needed concepts were stored.
This change stores them and switches the numerator.

## Source rule

| Input | Concept, in order | Column |
|---|---|---|
| IB | `IncomeLossFromContinuingOperations` (our IB mapping, as `factor_panel.IB`) | `income_continuing_ops` |
| DO | `IncomeLossFromDiscontinuedOperationsNetOfTaxAttributableToReportingEntity`, else `IncomeLossFromDiscontinuedOperationsNetOfTax` (parent before consolidated) | `discontinued_ops` |
| XI | `ExtraordinaryItemNetOfTax` | `extraordinary_items` |
| NI | `NetIncomeLoss` (unchanged) | `net_income` |

Per window quarter, NI* is `income_continuing_ops` when filed. Otherwise it is
`net_income − COALESCE(discontinued_ops, 0) − COALESCE(extraordinary_items, 0)`. An unfiled DO or XI counts as
zero, as in `scripts/measure_3903_ib_deviation.py`.

## Construction

1. **Ingest.** `TRACKED_CONCEPTS` in `app/providers/implementations/sec_fundamentals.py` gains the three columns.
   The per-CIK fetch and the bulk `companyfacts.zip` ingest both store their facts in `financial_facts_raw`.
2. **Normaliser.** The three columns are flow columns (`_FLOW_COLUMNS`), so the derived-Q4 (FY − 9M) and YTD paths
   apply unchanged. They are carried by `PeriodRow`, the `financial_periods_raw` upsert and the canonical merge
   into `financial_periods`.
3. **Migration `sql/522_ni_star_concepts.sql`.**
   - Adds the three NUMERIC(20,4) columns to `financial_periods_raw` and `financial_periods`.
   - `financial_periods_ttm` is sql/512's body with `ni_star_ttm` appended last. It is strict like
     `net_income_ttm`: four adjacent quarters, each resolving to a value by the rule above.
   - `instrument_valuation` is sql/513's body with `pe_ratio` reading `ni_star_ttm`, with the same `> 0` and finite
     guards. Its output columns are unchanged. `net_income_ttm`, and the margins and returns built on it, still
     read `NetIncomeLoss`.
4. **Thesis prompt.** `_PROMPT_VERSION` moves to v13 because a context field's meaning changes. The writer's
   system text says P/E is market cap over TTM net income before discontinued operations and extraordinary items.

Until the backfill runs, every quarter falls through to `net_income` with nothing to deduct. So `ni_star_ttm`
equals `net_income_ttm` and no P/E moves at deploy.

## A/B (corpus rung, full population)

```
PYTHONPATH=. uv run python scripts/ab_3913_ni_star.py --companyfacts .scratch/companyfacts.zip
```

Both arms come from the SEC `companyfacts.zip` (28 Nov 2026, SHA-256 `5a8acf04…`), normalised the way production
normalises a fetched payload. The control drops the three concepts' tags (main's tracked set); the treatment
keeps them. The P/E "after" is the stored window's NI* once the backfill has run: per quarter the treatment's IB,
else the stored `net_income` less the treatment's DO and XI. The script lists every row named below with its
window quarters in $M.

Run at the final commit (the PR quotes the same run), over 5,454 CIK-mapped instruments with an archive entry:

- **Wiring.** The merged row sets are identical across arms, and no other column differs. Six treatment-only FY
  rows exist (GILT, CNSY, AREC, EDTK, BFRG, RENX): a new concept's fact on an odd period end. Each shares a fiscal
  label with an existing FY row, so the canonical merge drops it (#1914 collision). The control's `net_income`
  differs from the stored window quarter on 397 of 17,747 quarters: staleness that any re-normalise removes.
- **New cells.** `income_continuing_ops` on 33,708 rows (5,322 derived Q4), `discontinued_ops` on 32,230 (5,295),
  `extraordinary_items` on 106 (4).
- **Published P/E,** over 2,676 complete-TTM rows with a live cap:
  - branches: NI only 2,193; IB only 176; IB and NI mixed 84; NI − `xido*` alone or mixed 48; unresolved 175
    (no P/E in either arm);
  - where both TTMs are positive, NI* ÷ NI lies in [0.95, 1.05] for 1,486 and outside it for 51;
  - published in both arms: unchanged 1,422; moved by more than 5% on 51, 10% on 42, 25% on 29;
  - P/E lost (NI > 0, NI* ≤ 0): 11 rows, among them DAN, LAB, ZD and TIPT, where a large discontinued gain made
    NI positive;
  - P/E gained (NI ≤ 0 or NULL, NI* > 0): 18 rows. Some have a discontinued loss (GPN, CALY, ROCK). Others had a
    quarter with no `NetIncomeLoss` that IB now fills (AES, BALL, MPLX, THC).

Against the #3903 measurement on the same quantities (2,471 rows, its own quarter rule): moves over 10% 104 → 42,
over 25% 65 → 29, lost 21 → 11, gained 41 → 18. The production normaliser's quarters account for the rest of that
measurement's tail.

**As filed, not adjudicated.** The construction takes IB as filed, as JKP takes Compustat's IB. Two rows show
filer values that look wrong: DRIO's IB is about −1,000 × its NI in three quarters, so it gains a P/E near zero;
TRON files IB of $0.5M in each quarter against NI of $3M to $22M. Today's NI-based P/E carries the same exposure to
a mis-tagged `NetIncomeLoss`. A filer-scale guard is not in scope.

## Deploy and backfill

1. Merge; the migration runner applies sql/522. No P/E moves (above).
2. The operator runs `POST /jobs/sec_rebuild/run` on the dev DB. It re-fetches and re-normalises every CIK, so the
   three columns fill and `ni_star_ttm` takes the NI* rule. Until it finishes, rows fall back to NI.
3. Re-check after the rebuild: re-run the A/B script. The lost and gained lists should match the published view's
   change (`pe_ratio` NULL for the lost rows, non-NULL for the gained ones).

## Rollback

`sql/rollback/522_ni_star_concepts.sql` recreates `financial_periods_ttm` with sql/512's body and
`instrument_valuation` with sql/513's body, behind the same dependents check as `sql/rollback/512`. It then drops
the three columns from both tables. A revert PR applies it together with the reverted ingest, normaliser and
thesis code. `tests/test_ni_star_concepts_3913_db.py::test_rollback_restores_views` applies it in a transaction
and checks the column lists and the NI-based P/E.

## Tests

- `tests/test_ni_star_concepts_3913.py` (fast): the tracked columns and tag order; the normaliser puts IB and XI on
  their quarter, prefers the parent DO concept, and derives a Q4 from FY − 9M.
- `tests/test_ni_star_concepts_3913_db.py` (db): the canonical merge carries the columns; `ni_star_ttm` on the IB
  branch, NI − DO − XI, unfiled DO or XI as zero, a mixed window and NULL when a quarter has neither IB nor NI;
  `pe_ratio` on NI*, both sign flips, and an unchanged P/E with none of the new concepts; the rollback.
