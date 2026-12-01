# #3921: P/B and ROE divide by JKP's book equity be_x

Status: built on branch `feature/3921-book-equity-ingest-txditc-and-pstk-and`. Follows #3903 (P/B total form) and
#3919 (the annual/quarterly combine that selects the equity's period).

`instrument_valuation.pb_ratio` divided by the stored `shareholders_equity`. That was `StockholdersEquity`, else the
NCI-inclusive total, with no deferred taxes and no preferred stock. JKP's book equity is `be_x`. The measurement in
`scripts/measure_3903_pb_premise.py` section 7 (2026-10-20) put the stored equity outside [0.95, 1.05] of a partial
be_x proxy on 491 of 2,427 complete-arm publications and 24 of 117 legacy ones. `financial_facts_raw` held none of
the deferred-tax or preferred-stock concepts, so the fix starts at ingestion.

## Source rule

JKP, repository bkelly-lab/ReplicationCrisis at commit 67174c7f170b, `GlobalFactors/accounting_chars.sas`:

| Line | Rule |
|---|---|
| 208 | `pstk_x = coalesce(pstkrv, pstkl, pstk)` |
| 209 | `seq_x = coalesce(seq, ceq + coalesce(pstk_x, 0), at − lt)` |
| 217 | `txditc_x = coalesce(txditc, sum(txdb, itcb))`; SAS `sum` keeps whichever part is present |
| 218 | `be_x = seq_x + coalesce(txditc_x, 0) − coalesce(pstk_x, 0)` |
| 729 | `ni_be = ni_x / be_x`: return on equity divides by be_x |
| 1131-1137 | `be_me`: book-to-market divides be_x by market equity |

So both arms of P/B and ROE's denominator move to be_x. D/E and the stored `shareholders_equity` column do not:
JKP's leverage ratios are built on other items, and this ticket does not move them.

## Concept equivalence

Each SEC concept is fixed by its us-gaap element definition. The lists start from `app/services/factor_panel.py`,
which now imports them from the ingest (`app/providers/implementations/sec_fundamentals.py`, one definition).

| Compustat | SEC concept, in order | Status |
|---|---|---|
| SEQ | `StockholdersEquity` ("attributable to parent") | equivalent |
| CEQ + PSTK | none: us-gaap has no common-only equity total | branch dropped, as in factor_panel |
| AT − LT (includes NCI) | 1. `StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest` − `MinorityInterest` from the same filing; 2. the NCI-inclusive total alone | separated; the supplying concept is recorded |
| TXDITC | none: `DeferredIncomeTaxesAndTaxCredits` is the expense flow, not the balance | first branch has no SEC concept |
| TXDB | `DeferredTaxLiabilitiesNoncurrent`, else `DeferredIncomeTaxLiabilitiesNet` | proxy (netting scope differs), as in factor_panel |
| ITCB | `AccumulatedDeferredInvestmentTaxCredit` | equivalent (utilities' ITC reserve) |
| PSTKRV / PSTKL / PSTK | `PreferredStockRedemptionAmount` / `PreferredStockLiquidationPreferenceValue` / `PreferredStockValue` | equivalent; PSTKL measured below |

Measurements over `companyfacts.zip` (section 0 of the A/B, one accession at one USD instant):

- **PSTKL.** us-gaap defines `PreferredStockLiquidationPreferenceValue` as the excess of the liquidation preference
  over par, which would make it a different quantity from Compustat's PSTKL (the total). Of 3,651 pairs where one
  filing reports both it and `PreferredStockValue`, 1,391 have a ratio in [0.95, 1.05]. Those filers carry the stock
  at its preference, so an excess over par would be near zero; they report the total. A further 1,653 are above
  1.05 (1,361 above 2), which fits either reading, and 607 are below 0.95, which may be the excess or another
  class. The total reading is the only one the data confirm, so the concept stays in the chain, behind
  `PreferredStockRedemptionAmount` as in JKP.
- **NCI.** Where one filing reports the NCI-inclusive total, `StockholdersEquity` and `MinorityInterest`, the total
  equals parent + NCI at 109,237 of 110,642 instants (98.7%). So the total less `MinorityInterest` is the parent's
  equity. A `MinorityInterest` from another filing may be on another basis, so it is not subtracted; with no NCI the
  total stands, which is JKP's own NCI-inclusive last branch.

## Construction

1. **Ingest.** `TRACKED_CONCEPTS` gains four balance-sheet columns: `minority_interest`, `deferred_tax_liabilities`
   (TXDB), `investment_tax_credit` (ITCB) and `preferred_stock` (the PSTK chain, in order).
2. **Normaliser** (`app/services/fundamentals/__init__.py`, `_separate_noncontrolling_interest`).
   `shareholders_equity` is `StockholdersEquity`; else the NCI-inclusive total less `MinorityInterest` from the same
   accession; else the NCI-inclusive total. `shareholders_equity_concept` records which (the second is recorded as
   `StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest-MinorityInterest`). A derived Q4 copies
   the FY row's concept with its equity. The canonical merge keeps the four new balance columns under the #2182
   `balance_sheet_presented` rule, and the concept travels with the `shareholders_equity` value it keeps.
3. **Migration** `sql/524_financial_periods_book_equity.sql`: adds the five columns to `financial_periods_raw` and
   `financial_periods`; appends `financial_periods_ttm.book_equity` = `shareholders_equity` +
   COALESCE(`deferred_tax_liabilities`, 0) + COALESCE(`investment_tax_credit`, 0) − COALESCE(`preferred_stock`, 0),
   built on the same row that supplies `shareholders_equity` (the #3919 combine's choice, unchanged); and points
   `instrument_valuation`'s `pb_equity` (both arms) and `roe` at it, each under its existing guards (P/B: `> 0`,
   finite, USD, 18 months; ROE: `> 0`, complete arm only). The view's output columns, order and types are
   unchanged.

`sum(txdb, itcb)` and `coalesce(txditc_x, 0)` meet in one expression: an unfiled part counts as zero, and with both
unfiled the term is zero, as in JKP.

### Departures

- **TXDITC.** us-gaap has no balance concept for Compustat's combined item, so `txditc_x` always takes the
  `sum(txdb, itcb)` branch.
- **Quarterly rows.** Compustat's quarterly file has no `pstkrvq`, `pstklq` or `itcbq`, so JKP's quarterly be_x reads
  par-value preferred stock and TXDB alone. SEC 10-Q filers report the same concepts as 10-K filers, so our
  quarterly rows use the full chain and ITCB. This follows JKP's annual rule where the data allow it.
- **CEQ + PSTK.** Dropped, as in factor_panel: no us-gaap concept is common equity alone.

## A/B (corpus rung, full population)

`scripts/ab_3921_book_equity.py --companyfacts .scratch/companyfacts.zip`. The new concepts are not in
`financial_facts_raw` until the post-merge `sec_rebuild`, so both arms are normalised from the archive as production
normalises a fetched payload: the control without the new tags (main's tracked set), the treatment with them. Section
3 applies the treatment's change at the view's selected period end to today's published equity.

### A/B run

Run 2026-12-01T14:39:51Z at code commit d2fd985c, over 5,454 CIK-mapped instruments with an archive entry.

- **Wiring.** Merged row sets differ: 0. Rows with another column differing: 0. Rows dropped by a fiscal-label
  collision in one arm only: 0. The run at ebb1beed found 11 instruments whose rows moved, because off-period
  preferred, NCI and deferred-tax instants set a period's end; d2fd985c keeps those four columns out of the period
  boundary.
- **New cells.** `minority_interest` 71,306; `deferred_tax_liabilities` 94,477; `investment_tax_credit` 1,981;
  `preferred_stock` 82,020.
- **SEQ branch.** `StockholdersEquity` 224,347 rows; NCI-inclusive less `MinorityInterest` 2,606; NCI-inclusive
  alone 10,316; none 14,974. 2,548 rows' `shareholders_equity` moved because the NCI was subtracted.
- **View.** 4,564 rows have a selected equity; 4,555 have a row at that end in both arms (9 have no archive row).
  be_x / stored E, both positive: [0.95, 1.05] 3,224; above 1.05 671 (8 above 2); [0.5, 0.95) 106; below 0.5 19.
- **pb_ratio.** Moved by more than 5%: 567; 10%: 355; 25%: 77. Lost 1 (LUCD: preferred stock above equity, be_x
  < 0). Gained 10 (CABO, CCOI, DVA, FMC, GRND, LFTO, MCD, MO, RHLD, XBP: negative SEQ that deferred taxes lift
  above zero).
- **roe.** Moved by more than 5%: 652; 10%: 407; 25%: 97. Lost 6 (MSN, POLA, PW, SLQT, SSP.US, SXTP: preferred stock larger than equity plus deferred taxes).
  Gained 10.
- **Panel.**

| Ticker | Stored E ($M) | be_x ($M) | P/B before → after | ROE before → after |
|---|---|---|---|---|
| AAPL | 112,093 | 112,093 | 46.43 → 46.43 | 1.179 → 1.179 |
| MSFT | 470,509 | 473,683 | 7.77 → 7.72 | 0.303 → 0.301 |
| HD | 18,134 | 20,984 | 19.93 → 17.22 | 0.791 → 0.683 |
| JPM | 372,368 | 351,168 | 2.30 → 2.44 | 0.177 → 0.188 |
| GME | 6,141 | 6,141 | 2.16 → 2.16 | 0.145 → 0.145 |
| MTD | 77.7 | 221.5 | 430.8 → 151.1 | none in either arm |

## Deploy

1. Merge; the migration runner applies sql/524. Until the backfill the new columns are NULL, so `book_equity`
   equals `shareholders_equity` and no P/B or ROE moves.
2. The operator runs `POST /jobs/sec_rebuild/run`. It re-fetches and re-normalises every CIK, so the columns fill,
   the NCI is separated and `book_equity` becomes be_x.
3. Re-run the A/B script after the rebuild. The lost and gained lists should match the published view's change.

The thesis writer's prompt moves to v14: `valuation.pb_ratio` and `valuation.roe` now mean market cap / book equity
and TTM net income / book equity.

## Rollback

`sql/rollback/524_financial_periods_book_equity.sql` recreates `financial_periods_ttm` and `instrument_valuation`
with sql/522's bodies, behind the same dependents check as `sql/rollback/522`, then drops the five columns from both
tables. A revert PR applies it as the next migration together with the reverted ingest, normaliser and thesis code.
The two must ship in one PR: the migration runner reads `sql/*.sql` only, so this file does nothing until that PR
copies it in, and the same PR's `git revert` of this change removes the code that writes the five columns. Code
that still wrote a dropped column would fail on `UndefinedColumn` at the first upsert, not write silently. This is
the same contract as `sql/rollback/522` (#3913).
`tests/test_book_equity_3921_db.py::test_rollback_restores_views` applies it in a transaction and checks the column
lists and the equity-based P/B and ROE.

## Not moved here

`app/services/fair_value_band.py` and `app/services/peer_comparison.py` compute their own P/B and ROE from
`financial_periods_ttm.shareholders_equity`. They pick up the NCI separation, not be_x.

## Tests

- `tests/test_book_equity_3921.py` (fast): the tracked tags and their order; tracked and raw-only stay disjoint; the
  normaliser's SEQ, NCI − MI and NCI-alone branches with their provenance; TXDB, ITCB and the PSTK chain order.
- `tests/test_book_equity_3921_db.py` (db): the canonical merge carries the columns and the concept; `book_equity`
  per part, from the supplying row (an older quarter's parts and a tied FY row); `pb_ratio` in both arms and `roe`
  on be_x; an unchanged value with no new concept filed; be_x ≤ 0 refuses both; the rollback.
- `tests/test_financial_periods_ttm_stock_items_combine.py` and `tests/test_ni_star_concepts_3913_db.py` now treat
  sql/524's body as the deployed one.
