# #3916: `dividends_paid` reads the common-stock concept first and records its concept

**Ticket:** #3916 (follow-up of #3903's dividend yield, `2026-10-19-3903-dividend-yield-total-form.md`, "Not in
scope"). **Status:** build.

Since sql/507, `instrument_valuation.dividend_yield` is the window's four observed `dividends_paid` members over the
PIT market cap, so a wrong member is a wrong published yield.

## Source rule

| decision | rule | source |
|---|---|---|
| the dividend total | cash dividends to the parent's common holders: `PaymentsOfDividendsCommonStock`, "ordinary dividends to common shareholders of the parent entity" | us-gaap element definition (companyfacts `description`, printed by `scripts/measure_3903_dividend_premise.py` section 12) |
| the generic concept | `PaymentsOfDividends` covers "common shareholders, preferred shareholders and noncontrolling interests": a last resort, recorded as such | same |
| a quarter from year-to-date cash flows | Q2, Q3 = YTD_n − YTD_n−1 within one concept; Q4 = FY − nine months on the FY filing's basis (#3914), else FY − Q1 − Q2 − Q3 | 17 CFR 210.10-01(c); `_resolve_flow_leaves`, `_q4_on_fy_basis` |
| a quarter with no payment fact | NULL, never an imputed zero | local rule, below |

No rule fixes how to read a filer that tags only the generic concept and files no deduction (GM). This spec does not
guess one: it records the concept, so a reader can refuse the member.

## Changes

1. **Concept order.** `TRACKED_CONCEPTS["dividends_paid"]` is `PaymentsOfDividendsCommonStock`, the three partnership
   concepts, then `PaymentsOfDividends`. A filing that tags both (XRX, PRI's 10-K) stores the common figure.
2. **Concept provenance.** `PeriodRow.dividends_paid_concept`, stored as `financial_periods_raw` and
   `financial_periods.dividends_paid_concept` (sql/521, nullable TEXT): the concept the cell was read from. A Q4 on
   the FY basis takes the FY concept. A Q4 from FY − Q1 − Q2 − Q3 takes the lowest-priority concept among its four
   operands, since the difference is no more common-only than its weakest operand.
3. **Mixed-concept Q4s are kept.** Filers tag one cash-flow line `PaymentsOfDividends` in 10-Qs and
   `PaymentsOfDividendsCommonStock` in the 10-K (PPG, COST, BDX). A guard refusing FY − ΣQ across two concepts lost
   25 good Q4s and unpublished 11 yields in the A/B, so it was dropped. PRI's defect was a 10-K filing both concepts,
   which item 1 fixes.
4. **Newly tracked, raw-only** (`RAW_ONLY_CONCEPTS`, stored in `financial_facts_raw`, never a `dividends_paid` value):
   `PaymentsOfOrdinaryDividends`, `PaymentsOfCapitalDistribution` (specials),
   `PaymentsOfDividendsPreferredStockAndPreferenceStock`, `PaymentsOfDividendsMinorityInterest` and
   `DividendsCommonStockCash`. Readers and the acceptance screen can use them from the database instead of
   companyfacts. `PaymentsOfOrdinaryDividends` stays out of the column: read into it, the A/B's re-fetch arm put BAC at
   1.195× its filed common cash declared (preferred inside) and raised the generic-concept candidates from 21 to 22.
5. **Imputed zeros: none.** The normaliser stores NULL for a quarter with no payment fact, so the sql/507 window is
   unchanged. #3903 measured NULL members that were real payments the normaliser missed, so a zero imputed from
   absence would publish a wrong yield.

## Full-population A/B

`PYTHONPATH=. uv run python scripts/ab_3916_dividends_paid.py --companyfacts .scratch/companyfacts.zip` (read-only;
control is main's concept order on the same facts).

Run at code `2702e0c` + working tree (before item 4 made `PaymentsOfOrdinaryDividends` raw-only), 2026-12-01:

- 5,349 instruments; no row set and no column other than `dividends_paid` changed.
- 307 cells changed over 63 instruments. 242 were `PaymentsOfDividends` → `PaymentsOfDividendsCommonStock`, 32 went to
  the LLC partnership concept, and 25 + 3 + 4 + 1 were derived Q4s.
- 19 published yields move and every one is traced to a changed member; none is lost. Examples: XRX 32.41 → 17.29,
  PRI 3.14 → 1.63, NLY 15.72 → 11.96, PSEC 40.02 → 31.11, AMSF 18.80 → 14.61, CWBC 2.44 → 1.68. NL gains one
  (its negative generic Q4 becomes a positive common Q4).
- Against the #3903 filing rule: windows with a member defect or a missed member, 22 control; the treatment fixes
  AMSF, CCOI, CWBC, GLPI, HSTM, HTLD, NL, NLY, PKBK, PRI. Generic-concept candidates (a generic member, stored ÷
  filed `DividendsCommonStockCash` outside [0.95, 1.05]): 21 control, 17 treatment. XRX, XRXDW, CWBC, NL and VOYA.US
  leave the list; RRR joins it.

**Staleness.** Main's own rule differs from 124 stored window members (`stored differs from main's rule`, section 1).
Among them is SSNC's Q4 2025: stored 3.9M, today's code 65.5M, derived before #3914. Every re-normalise removes this
staleness, so the backfill fixes these members with or without this change.

## Backfill and acceptance (after merge)

The dev stack runs main, and the raw-only concepts need a re-fetch, so both steps run after merge:

1. `POST /jobs/sec_rebuild/run` on the dev DB (re-fetch and re-normalise); wait for the pending count to reach zero.
2. Re-run the #3903 acceptance (`scripts/measure_3903_dividend_acceptance.py`, sections 3–4) and this A/B. Expected:
   the generic-concept candidate count and the member-defect count both lower than the control counts above, and
   `financial_periods.dividends_paid_concept` non-NULL wherever `dividends_paid` is.

## Rollback

A revert PR restores the concept order and adds `sql/rollback/521_financial_periods_dividends_paid_concept.sql` as
the next migration. A re-normalise then restores the old members.
