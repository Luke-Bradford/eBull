# #3912: which concept filers used when `net_income` is NULL

Research rung. Nothing here changes the mapping; the mapping change is a follow-up built from these numbers.

## Source

- Script: `scripts/measure_3912_net_income_concepts.py` (read-only).
- Dev DB, 2026-12-01. companyfacts.zip SEC bulk copy of 2026-11-28, sha256
  `5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e`.
- Facts are counted only from `FUNDAMENTALS_FORMS` filings (10-K, 10-Q, 20-F, 40-F and amendments). DEF 14A
  pay-versus-performance facts are left out.
- "Discrete" means a USD fact of 80 to 100 days ending on the quarter's end. "YTD" means only a longer fact ends there.

## Population

The population is every complete-TTM row of `financial_periods_ttm` with `net_income_ttm` NULL. It now has
**304 instruments** (the ticket's 309 was measured on 2026-10-19). Their windows hold 1,216 quarters, and **863 of
those have `net_income` NULL**.

| NULL quarters in the window | instruments |
|---|---|
| 1 | 97 |
| 2 | 20 |
| 3 | 22 |
| 4 | 165 |

Every instrument has an SEC CIK and a companyfacts entry. 668 of the 863 quarters have `eps_diluted` and
`shares_diluted` populated.

## What the filers used

Candidate concept at a NULL quarter's end:

| concept | discrete | YTD only | absent |
|---|---|---|---|
| us-gaap:NetIncomeLoss | 12 | 56 | 795 |
| us-gaap:ProfitLoss | 520 | 211 | 132 |
| us-gaap:NetIncomeLossAvailableToCommonStockholdersBasic | 395 | 162 | 306 |
| us-gaap:NetIncomeLossAvailableToCommonStockholdersDiluted | 170 | 67 | 626 |
| us-gaap:IncomeLossFromContinuingOperations | 43 | 29 | 791 |
| us-gaap:NetIncomeLossAttributableToParentDiluted | 4 | 3 | 856 |
| ifrs-full:ProfitLoss / ProfitLossAttributableToOwnersOfParent | 0 | 0 | 863 |

The first candidate present, in the table's order, per NULL quarter:

- **us-gaap:ProfitLoss: 691**;
- us-gaap:NetIncomeLoss: 68 (see "Q4 quarters" below);
- us-gaap:NetIncomeLossAvailableToCommonStockholdersBasic: 18;
- none of the candidates: 86.

Per instrument, 195 use `ProfitLoss` alone, 41 `NetIncomeLoss` alone (Q4 only), 16 a mix of the two, and 6 at
least partly `NetIncomeLossAvailableToCommonStockholdersBasic`. 37 have no candidate and 10 more have a candidate for
only some quarters.

**BKNG** tags `NetIncomeLossAvailableToCommonStockholdersBasic` in every window quarter (2025-12-31 to 2026-09-30).
Since 2024 it has filed no `NetIncomeLoss` in any 10-Q or 10-K; that concept appears only in its proxy statements.

### Q4 quarters with an annual NetIncomeLoss

139 NULL quarters already have a `NetIncomeLoss` row in `financial_facts_raw`. Almost all are Q4s whose only fact is
the 364-day annual one, often from a DEF 14A. Q4 is the annual figure minus the nine-month YTD. That subtraction
fails because Q1 to Q3 have no `NetIncomeLoss`. So these are the same concept gap and get fixed with it.

## Value check

Each candidate's discrete value is compared with the quarter's own `eps_diluted × shares_diluted`. That product is a
proxy: diluted EPS can include convertible or OP-unit adjustments.

| candidate | within 2% | 2–10% | outside 10% | no discrete fact |
|---|---|---|---|---|
| ProfitLoss | 235 | 117 | 114 | 198 |
| ProfitLoss − NetIncomeLossAttributableToNoncontrollingInterest | 285 | 89 | 92 | 198 |
| NetIncomeLossAvailableToCommonStockholdersBasic | 271 | 67 | 22 | 304 |
| NetIncomeLossAvailableToCommonStockholdersDiluted | 137 | 21 | 3 | 504 |

(4 quarters have a zero proxy.) 225 NULL quarters carry a non-zero discrete
`NetIncomeLossAttributableToNoncontrollingInterest`. So `ProfitLoss` is consolidated income including the
non-controlling share. Used as an alias for `NetIncomeLoss`, it would overstate those quarters.

## Coverage of a fallback chain

With the chain `NetIncomeLoss` → `NetIncomeLossAvailableToCommonStockholdersBasic` → `ProfitLoss` (discrete or YTD
fact present at the quarter's end):

- 257 instruments have every NULL quarter covered;
- 10 have some covered;
- 37 have none covered.

The 86 quarters with no candidate are mostly 2025–2026 (81). 5 are stale windows from 2013, 2014 and 2023 (for
example AEM, a 40-F filer whose last 10-Q quarters are from 2013–2014). Some period ends are not calendar quarters
(ARAI 2026-04-10, 2026-05-12 and 2026-08-13), which points at a period-identification problem, not a concept gap.

## Recommendation for the mapping change

1. Keep `NetIncomeLoss` first.
2. Fall back to `NetIncomeLossAvailableToCommonStockholdersBasic`. It agrees best with the per-share proxy (22 of
   360 outside 10%). It is earnings to common holders after preferred dividends, which is the right numerator for
   P/E. For other `net_income` readers it is lower than parent net income by the preferred dividend, and the spec
   for the change has to state that.
3. Fall back last to `ProfitLoss` minus `NetIncomeLossAttributableToNoncontrollingInterest` (0 when absent). This is
   a derived value: it needs the NCI concept tracked and a combine step, not a plain alias in `TRACKED_CONCEPTS`.
   A plain `ProfitLoss` alias would overstate the 225 quarters with a non-zero NCI share.
4. Apply the same chain to the FY and YTD facts, so Q4 decumulation works for the 139 annual-only Q4s.

Left out of the mapping change: the 37 instruments with no candidate. They need a separate look at stale windows and
non-quarter period ends.
