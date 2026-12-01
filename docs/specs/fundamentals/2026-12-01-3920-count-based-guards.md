# #3920: the USD guard and the 18-month bound on every count-based column, and a unit check in the normaliser

**Ticket:** #3920 (follow-up of #3903's P/B, `2026-10-20-3903-pb-total-form.md`, "Not in scope", and of #3919's
departure 4, `2026-10-21-3919-ttm-stock-items-jkp-combine.md`). **Status:** build.

sql/509 gave `instrument_valuation.pb_ratio` two guards. The other count-based and accounting columns had neither, so
P/B and P/E could disagree on a non-USD or stale row. sql/525 puts both guards on every column that sets the cap
against an accounting value, and the age bound on ROE and ROA.

## Source rule

| decision | rule | source |
|---|---|---|
| how long an accounting value is usable | through the month-end 18 months after its period end | JKP `max_data_lag = 18`: `accounting_chars.sas:1075`, `main.sas:92-93` (bkelly-lab/ReplicationCrisis) |
| the date it is judged at | the valuation session, as pb_ratio | sql/509 |
| the currency a cap can be set against | the same currency as the accounting value; every stored fact is USD, and the #3841 cap is in the trading currency | sql/509; the extractor's `_UNIT_PRIORITY` |
| a fact's unit | a monetary column takes the reported currency, a per-share column `<currency>/shares` | us-gaap element data types (`monetaryItemType`, `perShareItemType`) |

## Changes

1. **sql/525**, `instrument_valuation` only, on sql/524's body (#3921's book equity). Output columns, their order
   and types, and the row set are unchanged.
   - Both guards, through one lateral `gc.cap` (NULL unless the currency is `USD` and the session is inside the
     flows' bound): `enterprise_value`, `pe_ratio`, `price_sales`, `p_fcf_ratio`, `fcf_yield`, `ev_revenue`,
     `ev_ebitda`, `dividend_yield`.
   - The flows' period end is `financial_periods_ttm.ttm_end` in the complete arm. In the legacy arm it is the
     snapshot's `as_of_date`, which `fundamentals_snapshot`'s writer sets to the quarter's `period_end_date`. The
     legacy arm's only flow is `fcf_ttm`.
   - `roa` publishes inside the flows' bound. `roe` publishes inside the flows' bound and inside the equity's bound
     (`shareholders_equity_end`: since sql/512 the equity can come from a later FY row). Neither sets a cap against
     the accounts, so the trading currency does not enter.
   - `pb_ratio`, `market_cap_live` and `market_cap_reason` are unchanged. A refused column is NULL; no reason column
     is added, as for pb_ratio.
   - The cap columns read `pit.price_date` (the session wherever a cap exists) rather than `ses.session`, for the
     plan-cost reason sql/513 records. ROE and ROA have no cap, so they read the session.
2. **The normaliser's unit check** (`_fact_unit_fits_column`, applied in `_derive_periods_from_facts` with the other
   per-fact filters). A fact whose concept fills a monetary column (and every raw-only concept, all monetary) is
   kept only in the reported currency. A fact whose concept fills a per-share column is kept only in
   `<currency>/shares`. Share-count columns and `effective_tax_rate` are not checked. Before this, a `Revenues`
   fact tagged in `shares` filled `revenue`, and could displace the currency fact for the same period.

## Residuals

- `financial_periods_ttm`'s own quarterly stock items stay unbounded for its other readers (#3919 departure 4). Every
  `instrument_valuation` column that reads them is now bounded: EV's debt and cash come from the latest quarter
  (whose end is the window end) or a usable FY row, ROE's equity is bounded on its own end, and ROA's assets come
  from the latest quarter or a usable FY row.
- An FY stock item that fills a NULL quarterly item is usable at `CURRENT_DATE` (sql/512), not at the session. Where
  the session lags today it is bounded at the later date. This is unchanged.
- The columns that set no cap and are not returns (margins, `debt_equity_ratio`) are not bounded.

## Acceptance

1. EUR and NULL-currency instruments, both arms: every cap column is NULL and `market_cap_live` publishes; ROE and ROA
   publish. `tests/test_instrument_valuation_count_based_guards.py`.
2. A period ending 2024-02-29: session 2025-08-31 publishes every guarded column, 2025-09-01 refuses them, in both arms.
   Same file.
3. A fact in the wrong unit for its column is dropped and a matching fact is kept, including when both are filed for
   one period. `tests/test_fundamentals_unit_binding_3920.py`.
4. The rollback restores sql/524's shape and rows. Same file as 1.
5. The full-population A/B, `scripts/ab_3920_count_based_guards.py`: see below.

Older view fixtures that inserted instruments with no currency, or snapshots dated 2025-01-01, would now be refused by
the guards. They are moved inside them (currency `USD`, snapshot period end inside the bound), and their assertions are
unchanged.

## A/B

`PYTHONPATH=. uv run python scripts/ab_3920_count_based_guards.py` on the dev database, 2026-12-01 13:39Z. Control was
sql/522's view body, treatment the same guards as a draft sql/523, in one rolled-back REPEATABLE READ transaction. The
dev stack keeps ingesting, so these counts compare only within this run. The script now compares sql/524 with sql/525;
it is re-run at the final commit after #3921 merges, and these numbers are replaced with that run's.

- **Oracle:** PASS over 4,632 rows. Every cell equals the oracle derived from `instruments.currency`,
  `financial_periods_ttm` and `fundamentals_snapshot`.
- **Cap columns:** no cell refused. All 2,831 rows with a published cap trade in USD, and their flows' period end is
  17 to 331 days before the session. This matches the ticket's premise run: today the guards only stop future rows.
- **ROE and ROA:** 11 rows change, 11 `roa` and 10 `roe` cells. Each is a complete TTM window ending more than 18
  months before the session: PBR, PBR.A (2011-09-30), VALE (2012-12-31), FMS (2016-12-31), KXIN (2019-03-31),
  SAIH (2022-03-31), MLGO, HOLO (2023-03-31), TSPH (2023-09-30), VISL (2024-12-31) and CURR (2025-03-31).
- **Latency:** 50 single reads took 0.666 s on control and 0.860 s on treatment. Bulk reads took 20.971 s and 11.543 s
  (cache variance). Both are within 2x.
- **Unit check:** 4,751,506 mapped facts sit in 82 (concept, unit) groups. 61 facts on 16 instrument-concept pairs are
  in a unit their column does not take, all per-share:
  - `pure` EPS, basic and diluted: 15 facts each, on 4 instruments;
  - `pure` `CommonStockDividendsPerShareCashPaid`: 14 facts, on 4 instruments;
  - `pure` `CommonStockDividendsPerShareDeclared`: 6 facts, on 2 instruments;
  - `USD` `DistributionMadeToMemberOrLimitedPartnerDistributionsDeclaredPerUnit`: 11 facts, on 2 instruments.

  No monetary column has a fact in a non-currency unit today. The check takes effect at each instrument's next
  normalisation; no backfill is needed.
- **Panel:** AAPL, GME, HD, JPM and MSFT are unchanged.
