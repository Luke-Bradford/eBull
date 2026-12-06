# #522 — FX data sources for the per-exchange capability matrix

Date: 2026-12-05. Part of #515 workstream 2. Scope: `exchange_id` `1` (FX, after the #514 reclassification). Research only; no app code changed.

## Result

All 11 cells for `1` are `[]` with a reason; see the FX section of [`docs/per-exchange-capability-matrix.md`](../per-exchange-capability-matrix.md). The two cells that were pending (`analyst`, `corporate_events`) are decided as `[]`/defer.

## Sources evaluated

| Source | Probed 2026-12-05 | Licence | Status in eBull | Fixture |
|--------|------------------|---------|-----------------|---------|
| ECB via Frankfurter (`api.frankfurter.dev/v1/latest`) | 200, JSON, no key | Free ECB reference rates, informational | Wired: `fx_rates_refresh` (live, conditional GET on ETag, #275) and `fx_history` (`fx_rates_daily`, time-series, #1594) | `per-exchange-samples/1_frankfurter_USD.json` |
| Fed H.10 (Data Download Program CSV; broad / advanced-economy / EM dollar indices) | 200, CSV, no key. Holidays show `ND` | US-government work, public domain | Not wired | `per-exchange-samples/1_fed_h10_JRXWTFB_N.csv` |
| BoE `XUDLUSS` (USD per GBP, daily) | 200, CSV; needs a custom User-Agent (default agents get 403) | Excluded from the OGL: never commit a body | Wired for tax FX only (`app/providers/implementations/boe.py`, `app/services/tax_fx.py`, #3616) | `per-exchange-samples/1_boe_XUDLUSS.json` (probe metadata only, no rates) |

## Gaps the existing daily refresh does not cover

1. Currency set: Frankfurter is only asked for USD to the other `SUPPORTED_CURRENCIES` (GBP, EUR). ECB publishes about 30 currencies; eToro lists more FX pairs than that. No other pair has a rate.
2. No dollar-strength series: the Fed H.10 broad dollar index (DXY-like; the real DXY is ICE-licensed) is free and fetchable but has no table or job.
3. Single reference source: ECB rates are daily fixings at about 16:00 CET, not intraday. Intraday FX comes from eToro quotes (`quotes_refresh`).
4. BoE and ECB are two separate rate stores (tax `tax_fx_*` vs display `fx_rates_daily`) by design (see `docs/settled-decisions.md`); do not merge them.
5. Weekends and holidays: ECB and H.10 publish nothing (H.10 writes `ND`); readers must carry forward, as `load_fx_rates_for_date` already does.

## Why the capability cells are empty

A currency pair has no issuer, so there are no filings, financials, dividends, insiders, ratings, ESG, owners, officers or business description. Sell-side FX forecasts (`analyst`) are paid. Central-bank meeting dates (`corporate_events`) are published only as HTML pages, with no machine feed, and nothing in the product reads them. CFTC COT positioning is a separate primitive and is deferred.

## Follow-ups (not done here)

- Widen the Frankfurter target list if non-GBP/EUR display currencies are added.
- A Fed H.10 ingest, only if an operator-facing dollar-strength view is wanted.
