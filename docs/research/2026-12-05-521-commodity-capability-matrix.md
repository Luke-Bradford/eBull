# Commodity capability matrix research

Date: 2026-12-05

Scope: exchange IDs `2` (Commodity) and `40` (CME).

This is the research companion for the canonical [per-exchange capability
matrix](../per-exchange-capability-matrix.md). The canonical matrix is the
operator-decision source; this document records the source evaluation and
fixture evidence for the commodity rows.

## Result

| Capability | `2` Commodity | `40` CME |
|------------|---------------|----------|
| filings | `[]` — futures contracts have no issuer filing stream | `[]` — futures contracts have no issuer filing stream |
| fundamentals | `[]` — no issuer financial statements | `[]` — no issuer financial statements |
| dividends | `[]` — contracts do not pay dividends | `[]` — contracts do not pay dividends |
| insider | `[]` — no corporate insider population | `[]` — no corporate insider population |
| analyst | `[]` — LME reference data has no recommendations or target prices | `[]` — CME reference data has no recommendations or target prices |
| ratings | `[]` — no issuer credit or quality rating | `[]` — no issuer credit or quality rating |
| esg | `[]` — no contract-level ESG score or controversy feed | `[]` — no contract-level ESG score or controversy feed |
| ownership | `[]` — CFTC positioning is not beneficial ownership | `[]` — CFTC positioning is not beneficial ownership |
| corporate_events | `["lme"]` — prompt-date and settlement-calendar lifecycle | `["cme"]` — expiry, first-notice and last-trade lifecycle |
| business_summary | `["lme"]` — contract description and terms | `["cme"]` — product description and terms |
| officers | `[]` — a contract has no officers or directors | `[]` — a contract has no officers or directors |

## Sources and fixtures

- `lme`: [LME Copper contract specification](https://www.lme.com/en/metals/non-ferrous/lme-copper/contract-specifications), keyed by trading symbol `CA`; fixture: [`2_lme_CA.json`](per-exchange-samples/2_lme_CA.json). It is suitable only for LME-metal instruments represented by exchange `2`, not as a universal commodity-symbol cross-walk.
- `cme`: [CME Crude Oil contract specification](https://www.cmegroup.com/markets/energy/crude-oil/light-sweet-crude.contractSpecs.html) and [product calendar](https://www.cmegroup.com/CmeWS/mvc/ProductCalendar/Future/425), keyed by product code `CL`; fixture: [`40_cme_CL.json`](per-exchange-samples/40_cme_CL.json).

Both sources are public reference data with no login requirement. They provide
contract terms and lifecycle dates only. They do not make a commodity contract
an issuer or change the settled rule that eToro supplies eBull's prices,
quotes, candles and tradable universe.
