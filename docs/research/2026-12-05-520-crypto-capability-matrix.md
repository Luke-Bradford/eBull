# Digital Currency capability assessment

Date: 2026-12-05  
Scope: `exchange_id` `8` (Digital Currency)  
Candidates: `coingecko`, `glassnode`

## Decision

Pick `coingecko` only for `business_summary`. Its coin-detail response supplies a
project narrative keyed by the provider-native coin ID (for example, `bitcoin`),
which is the closest crypto analogue to a business description. All other v1
capabilities are `[]` deliberately. The candidates do not provide a regulated
issuer record, beneficial-owner register, or structured corporate-event calendar;
mapping their adjacent data into those labels would make the capability panel
misleading.

## Source assessment

| Provider | URL pattern | Access | Coverage and cadence | Mapping primitive | Result |
|----------|-------------|--------|----------------------|-------------------|--------|
| `coingecko` | `https://api.coingecko.com/api/v3/coins/{coin_id}` | Demo/free API key | Token metadata, project description, market data and exchange tickers; response changes with source updates | CoinGecko `coin_id` (e.g. `bitcoin`), not eToro symbol | Picked for `business_summary` only. Market cap and exchange listings are not a v1 capability. |
| `glassnode` | `https://api.glassnode.com/v1/metrics/{path}?a={asset}&api_key={key}` | API key; free access is metric-limited | Address, transaction and supply metrics at the metric interval | Glassnode asset code (e.g. `BTC`) | Not picked. Addresses and flows do not establish beneficial or institutional ownership. |

## Capability decisions

| Capability | Providers | Rationale |
|------------|-----------|-----------|
| filings | `[]` | Tokens do not have an issuer filing index comparable to company filings. |
| fundamentals | `[]` | No issuer income statement, balance sheet or cash flow exists for a token. |
| dividends | `[]` | Staking and protocol rewards are not dividends; a separate primitive would be required. |
| insider | `[]` | Neither provider has an officer/director transaction register. |
| analyst | `[]` | Neither provider publishes analyst recommendations or price targets. |
| ratings | `[]` | Neither provider supplies a maintained credit or quality rating. |
| esg | `[]` | Neither provider supplies ESG scores plus controversy coverage. |
| ownership | `[]` | Glassnode measures blockchain addresses, not attributable beneficial or institutional owners. |
| corporate_events | `[]` | Neither provider offers a complete structured calendar for forks, halvings and governance actions. |
| business_summary | `["coingecko"]` | CoinGecko coin details provide a descriptive project narrative. |
| officers | `[]` | A decentralised token has no generally applicable officer register. |

## Fixtures

The representative Bitcoin fixtures retain only fields relevant to this
assessment. CoinGecko's fixture is a detail-response shape. Glassnode's fixture
is the unauthenticated access boundary for the metric endpoint: a key must be
provisioned before any metric payload can be read, and no metric is therefore
claimed as coverage. Both identifiers are provider-native rather than eToro
symbols.

- [`8_coingecko_BTC.json`](per-exchange-samples/8_coingecko_BTC.json)
- [`8_glassnode_BTC.json`](per-exchange-samples/8_glassnode_BTC.json)
