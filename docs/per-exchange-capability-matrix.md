# Per-exchange-id capability matrix

Date: 2026-04-26
Status: Skeleton (PR 2 of [#515](https://github.com/Luke-Bradford/eBull/pull/515)). Region cells populated by each per-region investigation ticket.

This matrix is workstream 2's deliverable. One column per `exchange_id` row in the live `exchanges` table, one row per v1 capability. Cells carry the operator-decided `providers: list[CapabilityProvider]` value plus a free-text rationale. Empty list = "no source picked" (covers BOTH "no public source available" AND "available but not decision-relevant on this venue, defer").

## Granularity contract

Per [`docs/proposals/etl/complete-coverage.md`](superpowers/specs/2026-04-26-complete-coverage-spec.md):

| Artefact | Granularity |
|----------|-------------|
| Matrix rows | 11 v1 capabilities |
| Matrix columns | per-`exchange_id` row in the `exchanges` table (51 venues) |
| Sample fixtures | per (`exchange_id`, provider) pair under `docs/research/per-exchange-samples/` |
| Investigation tickets | one per region (8 tickets — UK / EU / Asia / MENA / Crypto / Commodity / FX / Canada) |
| Operator sign-off | per-`exchange_id` provider list — one cell per (capability × venue) |

## v1 capabilities (11 rows per region)

`filings` · `fundamentals` · `dividends` · `insider` · `analyst` · `ratings` · `esg` · `ownership` · `corporate_events` · `business_summary` · `officers`

Excluded: `news` (#198), `options`, `short_interest` (deferred follow-up).

## Provider enum

See `CAPABILITY_PROVIDERS` in the spec. Empty list (= `[]`) is the canonical absence-of-provider state.

## Provider-tag drift note

The provider tags below (`sec_xbrl`, `sec_dividend_summary`, `sec_8k_item_801`, etc.) include both:

- Tags ALREADY present in eBull's live provenance strings (`sec_xbrl`, `sec_dividend_summary` per `app/api/instruments.py`).
- Tags spec-proposed by `CAPABILITY_PROVIDERS` that don't yet match a live provenance string (`sec_8k_item_801`, `sec_form4`, `sec_13f`, `sec_13d_13g`, `sec_10k_item1`).

Per the #515 spec, PR 3 does the explicit reconciliation: the schema migration audits the live set and aligns the enum so `data_present[provider]` joins to the right SQL EXISTS check without a translation layer. PR 2 surfaces the operator's *decided* provider list; PR 3 makes those values match the implementation reality.

## US (already covered — document only)

Investigation: NONE — SEC EDGAR already wired since pre-#515. FMP retired in #532 (free regulated-source-only posture).

| Capability | `4` Nasdaq | `5` NYSE | `19` OTC Markets | `20` CBOE | `33` RTH |
|------------|------------|----------|------------------|-----------|----------|
| filings | `["sec_xbrl"]` | `["sec_xbrl"]` | `["sec_xbrl"]` | `["sec_xbrl"]` | `["sec_xbrl"]` |
| fundamentals | `["sec_xbrl"]` | `["sec_xbrl"]` | `["sec_xbrl"]` | `["sec_xbrl"]` | `["sec_xbrl"]` |
| dividends | `["sec_8k_item_801"]` | `["sec_8k_item_801"]` | `["sec_8k_item_801"]` | `["sec_8k_item_801"]` | `["sec_8k_item_801"]` |
| insider | `["sec_form4"]` | `["sec_form4"]` | `["sec_form4"]` | `["sec_form4"]` | `["sec_form4"]` |
| analyst | `[]` | `[]` | `[]` | `[]` | `[]` |
| ratings | `[]` | `[]` | `[]` | `[]` | `[]` |
| esg | `[]` | `[]` | `[]` | `[]` | `[]` |
| ownership | `["sec_13f", "sec_13d_13g"]` | `["sec_13f", "sec_13d_13g"]` | `["sec_13f", "sec_13d_13g"]` | `["sec_13f", "sec_13d_13g"]` | `["sec_13f", "sec_13d_13g"]` |
| corporate_events | `["sec_8k_events"]` | `["sec_8k_events"]` | `["sec_8k_events"]` | `["sec_8k_events"]` | `["sec_8k_events"]` |
| business_summary | `["sec_10k_item1"]` | `["sec_10k_item1"]` | `["sec_10k_item1"]` | `["sec_10k_item1"]` | `["sec_10k_item1"]` |
| officers | `[]` | `[]` | `[]` | `[]` | `[]` |

Notes:

- `ratings` / `esg` / `officers` rows empty across US: not currently ingested. Defer to follow-up specs (out of #515 scope).
- `13F-HR` / `13D` / `13G` ingest is NOT yet wired (no `sec_13f` table exists today). Listed in `providers` per the spec contract that `providers` = "operator's decision list, possibly before wiring"; `data_present[provider]` will report `false` until each is implemented in its own PR.

## UK — investigation ticket #516

Status: investigated 2026-12-05. Venues: `7` LSE, `42` LSE_AIM, `43` LSE AIM Auction, `44` LSE Auction.

All four venues get the same provider list. `43` and `44` are auction-session venues for the same issuers as `42` and `7`; the issuer-level sources below do not depend on the trading session. Capability data is keyed by issuer, not by venue.

| Capability | `7` LSE | `42` LSE_AIM | `43` LSE AIM Auction | `44` LSE Auction |
|------------|---------|--------------|----------------------|------------------|
| filings | `["companies_house", "fca_nsm"]` | `["companies_house", "fca_nsm"]` | `["companies_house", "fca_nsm"]` | `["companies_house", "fca_nsm"]` |
| fundamentals | `[]` | `[]` | `[]` | `[]` |
| dividends | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` |
| insider | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` |
| analyst | `[]` | `[]` | `[]` | `[]` |
| ratings | `[]` | `[]` | `[]` | `[]` |
| esg | `[]` | `[]` | `[]` | `[]` |
| ownership | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` |
| corporate_events | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` | `["fca_nsm"]` |
| business_summary | `[]` | `[]` | `[]` | `[]` |
| officers | `["companies_house"]` | `["companies_house"]` | `["companies_house"]` | `["companies_house"]` |

### Provider tags (proposed, new to the enum)

- `companies_house` — Companies House REST API (statutory registry).
- `fca_nsm` — FCA National Storage Mechanism. Every UK-listed issuer must file regulated announcements (the same text that RNS and the other approved news services distribute) here. This is the free, regulator-run copy.

Neither tag exists in `CAPABILITY_PROVIDERS` yet; PR 3's enum reconciliation adds them. Nothing is ingested today, so `data_present` will report `false` for both until each is wired.

### Sources

| Source | URL pattern | Auth | Coverage depth | Refresh cadence | Mapping primitive |
|--------|-------------|------|----------------|-----------------|-------------------|
| Companies House filing history | `https://api.company-information.service.gov.uk/company/{number}/filing-history` | Free API key (HTTP Basic, key as username). Verified: no header gives HTTP 401 `Empty Authorization header`. | Full: every statutory filing, with category, date and a document link. | Filings appear within a day of acceptance. Poll per company daily. | Companies House company number (8 chars, e.g. `00048839`). |
| Companies House officers | `https://api.company-information.service.gov.uk/company/{number}/officers` | Free API key | Full: current and resigned officers, roles, appointment dates. | Poll weekly. Changes are slow. | Company number. |
| Companies House public page | `https://find-and-update.company-information.service.gov.uk/company/{number}` | None | HTML only (for people, not machines). | n/a | Company number. |
| FCA NSM | `https://data.fca.org.uk/#/nsm/nationalstoragemechanism` (portal), `https://api.data.fca.org.uk/search?index=fca-nsm-searchdata` (JSON search behind it) | None for the portal. See "Not verified". | Headline plus linked document. Category is a free-text headline; amounts and dates sit in the document body. | Intraday: announcements are filed as released. | LEI or issuer name. No ISIN or company number key in the portal. |
| LSE RNS | `https://www.londonstockexchange.com/news` | Free to read in a browser. No licensed machine feed found. | Headline plus document. | Intraday | Ticker (TIDM). |

Rate limit for Companies House: 600 requests per 5 minutes per key. A universe of a few hundred UK issuers fits inside that on a daily poll.

### Not verified

- Authenticated Companies House payloads were not captured. No API key was available to this run, so `filing-history` and `officers` response shapes come from Companies House's published API reference, not from a saved call. The saved fixture is the unauthenticated 401 (proof of the auth model) plus the public page for Barclays.
- `londonstockexchange.com` was not reachable from the sandbox, so LSE RNS could not be tested at all.
- The FCA NSM JSON search endpoint answered `Invalid index` for `index=fca-nsm-searchdata` on every request body tried. Either the index name changed or the call needs an input this run lacked. The portal exists but a working query was not captured. Wiring `fca_nsm` needs a short spike to find the live query form first.
- The instrument to company-number crosswalk is not captured. The likely route is eToro symbol to ISIN, then ISIN to LEI (FCA FIRDS reference files, anonymous: `https://api.data.fca.org.uk/fca_data_firds_files`), then LEI to company number (GLEIF registration-authority id `RA000585` is Companies House). Each hop is untested.

### Per-cell rationale

| Capability | Decision and why |
|------------|------------------|
| filings | `companies_house` for statutory filings (full depth, free). `fca_nsm` for regulated announcements. LSE RNS dropped as a tag: same content as NSM, no verified machine access. |
| fundamentals | Empty. Companies House holds accounts, but small and AIM issuers often file abridged or micro-entity accounts, and large ones file mixed formats. Coverage depth was not measured, so no source is picked. Revisit with a measured sample. |
| dividends | `fca_nsm`, headline-only. Dividend declarations are announcements with the amount in free text. Good for event dates, not a clean amount series. |
| insider | `fca_nsm`, headline-only. Director and PDMR dealing notices are required announcements, filed as text. No structured Form 4 equivalent. |
| analyst | Empty. No free regulated source for broker estimates. |
| ratings | Empty. No free regulated source. |
| esg | Empty. No free regulated source. |
| ownership | `fca_nsm`, headline-only. "Holding(s) in Company" notices (TR-1) are announcements. Shareholder name and percentage are in the body. No 13F equivalent for UK holders. |
| corporate_events | `fca_nsm`, headline-only. Results, trading updates, placings, AGM and M&A notices are all announcements. |
| business_summary | Empty. Companies House gives name, SIC code and registered address, which is classification, not a business description. The description sits in annual-report PDFs. |
| officers | `companies_house`, full depth. |

### Fixtures

Under [`research/per-exchange-samples/`](research/per-exchange-samples/):

- `7_companies_house_00048839.json` — unauthenticated `filing-history` call for Barclays PLC: HTTP 401, shows the auth model.
- `7_companies_house_00048839_public_page.json` — text excerpt of the public Barclays PLC register page (status, SIC 64191, accounts dates).

No fixtures for `42`, `43`, `44` (same issuer-level sources; no AIM sample captured) or for `fca_nsm` / `lse_rns` (see "Not verified").

## EU — investigation ticket #517

Venues: 22 EU venues across `6` FRA / `9` Paris / `10` Madrid / `11` Borsa Italiana / `12` SIX / `14` Oslo / `15` Stockholm / `16` Copenhagen / `17` Helsinki / `22` Lisbon / `23` Brussels / `30` Amsterdam / `32` Vienna / `34` Dublin EN / `35` Prague / `36` Warsaw / `37` Budapest / `38` Xetra ETFs / `50` Nasdaq Iceland / `51` Tallinn / `52` Vilnius / `53` Riga.

Source candidates: ESMA register (pan-EU regulatory data), national regulators (BaFin/AMF/CONSOB/AFM/CMVM/...), Euronext announcements (Paris/Amsterdam/Brussels/Lisbon/Dublin). No paid providers (free regulated-source-only posture per #532).

One per-venue capability table follows; every cell `_pending #517_` until investigation lands.

### `6` — FRA

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `9` — Euronext Paris

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `10` — Bolsa De Madrid

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `11` — Borsa Italiana

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `12` — SIX Switzerland

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `14` — Oslo

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `15` — Stockholm

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `16` — Copenhagen

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `17` — Helsinki

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `22` — Euronext Lisbon

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `23` — Euronext Brussels

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `30` — Euronext Amsterdam

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `32` — Vienna

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `34` — Dublin EN

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `35` — Prague

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `36` — Warsaw

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `37` — Budapest

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `38` — Xetra ETFs

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `50` — Nasdaq Iceland

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `51` — Nasdaq Tallinn

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `52` — Nasdaq Vilnius

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

### `53` — Nasdaq Riga

| Capability | Providers |
|------------|-----------|
| filings | _pending #517_ |
| fundamentals | _pending #517_ |
| dividends | _pending #517_ |
| insider | _pending #517_ |
| analyst | _pending #517_ |
| ratings | _pending #517_ |
| esg | _pending #517_ |
| ownership | _pending #517_ |
| corporate_events | _pending #517_ |
| business_summary | _pending #517_ |
| officers | _pending #517_ |

## Asia — investigation ticket #518

Venues: `13` TYO, `21` Hong Kong Exchanges, `31` Sydney, `45` Shenzhen, `46` Shanghai, `47` NSE India, `49` Singapore, `54` Korea Exchange, `55` Taiwan SE, `56` Tokyo Stock Exchange.

Source candidates: HKEX disclosure, TDnet/EDINET (Japan), ASX announcements (AU), KRX/KIND (Korea), TWSE/MOPS (Taiwan), SSE/SZSE (China), NSE/BSE India, SGX (Singapore). One per-venue capability table follows.

### `13` — TYO

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `21` — Hong Kong Exchanges

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `31` — Sydney

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `45` — Shenzhen

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `46` — Shanghai

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `47` — NSE India

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `49` — Singapore

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `54` — Korea Exchange

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `55` — Taiwan SE

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

### `56` — Tokyo Stock Exchange

| Capability | Providers |
|------------|-----------|
| filings | _pending #518_ |
| fundamentals | _pending #518_ |
| dividends | _pending #518_ |
| insider | _pending #518_ |
| analyst | _pending #518_ |
| ratings | _pending #518_ |
| esg | _pending #518_ |
| ownership | _pending #518_ |
| corporate_events | _pending #518_ |
| business_summary | _pending #518_ |
| officers | _pending #518_ |

## MENA — investigation ticket #519

Venues: `24` Tadawul, `39` Dubai Financial Market, `41` Abu Dhabi.

Source candidates: Tadawul disclosure portal (Saudi Arabia), ADX disclosure (Abu Dhabi), DFM disclosure (Dubai). One per-venue capability table follows.

### `24` — Tadawul

| Capability | Providers |
|------------|-----------|
| filings | _pending #519_ |
| fundamentals | _pending #519_ |
| dividends | _pending #519_ |
| insider | _pending #519_ |
| analyst | _pending #519_ |
| ratings | _pending #519_ |
| esg | _pending #519_ |
| ownership | _pending #519_ |
| corporate_events | _pending #519_ |
| business_summary | _pending #519_ |
| officers | _pending #519_ |

### `39` — Dubai Financial Market

| Capability | Providers |
|------------|-----------|
| filings | _pending #519_ |
| fundamentals | _pending #519_ |
| dividends | _pending #519_ |
| insider | _pending #519_ |
| analyst | _pending #519_ |
| ratings | _pending #519_ |
| esg | _pending #519_ |
| ownership | _pending #519_ |
| corporate_events | _pending #519_ |
| business_summary | _pending #519_ |
| officers | _pending #519_ |

### `41` — Abu Dhabi

| Capability | Providers |
|------------|-----------|
| filings | _pending #519_ |
| fundamentals | _pending #519_ |
| dividends | _pending #519_ |
| insider | _pending #519_ |
| analyst | _pending #519_ |
| ratings | _pending #519_ |
| esg | _pending #519_ |
| ownership | _pending #519_ |
| corporate_events | _pending #519_ |
| business_summary | _pending #519_ |
| officers | _pending #519_ |

## Crypto — investigation ticket #520

Venues: `8` Digital Currency.

Source candidates: CoinGecko (market cap, exchange listings, on-chain summary), Glassnode (on-chain metrics, free tier).

| Capability | `8` Digital Currency |
|------------|----------------------|
| filings | `[]` (no regulator-style filings; rationale per #520) |
| fundamentals | `[]` (no IS/BS/CF for crypto) |
| dividends | `[]` (n/a — staking yields are a separate primitive) |
| insider | `[]` (no Form-4 equivalent) |
| analyst | _pending #520_ |
| ratings | _pending #520_ |
| esg | _pending #520_ |
| ownership | _pending #520_ (large-holder concentration via on-chain — distinct from SEC-style 13F) |
| corporate_events | _pending #520_ (token-level events: forks, halvings, governance proposals) |
| business_summary | _pending #520_ (project description from CoinGecko) |
| officers | `[]` (n/a) |

Pre-decided empties reflect "no SEC-style equivalent on this venue, no plan to ingest". Pending cells need operator decision per #520 investigation.

## Commodity — investigation ticket #521

Venues: `2` Commodity, `40` CME.

Source candidates: CME Group reference data (futures spec), LME (metals).

| Capability | `2` Commodity | `40` CME |
|------------|---------------|----------|
| filings | `[]` | `[]` |
| fundamentals | `[]` | `[]` |
| dividends | `[]` | `[]` |
| insider | `[]` | `[]` |
| analyst | _pending #521_ | _pending #521_ |
| ratings | `[]` | `[]` |
| esg | `[]` | `[]` |
| ownership | `[]` (CFTC COT — separate from equity ownership; defer) | `[]` |
| corporate_events | _pending #521_ (contract roll dates, expiries) | _pending #521_ |
| business_summary | _pending #521_ (contract spec) | _pending #521_ |
| officers | `[]` | `[]` |

Most cells legitimately empty — commodities don't carry equity-style data. Pending cells are the few that map.

## FX — investigation ticket #522

Venues: `1` FX.

Source candidates: ECB Frankfurter (already wired #275 for daily rates), Fed (DXY + USD pairs), BoE (GBP pairs).

| Capability | `1` FX |
|------------|--------|
| filings | `[]` |
| fundamentals | `[]` |
| dividends | `[]` |
| insider | `[]` |
| analyst | _pending #522_ (rate-direction sell-side?) |
| ratings | `[]` |
| esg | `[]` |
| ownership | `[]` |
| corporate_events | _pending #522_ (central bank meeting calendar) |
| business_summary | `[]` (n/a — pairs, not entities) |
| officers | `[]` |

FX is heavily "no-source" by nature. Document existing #275 coverage in #522 and identify the few rate-meta cells worth filling.

## Canada — investigation ticket #523

Venues: `18` Toronto, `48` TSX Venture.

Source candidates: TMX Group reference data (TSX + TSX Venture), SEDAR+ (Canadian regulatory filings — successor to SEDAR).

| Capability | `18` Toronto | `48` TSX Venture |
|------------|--------------|------------------|
| filings | _pending #523_ | _pending #523_ |
| fundamentals | _pending #523_ | _pending #523_ |
| dividends | _pending #523_ | _pending #523_ |
| insider | _pending #523_ | _pending #523_ |
| analyst | _pending #523_ | _pending #523_ |
| ratings | _pending #523_ | _pending #523_ |
| esg | _pending #523_ | _pending #523_ |
| ownership | _pending #523_ | _pending #523_ |
| corporate_events | _pending #523_ | _pending #523_ |
| business_summary | _pending #523_ | _pending #523_ |
| officers | _pending #523_ | _pending #523_ |

Note: Canada also pending an `asset_class` vocabulary extension (currently rows stay `unknown` per #514; #523 may propose `na_equity` or similar).

## CFD — out of scope

Venue `3` CFD: cross-asset wrapper, no native data source. Excluded from investigation per the spec's region table.

## Acceptance

PR 2 ships:

- [x] This matrix doc — skeleton with US row populated, every non-US cell either pre-decided empty (with rationale) or marked `_pending #51X_`.
- [x] `docs/research/per-exchange-samples/` directory with README pinning the filename pattern.
- [x] All 8 region tickets filed (#516–#523) with their venue list + source candidates.

PR 2 does NOT ship:

- Filled-in non-US cells (those are each region ticket's deliverable).
- External-source sample fixtures (those land per region ticket as the operator/agent investigates).
- Code changes — capability schema lands in PR 3.

## Operator sign-off

Required: confirm the US row + the pre-decided `[]` cells (crypto / commodity / fx) before each region ticket investigates the rest. Region tickets land their cells against this skeleton.
