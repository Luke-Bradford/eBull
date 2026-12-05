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

Venues: `7` LSE, `42` LSE_AIM, `43` LSE AIM Auction, `44` LSE Auction.

| Capability | `7` LSE | `42` LSE_AIM | `43` LSE AIM Auction | `44` LSE Auction |
|------------|---------|--------------|----------------------|------------------|
| filings | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| fundamentals | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| dividends | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| insider | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| analyst | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| ratings | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| esg | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| ownership | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| corporate_events | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| business_summary | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |
| officers | _pending #516_ | _pending #516_ | _pending #516_ | _pending #516_ |

Source candidates to evaluate: Companies House (free, full filings + officers + accounts), LSE RNS (free announcements). Working hypothesis: filings/officers via Companies House; dividends + corporate_events via LSE RNS; fundamentals via Companies House XBRL where coverage exists, otherwise empty (free regulated-source-only posture per #532).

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
| filings | `["tdnet", "edinet"]` — TDnet timely disclosure list (HTML, free, no key; fixture `56_tdnet_2138.json`) + EDINET API v2 for securities reports (free key required). |
| fundamentals | `["edinet"]` — EDINET XBRL in securities/quarterly reports. TDnet 決算短信 XBRL is a secondary source. Key required; not fetched here. |
| dividends | `["tdnet"]` — Dividend forecast/decision notices published on TDnet. |
| insider | `[]` — No free structured director-dealing feed; EDINET covers large holders, not officer trades. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — No free regulated source. |
| ownership | `["edinet"]` — Large-shareholding reports (大量保有報告書) via EDINET. |
| corporate_events | `["tdnet"]` — TDnet notices (M&A, buybacks, earnings, revisions). |
| business_summary | `["edinet"]` — 有価証券報告書 "business description" section. |
| officers | `["edinet"]` — 有価証券報告書 "officers" section. |

### `21` — Hong Kong Exchanges

| Capability | Providers |
|------------|-----------|
| filings | `["hkex"]` — HKEXnews title search (free). Landing page reachable; search is form-driven so no fixture captured. |
| fundamentals | `[]` — Financial statements are PDF only; no free structured feed. |
| dividends | `["hkex"]` — Dividend announcements on HKEXnews. |
| insider | `["hkex"]` — Disclosure of Interests (SFO Part XV) director/CEO dealings on HKEXnews. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — ESG reports are PDF only; no structured feed. |
| ownership | `["hkex"]` — Substantial shareholder DI filings on HKEXnews. |
| corporate_events | `["hkex"]` — Announcements and circulars on HKEXnews. |
| business_summary | `[]` — Only inside annual-report PDFs. |
| officers | `[]` — Only inside announcements and annual-report PDFs. |

### `31` — Sydney

| Capability | Providers |
|------------|-----------|
| filings | `["asx"]` — ASX announcements API (free, no key; fixture `31_asx_CBA.json`). |
| fundamentals | `[]` — Appendix 4C/4E are PDF only; no free structured feed. |
| dividends | `["asx"]` — Dividend announcements (Appendix 3A.1) via the same feed. |
| insider | `["asx"]` — Appendix 3Y director interest changes via the same feed. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — No free regulated source. |
| ownership | `["asx"]` — Substantial holder notices (form 603/604/605) via the same feed (visible in fixture). |
| corporate_events | `["asx"]` — Announcements filtered by `announcementType`. |
| business_summary | `[]` — Only inside annual-report PDFs. |
| officers | `[]` — Appendix 3X/3Z give changes, not a roster; PDF only. |

### `45` — Shenzhen

| Capability | Providers |
|------------|-----------|
| filings | `["szse"]` — SZSE announcement search. Probe: szse.cn was unreachable from the research sandbox, so unverified. |
| fundamentals | `[]` — No free structured filing feed; PDF reports only. |
| dividends | `["szse"]` — Dividend notices in SZSE announcements. Probe: szse.cn was unreachable from the research sandbox, so unverified. |
| insider | `[]` — Director dealing reports are PDF announcements only. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — No free regulated source. |
| ownership | `[]` — Shareholder change notices are PDF announcements only. |
| corporate_events | `["szse"]` — SZSE announcements. Probe: szse.cn was unreachable from the research sandbox, so unverified. |
| business_summary | `[]` — Only inside annual-report PDFs. |
| officers | `[]` — Only inside annual-report PDFs. |

### `46` — Shanghai

| Capability | Providers |
|------------|-----------|
| filings | `["sse"]` — SSE announcement search. Probe: query.sse.com.cn answered 200 but the bulletin query returned an empty result without the site session, so no fixture was saved. |
| fundamentals | `[]` — No free structured filing feed; PDF reports only. |
| dividends | `["sse"]` — Dividend notices in SSE announcements. Probe: query.sse.com.cn answered 200 but the bulletin query returned an empty result without the site session, so no fixture was saved. |
| insider | `[]` — Director dealing reports are PDF announcements only. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — No free regulated source. |
| ownership | `[]` — Shareholder change notices are PDF announcements only. |
| corporate_events | `["sse"]` — SSE announcements. Probe: query.sse.com.cn answered 200 but the bulletin query returned an empty result without the site session, so no fixture was saved. |
| business_summary | `[]` — Only inside annual-report PDFs. |
| officers | `[]` — Only inside annual-report PDFs. |

### `47` — NSE India

| Capability | Providers |
|------------|-----------|
| filings | `["nse"]` — NSE corporate announcements API. Probe returned 403 to a non-browser client, so access is unverified and may need a session cookie. |
| fundamentals | `[]` — Results are XBRL/PDF on NSE/BSE, but both sites returned 403; no verified free feed. |
| dividends | `["nse"]` — NSE corporate actions. Unverified (403). |
| insider | `["nse"]` — SEBI PIT insider trading disclosures on NSE. Unverified (403). |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — BRSR reports are PDF/XBRL on NSE, but unreachable here; no verified feed. |
| ownership | `["nse"]` — Quarterly shareholding patterns and SAST disclosures on NSE. Unverified (403). |
| corporate_events | `["nse"]` — NSE announcements. BSE (also 403) is a fallback. Unverified. |
| business_summary | `[]` — Only inside annual-report PDFs. |
| officers | `[]` — Only inside annual-report PDFs. |

### `49` — Singapore

| Capability | Providers |
|------------|-----------|
| filings | `["sgx"]` — SGXNet announcements. Probe: sgx.com and api.sgx.com were unreachable from the research sandbox, so unverified. |
| fundamentals | `[]` — No verified free structured feed. |
| dividends | `["sgx"]` — Dividend notices on SGXNet. Unverified. |
| insider | `["sgx"]` — Director/CEO interest notices on SGXNet. Unverified. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — Sustainability reports are PDF only. |
| ownership | `["sgx"]` — Substantial shareholder notices on SGXNet. Unverified. |
| corporate_events | `["sgx"]` — SGXNet announcements. Unverified. |
| business_summary | `[]` — Only inside annual-report PDFs. |
| officers | `[]` — Only inside annual-report PDFs. |

### `54` — Korea Exchange

| Capability | Providers |
|------------|-----------|
| filings | `["dart"]` — OpenDART list API (free, key required; unauthenticated call redirected, so no fixture). KIND (kind.krx.co.kr, reachable) is the HTML fallback. |
| fundamentals | `["dart"]` — OpenDART financial statement API (XBRL-derived). Key required. |
| dividends | `["dart"]` — OpenDART dividend detail endpoint. Key required. |
| insider | `["dart"]` — OpenDART executive/major-holder stock ownership report. Key required. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — No free regulated source. |
| ownership | `["dart"]` — OpenDART major shareholder report. Key required. |
| corporate_events | `["dart"]` — OpenDART disclosure list by report type. Key required. |
| business_summary | `["dart"]` — Business report "business content" section via OpenDART document download. Key required. |
| officers | `["dart"]` — OpenDART executive status endpoint. Key required. |

### `55` — Taiwan SE

| Capability | Providers |
|------------|-----------|
| filings | `["mops"]` — MOPS filings. Probe: mops.twse.com.tw redirected (session-based); no fixture. |
| fundamentals | `["twse_openapi"]` — TWSE OpenAPI financial-statement datasets (free, no key). |
| dividends | `["twse_openapi"]` — TWSE OpenAPI dividend resolutions (free; fixture `55_twse_dividend_2101.json`). |
| insider | `["mops"]` — MOPS insider shareholding declarations. Unverified. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — No free regulated source. |
| ownership | `["mops"]` — MOPS major-shareholder and insider holdings. Unverified. |
| corporate_events | `["twse_openapi"]` — TWSE OpenAPI material-information announcements. |
| business_summary | `["twse_openapi"]` — TWSE OpenAPI company basic information (fixture `55_twse_2330.json`, TSMC). |
| officers | `["twse_openapi"]` — Chairman and general manager in the basic-information dataset (fixture `55_twse_2330.json`); the full board is on MOPS. |

### `56` — Tokyo Stock Exchange

| Capability | Providers |
|------------|-----------|
| filings | `["tdnet", "edinet"]` — TDnet timely disclosure list (HTML, free, no key; fixture `56_tdnet_2138.json`) + EDINET API v2 for securities reports (free key required). |
| fundamentals | `["edinet"]` — EDINET XBRL in securities/quarterly reports. TDnet 決算短信 XBRL is a secondary source. Key required; not fetched here. |
| dividends | `["tdnet"]` — Dividend forecast/decision notices published on TDnet. |
| insider | `[]` — No free structured director-dealing feed; EDINET covers large holders, not officer trades. |
| analyst | `[]` — No free regulated source. |
| ratings | `[]` — No free regulated source. |
| esg | `[]` — No free regulated source. |
| ownership | `["edinet"]` — Large-shareholding reports (大量保有報告書) via EDINET. |
| corporate_events | `["tdnet"]` — TDnet notices (M&A, buybacks, earnings, revisions). |
| business_summary | `["edinet"]` — 有価証券報告書 "business description" section. |
| officers | `["edinet"]` — 有価証券報告書 "officers" section. |

Notes:

- Cell format: `["provider"]` then rationale. Empty `[]` means no free regulated source was found or none is worth wiring now (free regulated-source-only posture per #532).
- Verified means a response was fetched and saved under `docs/research/per-exchange-samples/`: TDnet (`56_tdnet_2138.json`), ASX (`31_asx_CBA.json`), TWSE OpenAPI (`55_twse_2330.json`, `55_twse_dividend_2101.json`). Every other provider cell is from documentation and is marked unverified or key-required where the probe failed.
- Probe results (2026-12-05): TDnet 200, ASX 200, TWSE OpenAPI 200, KIND 200, EDINET API 200 (key needed for data), HKEXnews 200, SSE 200 (empty without session), NSE/BSE 403, OpenDART redirect (key), MOPS redirect, SGX and SZSE unreachable.
- Exchange ids `13` and `56` are both Tokyo and share the same Japanese sources; fixtures use the `56` prefix, and `13` reuses them.
- Follow-up: Taiwan TPEx-listed names, China A-share structured data and the India/Singapore/Hong Kong feeds need a re-probe from an unrestricted network before wiring.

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
