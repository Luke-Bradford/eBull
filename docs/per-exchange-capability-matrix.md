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

Posture: free regulated-source-only (#532). A cell lists a provider only if the probe on 2026-12-05 reached a free machine-readable endpoint and returned the data the capability needs (fixture saved). A source that was blocked, timed out, was HTML-only or returned nothing stays out of the list and is named in the candidates table (C1–C9) with the follow-up it needs. An empty list therefore means "no verified source", not "no source exists".

Fixtures live under [`research/per-exchange-samples/`](research/per-exchange-samples/) as `{exchange_id}_{provider}_{key}.json`. ESEF fixtures are keyed by the country code (the source indexes by LEI, not ticker); each is the first filing from a country-filtered query and its `meta.count` is the measured number of indexed filings for that country.

### Sources evaluated

| ID | Source (provider tag) | URL pattern | Auth | Depth | Cadence | Mapping primitive | Verdict |
|----|-----------------------|-------------|------|-------|---------|-------------------|---------|
| S1 | XBRL International ESEF filings index (`xbrl_esef`, **proposed tag**) | `https://filings.xbrl.org/api/filings?filter[country]={CC}&page[size]=N`; entity: `/api/entities/{LEI}/filings`; package: `https://filings.xbrl.org{package_url}` | none | Full ESEF annual-report packages (iXBRL, IFRS). Annual only. Measured filings indexed: FR 1188, NL 658, IT 874, ES 733, NO 1199, DK 2251, SE 1841, FI 1169, PT 275, BE 709, AT 601, PL 876, HU 238, CZ 29, LT 192, LV 36, EE 46, IS 119; **DE 0, IE 0, CH 0** (LU rate-limited with 429 on the probe) | Event-driven, as issuers file (annual, up to 4 months after year end) | LEI. Chain: ISIN → ESMA FIRDS `gnr_lei` → LEI | **Pick** for `filings` + `fundamentals` |
| S2 | Oslo Børs NewsWeb (`oslo_newsweb`, **proposed tag**) | `https://api3.oslo.oslobors.no/v1/newsreader/list?issuer={TICKER}&fromDate=YYYY-MM-DD&toDate=YYYY-MM-DD` | none | Full OAM feed: `category_en` covers MANAGERS’ TRANSACTION, MAJOR SHAREHOLDINGS NOTIFICATION, EX DATE, INSIDE INFORMATION, HALF YEAR FINANCIAL REPORT, own-share transactions. Attachments via `clientAnnouncementId`. Dividend amount and holder detail are in attachment text, not fields | Real time (message `publishedTime`) | Oslo issuer ticker (`issuerSign`) | **Pick** for venue `14` |
| S3 | ESMA FIRDS (`esma`) | `https://registers.esma.europa.eu/solr/esma_registers_firds/select?q=isin:{ISIN} AND mic:{MIC}&wt=json&fl=...` | none | Instrument reference data only (name, CFI, LEI, MIC, currency). No filings, financials or events | Daily delta files | ISIN + MIC | **Mapping only**, not a capability provider. Supplies the ISIN → LEI hop for S1. Cap: a bare ISIN query returns thousands of MIC lines, always filter by MIC |
| S4 | GLEIF (not an enum tag) | `https://api.gleif.org/api/v1/lei-records?filter[entity.legalName]=...` | none | Legal entity data, LEI only | Daily golden copy | Name or LEI. Fixture `6_gleif_SAP.json` | **Mapping fallback** where FIRDS has no line (SIX) |
| S5 | Euronext live site | `https://live.euronext.com/en/product/equities/{ISIN}-{MIC}` and `/market-information`, `/en/listview/company-press-releases/{ISIN}` | none | Returned 200 HTML (about 250–320 KB). No documented JSON API found; announcements need scraping | Real time | ISIN + MIC | Not picked (C1) |
| S6 | National regulators (`bafin`, `amf`, `consob` enum tags, plus others) | see C2–C9 | varies | varies | varies | ISIN or issuer name | Not picked; none verified machine-readable this run |

Rate limits and terms: no published rate limit was found for S1, S2 or S3; the probe made roughly 100 requests in total and saw one 429 (S1, country LU). Treat all three as polite-use only, cache responses, and keep a User-Agent that names eBull before any production wiring. S3 and S1 terms were not reviewed for redistribution, so the operator should confirm before eBull stores raw payloads.

### Candidates not picked

| ID | Candidate | What the probe saw | Follow-up needed |
|----|-----------|--------------------|------------------|
| C1 | Euronext announcements (Paris, Amsterdam, Brussels, Lisbon, Dublin) | HTML pages reachable (200); no JSON endpoint found | Check for an undocumented JSON feed behind the listview, or scrape (terms review) |
| C2 | AMF BDIF (FR; MAR dealings, major holdings, press releases) | `bdif.amf-france.org/back/api/v1/informations` returned valid JSON (200) but with `total: 0` for the two query shapes tried (fixture not kept) | Find the correct query parameters; likely the best FR insider/ownership source |
| C3 | Finansinspektionen insynsregister (SE, insider) | Search page reachable (200, HTML); no CSV or JSON export confirmed | Confirm the export URL |
| C4 | BaFin (DE directors’ dealings, voting rights) | 403 to an automated client | Needs a browser-class client or an alternative route; Unternehmensregister is reachable but HTML only |
| C5 | CNMV (ES hechos relevantes, insider) | 403 to an automated client | As C4 |
| C6 | CONSOB (IT) | Target page 404; no API located | Locate the dataset |
| C7 | AFM (NL substantial holdings and MAR) and GPW/KNF (PL) | Connection failed from the probe environment (no HTTP status) | Re-probe from an unrestricted network |
| C8 | SIX Exchange Regulation / SER-AG (CH significant shareholders) | HTML page reachable (200); no feed found | Look for a download or API |
| C9 | Nasdaq Nordic/Baltic, Vienna, Prague, Budapest, Lisbon (CMVM) company news | Nasdaq Nordic API path 404; Budapest page 200 HTML; Prague and Vienna URLs 404 | Find real announcement endpoints per venue |

ESMA ESAP (the planned EU single access point) was not available: the ESMA ESAP page returned 404 and no endpoint was found. Revisit when it goes live, because it would replace most per-country rows.

### Empty-cell reasons

| Code | Reason |
|------|--------|
| R1 | Germany: no ESEF filings are indexed by S1 (measured 0). BaFin is blocked (C4). |
| R2 | Switzerland is outside the EU and ESEF scope (S1 measured 0). SIX filings are not on an EU register. |
| R3 | Ireland: S1 has 0 filings for IE (measured). Euronext Dublin announcements are C1. |
| R4 | ETF venue: ETFs have no issuer annual report or fundamentals in this model. |
| R5 | No free regulated source for analyst estimates or ratings in the EU. |
| R6 | No verified free ESG source (not checked whether CSRD sustainability statements are separable inside S1 packages). Deferred. |
| R7 | ESEF packages hold the report text but no structured business summary; extraction is a separate build. Deferred. |
| R8 | No verified free source for officers (GLEIF has no officer data; national company registers not probed). |
| R9 | No verified free structured dividend source on this venue; an ex-date feed exists only on Oslo (S2). |
| R10 | The national source for MAR dealings, holdings and events was not reachable or not machine-readable in the probe (C1–C9). |

### Per-venue matrix

### `6` — FRA

| Capability | Providers |
|------------|-----------|
| filings | `[]` — R1. Fixture `6_xbrl_esef_DE.json` |
| fundamentals | `[]` — R1. Fixture `6_xbrl_esef_DE.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `6_esma_*.json`.

### `9` — Euronext Paris

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `9_xbrl_esef_FR.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `9_xbrl_esef_FR.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `9_esma_*.json`.

### `10` — Bolsa De Madrid

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `10_xbrl_esef_ES.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `10_xbrl_esef_ES.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `10_esma_*.json`.

### `11` — Borsa Italiana

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `11_xbrl_esef_IT.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `11_xbrl_esef_IT.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `11_esma_*.json`.

### `12` — SIX Switzerland

| Capability | Providers |
|------------|-----------|
| filings | `[]` — R2. Fixture `12_xbrl_esef_CH.json` |
| fundamentals | `[]` — R2. Fixture `12_xbrl_esef_CH.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive: ISIN. SIX is outside the EEA, so ESMA FIRDS has no XSWX line (fixture `12_esma_CH0038863350.json` is the empty result); LEI would come from GLEIF instead.

### `14` — Oslo

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef", "oslo_newsweb"]` — S1 annual iXBRL packages + S2 half-year/regulated releases; fixtures `14_xbrl_esef_NO.json`, `14_oslo_newsweb_EQNR.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `14_xbrl_esef_NO.json` |
| dividends | `["oslo_newsweb"]` — S2 category `EX DATE` (ex-date announcements; amounts in attachment text, no structured amount field). Fixture `14_oslo_newsweb_EQNR.json` |
| insider | `["oslo_newsweb"]` — S2 category `MANAGERS’ TRANSACTION` (MAR Art. 19). Fixture `14_oslo_newsweb_EQNR.json` |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `["oslo_newsweb"]` — S2 category `MAJOR SHAREHOLDINGS NOTIFICATION` (Transparency Directive). Fixture `14_oslo_newsweb_EQNR.json` (sample is issuer BWE, not EQNR) |
| corporate_events | `["oslo_newsweb"]` — S2 category `INSIDE INFORMATION` (MAR Art. 17) plus buy-back and capital notices. Fixture `14_oslo_newsweb_EQNR.json` |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `14_esma_*.json`.

### `15` — Stockholm

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `15_xbrl_esef_SE.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `15_xbrl_esef_SE.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 (candidate: Finansinspektionen insynsregister, see C3) |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `15_esma_*.json`.

### `16` — Copenhagen

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `16_xbrl_esef_DK.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `16_xbrl_esef_DK.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `16_esma_*.json`.

### `17` — Helsinki

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `17_xbrl_esef_FI.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `17_xbrl_esef_FI.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `17_esma_*.json`.

### `22` — Euronext Lisbon

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `22_xbrl_esef_PT.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `22_xbrl_esef_PT.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `22_esma_*.json`.

### `23` — Euronext Brussels

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `23_xbrl_esef_BE.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `23_xbrl_esef_BE.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `23_esma_*.json`.

### `30` — Euronext Amsterdam

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `30_xbrl_esef_NL.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `30_xbrl_esef_NL.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `30_esma_*.json`.

### `32` — Vienna

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `32_xbrl_esef_AT.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `32_xbrl_esef_AT.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `32_esma_*.json`.

### `34` — Dublin EN

| Capability | Providers |
|------------|-----------|
| filings | `[]` — R3. Fixture `34_xbrl_esef_IE.json` |
| fundamentals | `[]` — R3. Fixture `34_xbrl_esef_IE.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `34_esma_*.json`.

### `35` — Prague

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Thin: only 29 ESEF filings indexed (measured). Fixture `35_xbrl_esef_CZ.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Thin: only 29 ESEF filings indexed (measured). Fixture `35_xbrl_esef_CZ.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `35_esma_*.json`.

### `36` — Warsaw

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `36_xbrl_esef_PL.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `36_xbrl_esef_PL.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `36_esma_*.json`.

### `37` — Budapest

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `37_xbrl_esef_HU.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `37_xbrl_esef_HU.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `37_esma_*.json`.

### `38` — Xetra ETFs

| Capability | Providers |
|------------|-----------|
| filings | `[]` — R4 |
| fundamentals | `[]` — R4 |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `38_esma_*.json`.

### `50` — Nasdaq Iceland

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `50_xbrl_esef_IS.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `50_xbrl_esef_IS.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `50_esma_*.json`.

### `51` — Nasdaq Tallinn

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `51_xbrl_esef_EE.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `51_xbrl_esef_EE.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `51_esma_*.json`.

### `52` — Nasdaq Vilnius

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `52_xbrl_esef_LT.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `52_xbrl_esef_LT.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `52_esma_*.json`.

### `53` — Nasdaq Riga

| Capability | Providers |
|------------|-----------|
| filings | `["xbrl_esef"]` — annual report packages (ESEF, S1). Fixture `53_xbrl_esef_LV.json` |
| fundamentals | `["xbrl_esef"]` — IFRS facts from the annual iXBRL report (S1); annual only, no quarterly. Fixture `53_xbrl_esef_LV.json` |
| dividends | `[]` — R9 |
| insider | `[]` — R10 |
| analyst | `[]` — R5 |
| ratings | `[]` — R5 |
| esg | `[]` — R6 |
| ownership | `[]` — R10 |
| corporate_events | `[]` — R10 |
| business_summary | `[]` — R7 |
| officers | `[]` — R8 |

Mapping primitive for this venue: ISIN → `esma` FIRDS (`gnr_lei`, MIC) → LEI for `xbrl_esef`. ESMA FIRDS fixture: `53_esma_*.json`.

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
