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

Investigation result (2026-12-05, anonymous GET with a browser User-Agent; no credentials used):

- **Saudi Exchange (`24`)** — `saudiexchange.sa` returns HTTP 403 (bot protection) on every page probed. No public API documented. Fixture: `24_tadawul_2222.json` records the probes.
- **DFM (`39`)** — site is reachable; disclosure PDFs are public on `feeds.dfm.ae`. The disclosure/dividend/corporate-action lists are loaded from `api2.dfm.ae`, which needs an API-management subscription key that the site ships in its page config. We did not use that key: it is the site's own client credential, not one issued to us. Next step if wanted: ask DFM for a data-access key. Fixture: `39_dfm_DEWA.json`.
- **ADX (`41`)** — `adx.ae` returns HTTP 403; `api.adx.ae` refused the proxy tunnel. Fixture: `41_adx_FAB.json`.
- Decision: every cell is `[]` under the free regulated-source-only posture. Aggregators (e.g. Argaam, Zawya) are commercial news sites, not regulated sources, so are not listed. Re-test from an unblocked network before treating the Saudi and ADX blocks as permanent.

### `24` — Tadawul

| Capability | Providers |
|------------|-----------|
| filings | `[]` — Saudi Exchange (Tadawul) issuer announcements portal returns HTTP 403 to anonymous clients; no documented public API. Disclosures are also Arabic-first. |
| fundamentals | `[]` — financial statements are only published as PDF/XLS attachments behind the blocked portal; no free XBRL feed reachable. |
| dividends | `[]` — dividend announcements exist on the portal but it is unreachable; no free machine-readable source. |
| insider | `[]` — no public insider-transaction feed found; CMA publishes board/major-holder notices only via the portal. |
| analyst | `[]` — no free regulated source; broker research is commercial. |
| ratings | `[]` — no free regulated source. |
| esg | `[]` — Saudi Exchange ESG disclosure is voluntary and only in portal PDFs; no feed. |
| ownership | `[]` — substantial-holder notices are portal-only; no reachable free source. |
| corporate_events | `[]` — corporate-action notices are portal-only; blocked as above. |
| business_summary | `[]` — company profiles live on the blocked portal; no free machine-readable source. |
| officers | `[]` — board/management lists live on the blocked portal; no free machine-readable source. |

### `39` — Dubai Financial Market

| Capability | Providers |
|------------|-----------|
| filings | `[]` — DFM disclosure PDFs are public on feeds.dfm.ae, but the listing endpoint (api2.dfm.ae/efsah/v1) needs a subscription key embedded in the site client, which we did not use; no keyless index. |
| fundamentals | `[]` — statements are PDF attachments only; no structured feed. |
| dividends | `[]` — DFM has a public dividends-distribution summary page (HTML, JS-rendered from the keyed API); no keyless machine-readable source. |
| insider | `[]` — no public insider-transaction feed found. |
| analyst | `[]` — no free regulated source. |
| ratings | `[]` — no free regulated source. |
| esg | `[]` — no free regulated feed; voluntary disclosures in PDFs. |
| ownership | `[]` — no keyless ownership/substantial-holder source. |
| corporate_events | `[]` — DFM corporate-actions page exists but is rendered from the keyed API; no keyless source. |
| business_summary | `[]` — no keyless structured company-profile source. |
| officers | `[]` — no keyless structured source. |

### `41` — Abu Dhabi

| Capability | Providers |
|------------|-----------|
| filings | `[]` — ADX site returns HTTP 403 to anonymous clients and api.adx.ae refused connection; no reachable disclosure source. |
| fundamentals | `[]` — unreachable as above; statements are PDF attachments. |
| dividends | `[]` — unreachable as above. |
| insider | `[]` — no public insider-transaction feed found. |
| analyst | `[]` — no free regulated source. |
| ratings | `[]` — no free regulated source. |
| esg | `[]` — no free regulated feed. |
| ownership | `[]` — unreachable as above. |
| corporate_events | `[]` — unreachable as above. |
| business_summary | `[]` — unreachable as above. |
| officers | `[]` — unreachable as above. |

## Crypto — investigation ticket #520

Venues: `8` Digital Currency.

Source candidates: CoinGecko (market cap, exchange listings, on-chain summary), Glassnode (on-chain metrics, free tier).

| Capability | `8` Digital Currency |
|------------|----------------------|
| filings | `[]` (no regulator-style filings; rationale per #520) |
| fundamentals | `[]` (no IS/BS/CF for crypto) |
| dividends | `[]` (n/a — staking yields are a separate primitive) |
| insider | `[]` (no Form-4 equivalent) |
| analyst | `[]` (CoinGecko community/developer fields and Glassnode metrics are not analyst recommendations or target prices) |
| ratings | `[]` (neither source provides a decision-grade credit or quality rating) |
| esg | `[]` (neither source provides a maintained ESG score or controversy record) |
| ownership | `[]` (Glassnode reports address-level on-chain metrics, not beneficial or institutional ownership; do not mislabel wallet concentration as the v1 ownership capability) |
| corporate_events | `[]` (CoinGecko has no complete structured token-event calendar; forks, halvings and governance remain separate primitives) |
| business_summary | `["coingecko"]` (free coin detail description is a token-level project narrative; provider-native ID such as `bitcoin`, daily refresh) |
| officers | `[]` (n/a) |

Research record and fixtures: [`docs/research/2026-12-05-520-crypto-capability-matrix.md`](research/2026-12-05-520-crypto-capability-matrix.md). Empty cells are deliberate: neither candidate maps faithfully to the equity-shaped v1 capability without changing its meaning. CoinGecko's market-cap, exchange-listing and on-chain-summary fields are outside this 11-capability surface; Glassnode's free access is on-chain metrics, not a beneficial-owner register.

## Commodity — investigation ticket #521

Venues: `2` Commodity, `40` CME.

Source candidates: CME Group reference data (futures spec), LME (metals).

| Capability | `2` Commodity | `40` CME |
|------------|---------------|----------|
| filings | `[]` (a futures contract is not an issuer and has no issuer filing stream) | `[]` (a CME futures contract is not an issuer) |
| fundamentals | `[]` (no issuer financial statements for a commodity contract) | `[]` (no issuer financial statements for a CME futures contract) |
| dividends | `[]` (contracts do not pay dividends) | `[]` (contracts do not pay dividends) |
| insider | `[]` (no corporate insider population) | `[]` (no corporate insider population) |
| analyst | `[]` (LME publishes contract reference data, not analyst recommendations or target prices) | `[]` (CME publishes contract reference data, not analyst recommendations or target prices) |
| ratings | `[]` (no issuer credit or quality rating applies to a contract) | `[]` (no issuer credit or quality rating applies to a contract) |
| esg | `[]` (no contract-level ESG score or controversy feed) | `[]` (no contract-level ESG score or controversy feed) |
| ownership | `[]` (CFTC COT is a separate positioning dataset, not equity beneficial ownership) | `[]` (CFTC COT is a separate positioning dataset, not equity beneficial ownership) |
| corporate_events | `[]` (unverified: no terms-compatible, documented LME response or exchange-wide identifier cross-walk was captured for prompt-date and settlement lifecycle) | `[]` (unverified: CME's public product page was found, but no documented, terms-compatible calendar response was captured for first-notice or last-trade dates) |
| business_summary | `[]` (unverified: no terms-compatible, documented LME response or exchange-wide identifier cross-walk was captured for contract terms) | `[]` (unverified: CME's public product page was found, but no documented, terms-compatible reference-data response was captured for product terms) |
| officers | `[]` (a contract has no officers or directors) | `[]` (a contract has no officers or directors) |

Source assessment:

- `lme`: the public [LME Copper contract specification](https://www.lme.com/en/metals/non-ferrous/lme-copper/contract-specifications) was evaluated. It is metal-specific and keyed by LME's `CA` trading symbol; no documented, terms-compatible structured response was captured. [`2_lme_CA.json`](research/per-exchange-samples/2_lme_CA.json) records that unavailable capture rather than claiming it is provider data.
- `cme`: the public [CME Crude Oil contract specification](https://www.cmegroup.com/markets/energy/crude-oil/light-sweet-crude.contractSpecs.html) was evaluated. The previously considered `CmeWS` product-calendar path is undocumented and is not selected as an integration path. [`40_cme_CL.json`](research/per-exchange-samples/40_cme_CL.json) records that unavailable capture rather than claiming it is provider data.

Neither source is an issuer-disclosure provider. All cells remain empty until an implementation proposal establishes a documented, terms-compatible source and provider-native identifier cross-walk; price, quote and candle ingestion remains eToro's responsibility under the settled market-data source rule.

## FX — investigation ticket #522

Venues: `1` FX. Full findings: [`docs/research/2026-12-05-522-fx-data-sources.md`](research/2026-12-05-522-fx-data-sources.md). Fixtures: [`docs/research/per-exchange-samples/`](research/per-exchange-samples/) (`1_frankfurter_USD.json`, `1_fed_h10_JRXWTFB_N.csv`, `1_boe_XUDLUSS.json`).

| Capability | `1` FX |
|------------|--------|
| filings | `[]` (currency pairs file nothing) |
| fundamentals | `[]` (no IS/BS/CF for a pair) |
| dividends | `[]` (n/a; carry/interest differential is not a dividend) |
| insider | `[]` (no insiders) |
| analyst | `[]` (no free regulated source: bank FX forecasts are paid sell-side; defer) |
| ratings | `[]` (n/a) |
| esg | `[]` (n/a) |
| ownership | `[]` (n/a; CFTC COT positioning is a separate primitive, defer) |
| corporate_events | `[]` (central-bank meeting calendars exist on federalreserve.gov / bankofengland.co.uk but are HTML-only and not decision-relevant for pair display; defer) |
| business_summary | `[]` (n/a: pairs, not entities) |
| officers | `[]` (n/a) |

All 11 cells are empty by decision: FX has no filer, so none of the 11 v1 capabilities maps to a source. The FX sources that matter feed the price/rate layer, not these capabilities:

- ECB via Frankfurter: wired (#275 live `fx_rates_refresh`, #1594 dated `fx_rates_daily`). Covers only USD to GBP/EUR (`SUPPORTED_CURRENCIES`).
- BoE `XUDLUSS`: wired for tax FX only (#3616 slice 3b). Its data is excluded from the OGL, so no body is committed.
- Fed H.10 (broad dollar index `JRXWTFB_N.B`, USD pairs): reachable and free (US-government work) but not wired. Gap, not a capability cell.

## Canada — investigation ticket #523

Venues: `18` Toronto, `48` TSX Venture.

Source candidates: TMX Group reference data (TSX + TSX Venture), SEDAR+ (Canadian regulatory filings — successor to SEDAR).

| Capability | `18` Toronto | `48` TSX Venture |
|------------|--------------|------------------|
| filings | `["sec_edgar_40f"]` | `[]` |
| fundamentals | `[]` | `[]` |
| dividends | `[]` | `[]` |
| insider | `[]` | `[]` |
| analyst | `[]` | `[]` |
| ratings | `[]` | `[]` |
| esg | `[]` | `[]` |
| ownership | `[]` | `[]` |
| corporate_events | `[]` | `[]` |
| business_summary | `["tmx_issuer_list"]` | `["tmx_issuer_list"]` |
| officers | `[]` | `[]` |

Investigation landed: [`docs/research/2026-12-05-523-canada-data-sources.md`](research/2026-12-05-523-canada-data-sources.md). SEDAR+ and SEDI have no free automated access (licensed CSA Data Distribution Services only), so the regulator-backed capabilities stay empty. `filings` on `18` is the SEC EDGAR route for the cross-listed minority only (about 7.6% of TSX issuers); TSXV is 0.9%. Fixtures: `docs/research/per-exchange-samples/18_*` and `48_*`.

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
