# Asia-equities filings strategy

Date: 2026-12-06  
Scope: research only. This recommends sources and delivery order for the
eToro instruments currently classed as `asia_equity`; it does not add an
ingest, a provider credential, or a work item.

## Decision

Use each market's official disclosure register as the authoritative filings
source. Do not select Financial Modeling Prep (FMP), or another normalised
fundamentals vendor, as the only source yet: this repository has no
population-level coverage measurement for these markets. FMP may be added as
an enrichment only after a country-specific census verifies issuer matching,
statement coverage, currency, reporting period, and filing-date latency
against the official register.

This choice preserves filed-at provenance and lets later ingest work distinguish
timely disclosure events from restated annual results. Where a register supplies
structured XBRL, prefer it over a rendered report; otherwise retain the original
announcement/report and record its URL, publication time, issuer identifier,
and report period.

## eToro scope

The exchange ids below come from the captured eToro exchange catalogue in
`docs/research/etoro-instrument-samples/lookup_exchanges.json`; the country
classification is the repository's exchange migration
`sql/069_reclassify_exchanges_from_descriptions.sql`. Japan has two eToro ids
for the same market and must share one issuer-identity mapping.

| Country | eToro exchange id(s) | eToro description |
|---|---:|---|
| Japan | `13`, `56` | TYO; Tokyo Stock Exchange |
| Hong Kong | `21` | Hong Kong Exchanges |
| Australia | `31` | Sydney |
| China | `45`, `46` | Shenzhen; Shanghai |
| India | `47` | National Stock Exchange of India |
| Singapore | `49` | Singapore Exchange |
| South Korea | `54` | Korea Exchange |
| Taiwan | `55` | Taiwan Stock Exchange |

## Japan

**eToro exchange ids:** `13`, `56`.

**Filings:** [TDnet](https://www.release.tdnet.info/inbs/I_main_00.html) for
timely exchange disclosures, with the Financial Services Agency's
[EDINET](https://disclosure2dl.edinet-fsa.go.jp/) XBRL filings as the
authoritative annual and periodic financial-statement source. Maintain a
TDnet-code/EDINET-code/eToro-symbol crosswalk; neither identifier alone is a
safe join.

**Fundamentals:** EDINET XBRL statements. FMP is not a replacement until the
coverage census passes; it may become a normalised, best-effort comparison
feed after that.

**Estimate:** 10–15 engineer-days. The dual-register design and issuer identity
crosswalk are the main work; begin with EDINET annual/quarterly statements,
then add TDnet event disclosures.

## Hong Kong

**eToro exchange ids:** `21`.

**Filings:** [HKEXnews](https://www1.hkexnews.hk/search/titlesearch.xhtml?lang=en)
is the primary disclosure register. Ingest its English metadata and retain the
original document URL; Chinese text is authoritative where no English version
exists, so language must be recorded rather than silently substituted.

**Fundamentals:** annual and interim reports from HKEXnews. FMP is optional
enrichment only after a coverage and timing census against HKEX issuer codes.

**Estimate:** 5–8 engineer-days. Its searchable, structured metadata makes it
the first recommended implementation market.

## Australia

**eToro exchange ids:** `31`.

**Filings:** [ASX announcements](https://www.asx.com.au/markets/trade-our-cash-market/announcements)
is the primary source for price-sensitive disclosures and lodged reports.

**Fundamentals:** annual and half-year reports lodged through ASX; model the
Australian reporting-period and currency fields from the source document. FMP
remains coverage-gated enrichment, not the system of record.

**Estimate:** 5–8 engineer-days. Start with announcement metadata plus annual
and half-year reports; add corporate actions only after that path is stable.

## China

**eToro exchange ids:** `45`, `46`.

**Filings:** use both the [Shenzhen Stock Exchange disclosure
portal](https://www.szse.cn/disclosure/listed/notice/index.html) and the
[Shanghai Stock Exchange disclosure
portal](https://www.sse.com.cn/disclosure/listedinfo/announcement/). The two
eToro venues require separate source adapters and a common China issuer model.

**Fundamentals:** financial statements from the respective exchange's annual
and interim reports. Do not use FMP as a primary source without a measured
coverage, identifier, currency, and filing-latency match for both venues.

**Estimate:** 12–18 engineer-days. Chinese-language documents, two independent
portals, and domestic-share-class/identifier handling make this the highest
effort market.

## India

**eToro exchange ids:** `47`.

**Filings:** [NSE corporate filings and announcements](https://www.nseindia.com/companies-listing/corporate-filings-announcements)
is the primary source because the eToro exchange is NSE. Retain NSE symbol and
ISIN where published; do not infer either from a display name.

**Fundamentals:** annual and quarterly results filed through NSE. FMP is a
coverage-gated enrichment candidate only; it cannot replace the NSE publication
time needed for event provenance.

**Estimate:** 8–12 engineer-days. Use exchange-supplied issuer identifiers and
design request pacing before broad collection.

## Singapore

**eToro exchange ids:** `49`.

**Filings:** [SGX company announcements](https://www.sgx.com/securities/company-announcements)
on SGXNet is the primary disclosure source.

**Fundamentals:** annual and half-year/quarterly financial statements lodged on
SGXNet. FMP is enrichment only after a Singapore coverage and latency census.

**Estimate:** 5–8 engineer-days. Build it after Hong Kong: it has one primary
exchange register and comparable announcement-led flow.

## South Korea

**eToro exchange ids:** `54`.

**Filings:** the Financial Supervisory Service's [DART](https://dart.fss.or.kr/)
is the authoritative regulatory filing source; [KRX KIND](https://kind.krx.co.kr/)
is the complementary exchange-disclosure source. Start with DART financial
reports and add KIND material events when the identifier crosswalk is proven.

**Fundamentals:** DART structured financial statements where available, with
filed reports as fallback. FMP may be considered only after a Korean-name,
stock-code, currency, and period census.

**Estimate:** 8–12 engineer-days. Korean-language handling and DART/KIND
crosswalks rule out a one-source shortcut.

## Taiwan

**eToro exchange ids:** `55`.

**Filings:** the [Market Observation Post System (MOPS)](https://mops.twse.com.tw/mops/web/index)
is the primary filing source, with TWSE issuer data used for exchange identity.

**Fundamentals:** MOPS annual, quarterly, and XBRL financial statements where
available. FMP is not selected as the primary path until coverage and timeliness
are measured against MOPS.

**Estimate:** 8–12 engineer-days. Traditional-Chinese documents and the
MOPS/TWSE identity boundary require country-specific parsing and tests.

## Delivery order and common gate

1. Hong Kong and Singapore: one exchange register each and the clearest
   announcement metadata.
2. Australia: similar single-register flow, then validate its reporting-period
   treatment.
3. Japan: introduce the two-register identity model.
4. South Korea and Taiwan: introduce local structured-filing and language paths.
5. India and China: complete request-pacing/identity work, with China last
   because it has two source venues.

Before implementing any country, run a reproducible coverage census over the
current eToro instruments. It must report matched issuers, unmatched issuers,
documents with publication time, statements with period end and currency, and
the source-versus-FMP lag. A normalised provider becomes eligible only when that
census demonstrates it can meet the required country-specific filing and
fundamentals contract; until then, the official register remains primary.
