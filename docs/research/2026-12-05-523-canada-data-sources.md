# Canada data sources for the per-exchange capability matrix (#523)

Date: 2026-12-05
Scope: `exchange_id` `18` (Toronto, TSX) and `48` (TSX Venture, TSXV). Research only, no app code.
Matrix: [`docs/per-exchange-capability-matrix.md`](../per-exchange-capability-matrix.md), Canada section.
Posture: free regulated-source-only (#532). Empty list `[]` means no source picked, with the reason in the cell.

## Sources evaluated

| Source | What it is | Access | Verdict |
|--------|------------|--------|---------|
| TMX Group issuer list | Monthly xlsx of every TSX and TSXV issuer: name, root ticker, sector, sub-sector, HQ province, listing date, interlisted venues, market cap, shares, YTD volume. Linked from the MiG report page. | Free, plain HTTPS download, no login. Footer: "(c) TSX Inc. Do not copy, distribute, sell or modify without prior written consent." | Use for universe and company profile only. Not a filings, fundamentals or events feed. |
| TMX MiG report | Monthly PDF market statistics. | Free. | Aggregates only, nothing per issuer beyond counts. Not used. |
| TMX dividend, quote and company data (TMX Money, Datalinx) | Per-issuer dividends, financials, events. | Paid subscription. The TSX "declaring dividends" page is issuer guidance, not data. | Out under the free-only posture. |
| SEDAR+ | CSA national filing system: continuous disclosure, financial statements (PDF), material change reports, early warning reports. | Public website only. No public API or bulk feed. Terms of Use allow limited unaltered extracts for informational or internal use and give no right to download or reuse content outside the site. Bulk access is through CSA Data Distribution Services, which is licensed and negotiated. | Best source for filings, but not usable by automated fetch. Left out until a DDS licence exists. |
| SEDI | CSA insider reporting system, public search. | Per-insider web search. Bulk SEDI data is a DDS product, same licence route as SEDAR+. | Same as SEDAR+: no free automated feed. |
| SEC EDGAR (data.sec.gov submissions) | Canadian issuers that cross-list in the US file 40-F, 6-K, F-X and similar. | Free JSON, needs a User-Agent. | Real but partial. Only SEC registrants. |

Coverage of the EDGAR route, measured from the October 2026 issuer list: 179 of 2,340 TSX issuers (7.6%) and 14 of 1,491 TSXV issuers (0.9%) name a NYSE or Nasdaq venue as an interlisting. Not every one of those is an SEC registrant, so this is an upper bound.

EDGAR gives filing metadata only. 40-F annual reports are not XBRL-tagged the way 10-K is, so it does not give fundamentals. Canadian cross-listed issuers filing 40-F are also exempt from Section 16, so there is no Form 4 insider feed from it. The sample (Royal Bank of Canada, CIK 1000275) shows `4` and `3` forms in the recent list, but those are filings where RBC is the reporting owner of a US issuer, not RBC's own insiders.

## Capability decisions

Both venues get the same answer except `filings`, where the EDGAR route is meaningful for TSX and negligible for TSXV.

| Capability | `18` TSX | `48` TSXV | Reason |
|------------|----------|-----------|--------|
| filings | `["sec_edgar_40f"]` | `[]` | SEDAR+ has the full set but no automated access without a DDS licence. EDGAR covers the cross-listed minority (7.6% of TSX). TSXV: 0.9%, not worth a pick. |
| fundamentals | `[]` | `[]` | SEDAR+ statements are PDFs, behind the same access limit. 40-F carries no XBRL facts. |
| dividends | `[]` | `[]` | TMX dividend data is paid. No free structured feed. |
| insider | `[]` | `[]` | SEDI is per-insider web search. Bulk is DDS only. |
| analyst | `[]` | `[]` | No free regulated source. |
| ratings | `[]` | `[]` | No free regulated source. |
| esg | `[]` | `[]` | No free regulated source. |
| ownership | `[]` | `[]` | Early warning reports live on SEDAR+ (same limit). US 13F covers US managers only. |
| corporate_events | `[]` | `[]` | Material change reports live on SEDAR+ (same limit). |
| business_summary | `["tmx_issuer_list"]` | `["tmx_issuer_list"]` | Sector, sub-sector, HQ province, listing date and interlisting only. No prose business description. Partial, but the only free per-issuer profile. |
| officers | `[]` | `[]` | Only in SEDAR+ filings or paid data. |

Provider tags are proposed, like the other regions: `sec_edgar_40f`, `tmx_issuer_list`. PR 3's enum reconciliation decides the final spelling.

## What would change the answer

- A CSA DDS licence would unlock `filings`, `insider`, `ownership` and `corporate_events` for both venues in one step. That is a licensing and cost decision for the operator, not an engineering one.
- A free TMX dividend or events feed would fill `dividends`. None was found.

## Notes for the matrix

- `asset_class`: the matrix doc asks whether Canada needs its own value (rows stay `unknown` per #514). The issuer list's `Sector` column already separates operating companies from `ETP` and `Closed-End Funds`, so a venue-level `na_equity` value would still need an instrument-level split. Left to the vocabulary ticket, not decided here.
- The issuer list uses its own `Co_ID` (`ROY0003`, `V-04204`) and a root ticker without the `.TO` / `.V` suffix. Any join to eToro symbols has to handle that. TSXV rows also carry a numeric `PO ID`.
- Issuer list redistribution is restricted by its footer, so fixtures keep one row each as a schema sample. The workbook is not committed.

## Fixtures

Retrieved 2026-12-05. Naming follows [`per-exchange-samples/README.md`](per-exchange-samples/README.md).

| File | Source |
|------|--------|
| `per-exchange-samples/18_tmx_issuers_RY.json` | TMX issuer list, TSX sheet, Royal Bank of Canada, one row |
| `per-exchange-samples/48_tmx_issuers_ONE.json` | TMX issuer list, TSXV sheet, 01 Quantum Inc., one row |
| `per-exchange-samples/18_sec_edgar_1000275.json` | SEC submissions API for Royal Bank of Canada, trimmed |

No fixture exists for SEDAR+ or SEDI because neither offers a public machine-readable endpoint. The TSXV EDGAR route was not sampled given its 0.9% coverage.
