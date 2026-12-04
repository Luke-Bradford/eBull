# #3870: the PIT fundamentals bundle's clock

Refs #3714, #3360. Code: `app/services/pit_fundamentals.py` (`parse_submissions`, `filing_date_clock`,
`read_clock_snapshot`), `scripts/build_3360_pit_fundamentals.py --clock`, `scripts/export_3870_pit_clock.py`.

## Problem

`parse_submissions` read `submissions.zip` `acceptanceDateTime` through `normalise_acceptance`. #3714 measured that
field moving ±4/5 h between captures of one filing, early in some and late in others. The bundle pins its archive
sha, so a rebuild reproduces, but the pinned clock can be wrong.

## Where the full timestamp is used (exposure trace)

The bundle keeps the whole instant, not a date. Each use, and what a ±4/5 h error does to it:

| Use | Reads | Effect of a drifted instant |
|---|---|---|
| Public at D (`value_as_of`, `public_events`) | NY **date** of acceptance `< D` | Wrong only when the shift crosses NY midnight: an evening acceptance read as the next day (or the reverse) moves public-from by one session. |
| `prospective_period` (rule 4) | `period_end > ` NY date of acceptance | Same one-day edge: a row can flip between stored and blocking. |
| "Maximal acceptance" (rule 8) | the **instant**, ties → `ambiguous` | Two accessions accepted the same NY day can swap order, so a restatement and its original trade places as "latest", or a tie appears or vanishes. A date-only argument does not cover this. |
| Rule 10 total order, accession index | the instant | Reorders stored arrays; reproducible but wrong. |
| `supported_through` | NY date of the latest acceptance | Moves the capture horizon by up to one day. |

So the exposure is the NY-midnight edge **and** same-day ordering. "Date-only, conservative" is not a safe claim for
the bundle, which is why the clock source changes rather than being argued safe.

## Rule (next bundle version)

Per accession, first match wins:

1. **Header**: the snapshot row, i.e. `sec_filing_manifest.accepted_at` where it equals the `found`
   `sec_acceptance_checks.acceptance_utc` (EDGAR header, #3714). Clock label `header`.
2. **Fallback**: the last millisecond of the New York day of the filing's `filingDate`. Clock label `filing_date`.
   EDGAR's filing date is the acceptance date, or the next business day after 17:30 New York time, so the true
   acceptance date is never later than `filingDate`. The fallback can only delay public-from, never advance it.
   Its cost: a fallback filing orders after every header-clocked filing of the same day, so on a same-day restatement
   it can win "latest" over a header-clocked original. This is the conservative direction and is counted, not hidden.
3. Neither: `no_acceptance` (not admitted), as before.

`submissions.zip` `acceptanceDateTime` is **not read as a time** in this mode (the column must still exist, for the
shape checks). A build without `--clock` keeps the old clock, labelled `submissions_json` in each accession row and
in the manifest.

## Artefact changes

- Shard schema `pit-fundamentals-shard-v2`: each accession carries `clock` (`header` | `filing_date` |
  `submissions_json`); the loader refuses an unknown label, and a `filing_date` acceptance that is not end of NY day.
- The snapshot (`pit-clock-snapshot-v1`) is copied to `inputs/clock.json`, hashed from the copy, and its sha256 is in
  `manifest.input_sha256.clock`. `manifest.clock` reports the mode, snapshot rows, and how many accessions took the
  header and how many the fallback.
- `POLICY` covers the new constants and code, so a bundle built before this change is refused by the loader.

## Not done here

- `pit_market_cap_build` (#3841) still calls `parse_submissions` without a clock, so its own acceptance is unchanged;
  moving it onto the snapshot, and the factor panel with it, is a follow-up that needs its own rebuild and pin.
- No full-population build has been run: this seat has no access to the SEC bulk archives, so the header/fallback split
  on real data is unmeasured. `manifest.clock` reports it on the first build.
