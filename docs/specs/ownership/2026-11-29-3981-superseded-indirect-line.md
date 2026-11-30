# #3981 — a Form 3 I line is dropped when a later indirect total supersedes it

Status: built (2026-11-29; `_INSIDER_SUPERSEDED_INDIRECT_LINE_DROP` in both `_current`
refreshers of `app/services/ownership_observations.py`, PR #3983). A/B
`scripts/ab_3981_superseded_indirect_line.py`, tests `tests/test_3981_superseded_indirect_line.py`.
This document records the rule, the deploy step and the measured result.

## Problem

A DERA `:NDH:` holdings line is stored under the holder's relationship key (`direct` for an
officer or director), not under its Table I D/I. The holding-line sum refuses when the holder
also has an `indirect` row, so a single I-marked line wins the `direct` key. The rollup adds
`direct` and `indirect` together, so a later Form 4 indirect total that already includes that
line counts it twice.

MNSO, Ye Guofu: Form 3 `0001104659-26-030863` line "by Mini Investment Limited" 314,290,482 on
`direct`, plus Form 4 `0001104659-26-069242` indirect total 791,641,061 → 1,106,388,545 shares
(89.40% of shares outstanding).

## Rule

A `:NDH:` winner on the `direct` key is dropped when all of these hold:

- the line itself is I-marked (its `direct_indirect`, not the key);
- no line of that accession under that key is D;
- the same holder has an XML `indirect` winner filed later;
- that later filing names the line's entity among its own non-derivative I lines. Names are
  compared lower-cased, without a leading "by" / "held by" / "held through" and punctuation.

A line whose entity the later filing does not name is kept; so is a blank name. `beneficial`
keys are untouched (the rollup takes their MAX). The `_current` key is not changed to D/I: one
row per (holder, nature) means I lines on `indirect` would lose to any Form 4 row on source
priority, and a separate entity could never be kept.

Known limit: a generic note ("See footnote", "Please see explanation below") matches the same
generic note in the later filing. It held for every case checked by hand (YRD, DSX, THCH, JHG),
but the rule cannot tell two footnoted entities with the same wording apart.

## Deploy

A projection change moves no observation watermark, so the repair sweep never re-runs these
instruments. Run the backfill once on each database after the code is deployed:

    PYTHONPATH=. uv run python -m scripts.ab_3981_superseded_indirect_line --apply

Dev: run 2026-11-29, 3,293 instruments refreshed.

## Result (dev, 2026-11-29, control `9ee165b2`)

- `_current` keys dropped: 142, all `direct` `:NDH:` keys; none added or otherwise changed.
- Insider totals: 63 down, 0 up, 47 unchanged (absorbed by owner-once / MAX).
- Over 100% of shares outstanding within the changed set: 10 before, 7 after.
- MNSO: 1,106,388,545 (89.40%) → 792,098,063 (64.00%).

Top 10 by change, checked on EDGAR (later filing names the dropped line's entity):

| symbol | before → after | dropped line | later filing |
|---|---|---|---|
| CSANY | 1,544,023,320 → 831,320,646 | `0001292814-26-001710` Aguassanta 712,702,674 | `0001292814-26-003194` repeats Aguassanta 712,702,674 |
| MNSO | 1,106,388,545 → 792,098,063 | `0001104659-26-030863` Mini Investment 314,290,482 | `0001104659-26-069242` Mini Investment 315,740,482 |
| YRD | 208,205,511 → 145,960,618 | `0001662544-26-000002` "See footnote" 62,244,893 | `0001662544-26-000006` "See footnote" 143,421,412 |
| JHG | 32,091,531 → 223,731 | `0001209191-23-006298` Trian 31,867,800 | `0001193125-26-295183` same note, 0 |
| NEGG | 26,522,139 → 4,276,449 | `0001493152-26-013996` Digital Grid 11,141,079 | `0001493152-26-041793` Digital Grid 11,101,665 |
| KLAR | 106,977,268 → 85,536,642 | `0002097107-26-000001` Flat Capital 24,651,816 | `0002097107-26-000004` Flat Capital 25,344,322 |
| TORO | 44,303,073 → 25,796,838 | `0001140361-26-010102` Pani Corp. 18,506,235 | `0001140361-26-024658` Pani Corp. 25,649,485 |
| THCH | 32,762,632 → 16,609,588 | `0001213900-26-030654` "See footnote" 16,153,044 | `0001213900-26-039718` (3/A) 16,153,040 |
| JKS | 30,876,983 → 15,279,315 | `0001104659-26-030210` Peaky Investments 10,858,184 (and two more holders) | `0001104659-26-061816` Peaky Investments 10,349,612 |
| DSX | 59,954,788 → 45,430,212 | `0000919574-26-001886` "See footnote" 8,278,726 (and three more holders) | `0000919574-26-006343` "See footnote" 9,647,846 / 18,210,394 |

NEGG falls by more than its dropped line: He Zhitao was counted twice in the insider slice
(22,245,690, 106% of shares outstanding). He is now counted once, in the blockholder slice,
as his 13D (11,851,279) with the Form 4 folded in.

## Still over 100% (outside this rule)

`--cap` over all 5,104 instruments with insider rows: 395 still have an insider total above
100% of shares outstanding. None is caused by this rule.

- 238: one holder alone exceeds the denominator. Examples: HQ (denominator ≈ 1 share,
  2,249,459,100%), microcaps whose insider holdings predate a reverse split (no
  `price_adjustments` row exists for any of the 395).
- 157: holders together exceed it, consistent with a one-class denominator on a dual-class
  issuer (MBLY 274%, FLNC 290%).

Both are denominator problems and need their own ticket.
