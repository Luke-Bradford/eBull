# #3787 — drawdown-triggered re-underwriting: research findings (2026-12-05)

Research step only. Nothing here changes a rule, alert or order path. Script: `scripts/research_3787/drawdown_reunderwriting.py`
(run from the repo root: `PYTHONPATH=. uv run python scripts/research_3787/drawdown_reunderwriting.py --out docs/research/3787-drawdown-results.json`).
Full output for all four trigger rules: `docs/research/3787-drawdown-results.json`. The DB is opened read-only.

## Question

When a held position falls sharply, does a review that exits only on adverse new information beat holding it, or
exiting at once? Chan (2003, JFE) is the prior to test: large moves with public news continue, large moves without news
reverse. That is the operator's intuition ("a fall with no new information means nothing, wait") stated as a hypothesis.

## Method

- **Book:** the momentum book chosen in the 3822 research (risk-adjusted 12-1, top 500 by trailing dollar volume, close at
  least $5, top 30 equal weight, monthly), on the survivorship-free Intrader archive, 119 formations, 2014-10..2024-08.
  The 3740 historical formations are a factor panel with monthly returns and no daily path, so they could not supply
  held-position paths; the live momentum book did.
- **Trigger (published, not the 25% pot figure):** Chan forms on the one-month return cross-section and treats its
  extreme decile as the move. A held name triggers when its one-month return is at or below the 10th percentile of the
  same-month return across the 500-name universe. Sensitivities: the 20th percentile, and fixed -15% / -25% months
  (Kaminski and Lo's stop-loss rules are fixed-threshold; shown for comparison, not as the choice).
- **Information scan, point in time:** 8-K item codes filed inside the trigger month, from the SEC submissions archive
  (it holds delisted names and reaches 2004; `filing_events` only reaches 2016 and only live names). Severity from
  `sec_8k_item_codes`. *No news* = no material or critical item. *News* = a material item. *Adverse* = a critical item
  (bankruptcy, delisting notice, auditor change, non-reliance, impairment and so on). All 9,091 linked issuers had archive
  coverage, so no event is "unknown".
- **Arms, per event, over 1/3/6/12 months after the trigger month-end:** (a) hold regardless; (b) exit at the trigger
  (cash, one 0.1% exit cost); (c) exit only if adverse; (d) exit if any news (wider reading of (c)). A name that stops
  trading earns its last available return, then cash (the backtest's rule).
- **Statistics:** mean, median and a 95% bootstrap interval that resamples trigger months (events cluster in market-wide
  months). Table 1 uses the name's return in excess of the same-month universe median forward return; Table 2 is raw.

## Result (trigger: Chan decile; 396 events, 3 adverse, 228 news, 165 no news)

**Table 1: hold-arm excess forward return (name minus same-month universe median), by information class**

| arm | 1m | 3m | 6m | 12m |
|---|---|---|---|---|
| no_news | +3.15% [-1.74%, +9.03%] (med -0.15%, n=163) | -1.16% [-6.20%, +4.10%] (med -2.95%, n=160) | -1.58% [-10.00%, +6.59%] (med -5.65%, n=159) | -8.70% [-18.50%, +1.59%] (med -13.79%, n=151) |
| news | +1.65% [-0.69%, +4.23%] (med +0.78%, n=227) | +3.42% [-0.47%, +7.62%] (med +0.56%, n=222) | +1.79% [-3.88%, +7.61%] (med -4.65%, n=217) | -2.69% [-11.78%, +7.31%] (med -6.87%, n=209) |
| adverse | -8.26% [-24.46%, +5.15%] (med -5.46%, n=3) | -24.10% [-50.51%, -10.09%] (med -11.72%, n=3) | -21.51% [-31.22%, -11.80%] (med -21.51%, n=2) | -36.00% [-48.23%, -23.77%] (med -36.00%, n=2) |

**Table 2: arms, net of cost**

| arm | 1m | 3m | 6m | 12m |
|---|---|---|---|---|
| a_hold | +3.32% [+0.10%, +6.84%] (med +1.64%, n=393) | +3.73% [-0.30%, +8.21%] (med +1.09%, n=385) | +4.22% [-2.09%, +10.82%] (med -0.43%, n=378) | +2.14% [-6.79%, +10.02%] (med -4.62%, n=362) |
| b_exit | -0.10% [-0.10%, -0.10%] (med -0.10%, n=393) | -0.10% [-0.10%, -0.10%] (med -0.10%, n=385) | -0.10% [-0.10%, -0.10%] (med -0.10%, n=378) | -0.10% [-0.10%, -0.10%] (med -0.10%, n=362) |
| c_exit_if_adverse | +3.36% [+0.12%, +6.88%] (med +1.47%, n=393) | +3.86% [-0.18%, +8.31%] (med +1.09%, n=385) | +4.30% [-1.91%, +10.83%] (med -0.23%, n=378) | +2.19% [-6.73%, +10.02%] (med -4.53%, n=362) |
| d_exit_if_news | +1.84% [-0.12%, +4.44%] (med -0.10%, n=393) | +0.50% [-1.96%, +3.08%] (med -0.10%, n=385) | +1.32% [-2.27%, +5.36%] (med -0.10%, n=378) | -0.13% [-4.51%, +4.39%] (med -0.10%, n=362) |
| b_minus_a | -3.42% [-6.99%, -0.20%] (med -1.74%, n=393) | -3.83% [-8.35%, +0.18%] (med -1.19%, n=385) | -4.32% [-10.93%, +1.95%] (med +0.33%, n=378) | -2.24% [-10.13%, +6.69%] (med +4.52%, n=362) |
| c_minus_a | +0.04% [-0.04%, +0.15%] (med +0.00%, n=393) | +0.13% [-0.00%, +0.38%] (med +0.00%, n=385) | +0.08% [-0.00%, +0.23%] (med +0.00%, n=378) | +0.06% [-0.00%, +0.18%] (med +0.00%, n=362) |
| d_minus_a | -1.47% [-3.13%, +0.19%] (med +0.00%, n=393) | -3.23% [-6.13%, -0.69%] (med +0.00%, n=385) | -2.90% [-6.97%, +0.98%] (med +0.00%, n=378) | -2.27% [-8.71%, +4.14%] (med +0.00%, n=362) |

### Sensitivity (mean difference to holding, 3 and 12 months; interval in brackets)

| trigger | events | b minus a, 3m | b minus a, 12m | d minus a, 3m | d minus a, 12m | c has events |
|---|---|---|---|---|---|---|
| decile (Chan) | 396 | -3.83% [-8.35, +0.18] | -2.24% [-10.13, +6.69] | -3.23% [-6.13, -0.69] | -2.27% [-8.71, +4.14] | 3 |
| 20th percentile | 754 | -4.10% [-7.35, -1.11] | -7.46% [-14.45, -0.23] | -2.77% [-4.89, -1.05] | -4.28% [-8.95, +0.10] | 6 |
| fixed -15% month | 201 | -5.05% [-12.83, +2.76] | -1.79% [-21.92, +17.09] | -2.98% [-7.70, +1.45] | +0.37% [-9.45, +10.12] | 1 |
| fixed -25% month | 56 | -15.31% [-34.03, +2.81] | -13.49% [-55.69, +23.78] | -10.97% [-25.89, -0.50] | -0.04% [-20.60, +17.82] | 1 |

## What it says

1. **The review's adverse-information arm is empty.** A critical 8-K item came with only 3 of 396 decile falls (6 of 754
   at the 20th percentile) in ten years. Arm (c) differs from holding by under 0.2 points at every horizon, by
   construction. This rule cannot be validated on this data, and it would almost never fire.
2. **Chan's prior is not borne out, and not refuted.** No-news falls do not reverse: their excess forward return is
   +3.2% at 1m, then -1.2%, -1.6% and -8.7% at 3, 6 and 12 months (all intervals include zero). News falls do not
   continue either: +1.7%, +3.4%, +1.8%, -2.7%, again within noise. The two classes cannot be told apart at these
   sample sizes. The direction at 12 months (no-news falls lag by 8.7 points) is the opposite of "wait, it reverses".
3. **Exiting at the trigger does not beat holding.** (b) minus (a) is negative at every horizon and every trigger rule in
   the mean; it is significantly negative at 1m for the decile rule and at 1m-12m for the 20th percentile. At 6m and 12m
   the median difference is positive for the decile rule (exit beats the median faller), while the mean says hold: a few
   large rebounds carry the mean. This is a fat-tailed, mixed result, not evidence for a stop.
4. **Exit on any news (d) also does not beat holding:** significantly worse at 3m for three of four rules; neutral at 12m.
5. **The review fires long before a wide stop.** Of 396 decile triggers, 0.5% (2) had already fallen 3 monthly
   standard deviations below entry at an earlier month-end (1.5% at a fixed -15%, 0% at -25%). The monthly review is not
   pre-empted by a volatility stop. The constraint to keep broker-side stops on non-core positions is not touched.

## Limits of the data

- **One book, one regime.** Momentum names, 2014-2024, a rising market with a short 2020 crash and a 2022 drawdown.
  No 2008. Falls in a momentum top-30 are falls from strength; a value or income position may behave differently.
- **Small samples, overlapping windows.** 396 events over 119 months. Events in the same month share a market, and
  forward windows of adjacent months overlap, so the intervals (resampled by trigger month) are still optimistic at 6m
  and 12m.
- **"News" is an 8-K item.** Chan used headlines. The 8-K proxy sees only what the company files; press coverage,
  analyst downgrades and sentiment are not in this test (the research archive has no sentiment history for delisted names).
  Fundamentals revisions, insider and 13D activity, thesis predicates and the factor signal were not tested: none
  exists point in time for this archive's history.
- **Monthly granularity.** The trigger and the stop check use month-end returns, so an intra-month stop hit is missed.
- **Cash baseline.** Exit earns 0% less cost and is not redeployed; a redeployed exit would add the book's average
  return, which would make (b) look worse against holding in a rising market.
- **Delisted names.** 8 of the 362 decile events with a 12-month window ran out of bars and were cashed out at their last
  return. If all lost 100%, holding's 12-month mean falls by about 2.2 points, bringing it level with exit at 12m. At 1m
  to 6m it moves the means by at most 1 point.
- **Costs.** 0.1% per side; the spread on the stocks that actually fall may be wider.

## Recommendation

**Do not build an automated hold / cut / re-target rule from this evidence.** No arm reliably beats holding the book's
fallers, the information-keyed arm almost never has an event, and Chan's no-news reversal did not appear. A rule would
be built on a hypothesis the data does not support.

If a review is still wanted, build it as a read-only prompt that puts the news scan next to the position for the operator
and records the decision in the exit field; it needs no edge, only that the operator reads new filings after a sharp fall.
The two reasons it is cheap: the review fires well before the volatility stop, and holding through is not
penalised by the data. Re-test before any automation once the live momentum book has its own forward record and a
point-in-time news and fundamentals-revision history exists.
