# Horizon context: storage contract and measured budget (#2523)

`strategy_decision_horizon_contexts` holds one row per `strategy_decision_contexts`
row (fired or refused candidate), keyed by `context_id`. It is **not** written for
routine not-fired evaluations, bars, indicators or instrument-days; those stay
aggregate census/telemetry. Rolling inputs are recomputed from bounded raw sources
(`strategy_regime_context`, `strategy_shock_mechanism`).

## Identity

`horizon_context_version` hashes the frozen definition (horizons, minimum coverage
0.80, minimum sector members 5, intraday minimum coverage 0.95, return/trend/
decomposition formulas, session rule), the regime version and the mechanism
classifier version. Each row also stores the regime version, cohort version, source
version, knowledge session (latest completed session, strictly before the decision's
New York date), thresholds, point-in-time provider industry, mechanism and intraday
source/coverage.

## Fail-closed rules

Any missing classification or sector, sector outside the cohort, partial coverage
below the frozen threshold, thin sector, missing mechanism, or an intraday
candidate lacking complete intraday coverage gives `verdict = 'refused'` with a
named reason. A usable row has every measure non-NULL (CHECK). Gaps are never stored
as zero or false.

## Measured budget

`scripts/measure_2523_horizon_context_budget.py --rows 20000` (dev DB, real
instrument IDs, one rolled-back transaction):

| measure | value |
| --- | --- |
| rows | 20,000 |
| heap | 9.11 MB (455 B/row) |
| indexes | 0.47 MB (primary key only, 23 B/row) |
| total | 9.61 MB (480 B/row) |
| WAL for the horizon inserts | 11.8 MB (588 B/row, includes FK check/hint-bit traffic) |
| decision-time lookup (strategy, version, instrument, newest decision) | index scans only, 0.04 ms |

The lookup rides the parent's existing `strategy_decision_context_unique` index and
the horizon primary key; no new secondary index is added.

## Retention

Rows follow their parent (`ON DELETE CASCADE`). At 480 B/row, one million decisions
cost about 0.5 GB, so no partitioning or separate drop job is needed; if the parent
table is partitioned later, partition the horizon table on the same boundary.

## UI

No route reads these rows per instrument. Any UI use is aggregate/promotion metadata
only.
