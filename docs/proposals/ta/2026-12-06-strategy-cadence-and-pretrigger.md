# Strategy cadence and bounded pre-trigger state (#2465)

Refs #2240, #2437. Follow-up to #2464.

## Finding

`strategy_signal_scan` evaluates COMPLETED `price_daily` bars one bar in arrears. It has no pre-trigger state and no
intraday evaluator. The only honest verdicts are `fired`, `not_fired` and `not_evaluable`; a fired entry awaiting its
exit is an open observation, not a pending strategy. Showing "about to fire" from a forming daily bar would change the
sampled rule, and acting on it would attach an unvalidated intraday decision to daily-close backtest evidence.

## Contract

1. **Declared cadence.** Every `StrategyEntry` declares `evaluation_cadence` and `confirmation_basis`
   (`app/services/strategy_cadence.py`; required, so none can be registered without them). The only cadence today is
   `completed_daily_bar` / `completed_bar_close`. A daily-close strategy evaluates only after the completed bar and
   targets the already-declared next executable fill; it never claims sub-day responsiveness.
2. **Identity, without rotation.** `StrategyIdentity.version` hashes `strategy_registry.py`'s bytes, so editing it
   would rotate every stored version. The default cadence therefore adds nothing to identity params (no stored version
   moves), and any other cadence must carry `evaluation_cadence` and `confirmation_basis` in its params
   (`cadence_identity_violations`, pinned by `tests/test_strategy_cadence.py`). An intraday strategy is thus a new,
   pre-registered version, backtested and forward-validated on the same bar cadence, spread/cost model and session rules
   it will execute. No intraday cadence is registered.
3. **Near-trigger is observation-only.** `app/services/strategy_pretrigger.py` defines distance per conjunct
   (`NEAR_TRIGGER_DEFINITION_VERSION = near-trigger-v1`): the remaining move, in the conjunct's own unit, until it
   holds (`<= 0` holds), with its own `near_band`. `near` means not fired, at least one conjunct pending, and every
   pending conjunct within its band. There is no composite score or percentage, and no module under `app/` imports the
   module (tested), so it can never become an execution gate.
4. **Gate.** S-1..S-4 are harness-validation controls (#2443). The writer refuses any strategy whose purpose is not
   `capital_candidate`, so the table is empty until one is registered and has passed the evidence gates. No proximity is
   computed for any current strategy.
5. **Bounded storage.** `strategy_pretrigger_state` (sql/532) holds the LATEST state per
   `(strategy_version, instrument_id, cadence)`, upserted in place; an older bar never overwrites a newer one.
   Routine negatives are never appended. Fired signals stay durable in `strategy_signals`.
6. **Operator view.** `read_pretrigger_summary` returns aggregate counts per cadence and state plus the next evaluation
   time (from the scheduler's own cadence). Per-instrument rows come only from `read_pretrigger_drilldown` (one
   strategy, one cadence, at most 200 rows). No API route or page is added yet: with the gate holding the table empty
   there is no reader to name, and a route without one would break the repo's reader rule. The web surface lands with
   the first capital candidate.
7. **Telemetry.** `app/services/strategy_cadence_freshness.py` reports per cadence `ok` / `late` / `missed` /
   `never_run` and the count of scheduled evaluations due and not completed since the last success. It complements
   `strategy_scan_freshness`, which measures bar lag against the price corpus.

## Budget (measured)

`PYTHONPATH=. uv run python scripts/measure_2465_pretrigger_budget.py`, dev DB, 2026-12-06, 20,000 sample rows with three
conjuncts:

| Quantity | Value |
| --- | --- |
| Bytes per row (heap + primary-key index) | 719.3 |
| `distances` text, three conjuncts | 374 bytes |
| Per-row cap: writer / table CHECK | 768 / 1024 bytes |
| Validated universe | 6,879 instruments |
| Worst case: 8 live versions x 6,879 x 1 cadence | 55,032 rows, about 39.6 MB |
| Table row budget (`PRETRIGGER_MAX_ROWS`) | 100,000, enforced in the writer's transaction |
| Retention (`PRETRIGGER_RETENTION_DAYS`) | 14 days after the bar, by `prune_pretrigger_state` |

The writer cap is lower than the CHECK because jsonb can render a number longer than Python does (`1e-05` as
`0.00001`). `prune_pretrigger_state` is not yet scheduled: nothing writes rows, so its job lands with the first
writer.
