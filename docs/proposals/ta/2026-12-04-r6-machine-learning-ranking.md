# R6 machine-learning ranking arm

Status: **closed before measurement**.

Gu, Kelly and Xiu (2020) report that non-linear models improve return forecasts
over linear factor sorts, chiefly by combining momentum, liquidity and
volatility signals. This arm freezes those three feature families before a
historical outcome is read:

| Feature identifier | Family |
| --- | --- |
| `momentum_12m_skip_1m` | momentum |
| `turnover_21d` | liquidity |
| `realized_volatility_21d` | volatility |

The frozen non-linear candidate is a two-hidden-layer ReLU ranker with layers
`(32, 16)`. The comparator is a linear ranker on the identical three inputs.
The only permitted sequence is train (2015-01-02 to 2019-12-31), validation
(2020-01-02 to 2021-12-31), then one sealed test (2022-01-03 to 2024-08-30).
The ranges are disjoint and chronological; shuffling and k-fold cross-validation
are prohibited. Any later admissible study must apply the programme's published,
widely-traded-signal haircut before judging the comparison.

Every evaluation supplies one decision session inside each declared split and
passes every session through the point-in-time gate before either trainer runs.
If that authorization succeeds, the linear trainer runs first, then the neural
trainer, then the same-input comparison is recorded before any model selection.

The current point-in-time gate refuses the complete machine-learning input set
before either model can fit. Therefore the linear comparison cannot be measured,
and this arm closes without a model selection. No return, Sharpe, cost, benchmark
or haircut result has been produced. A future study may reopen only after the
point-in-time gate admits its required readers; it must retain this frozen
protocol and report the linear comparison before considering the neural model.
