# The twelve required metrics (T22)

The project overview (§4) lists twelve required metrics, and the Dataset Description (Appendix A) defines them.
[`marketsim_m2/metrics.py`](../marketsim_m2/metrics.py) computes them in Spark:
- metrics 1 to 4 and 11 in Spark SQL;
- metrics 5 to 10 in the DataFrame API;
- metric 12 once, against the held-out labels.

They are stored in `analytics.required_metrics` (385 rows; grain: metric, run or `ALL`, subject) and
[`../output/required_metrics.csv`](../output/required_metrics.csv). For each one, Appendix A asks us to state the
population, the time window and the null policy, and the brief asks us to name the estimator, with its error where
it is approximate. Both are below. Notebook 04, sections 25 and 26, shows them. To compute them again (about 30 s):

```sh
docker compose exec workbench python -m marketsim_m2.metrics
```

All per-run values use each run's window, 2 January to 30 June 2025. `ALL` pools the three runs (summed numerators
over summed denominators, M1's rule) where pooling means something: metrics 1 to 4 and 12. Metrics 5 to 11 describe
one market each, so they are reported per run only.

## Data quality: metrics 1 to 4, against M1

| # | Metric | ALL | RUN-2025A | RUN-2025B | RUN-2025C |
|---|---|---:|---:|---:|---:|
| 1 | Bar completeness | 0.998975 | 0.999001 | 0.998962 | 0.998962 |
| 2 | OHLC validity rate | 0.999700 | 0.999701 | 0.999700 | 0.999700 |
| 3 | Minute-to-daily reconciliation (vendor's conventions) | 0.671775 | 0.677741 | 0.669903 | 0.667681 |
| 3 | the same, on the values as delivered | 0.638907 | 0.644241 | 0.636893 | 0.635584 |
| 3 | days missing at the vendor / days on either side | 0.008695 | 0.008237 | 0.010159 | 0.007688 |
| 4 | Rejected-record rate | 0.008353 | 0.012461 | 0.008087 | 0.004297 |
| 4 | Late-record rate (of accepted bars) | 0.004999 | 0.005006 | 0.004994 | 0.004998 |

RUN-TEST, the run that does not exist, has 260 received bars, all rejected (rate 1) and all with valid prices.

**Against M1:** all 26 of M1's rows for metrics 1 to 4 (`M1/output/metrics.csv`) have the same numerator, the same
denominator and the same value, exactly ([`../output/required_metrics_vs_m1.csv`](../output/required_metrics_vs_m1.csv)).

**What it took:** the first Spark run differed from M1 on metric 3 by 3 days (7,273 matched against 7,276).
- **Rounding:** the vendor quotes FENM's volume in hundreds. On 4 days, our volume divided by 100 ends in exactly
  .5, for example 9,238.5 against the vendor's 9,238. The vendor and M1's pandas round such halves to even; Spark's
  `round()` rounds them up. Using `bround` (half to even) gives M1's numbers on every row (decision M2-T22-4).
- **Volume unit:** the unit itself comes from the exact median ratio per security (`percentile`, not the
  approximate one), as in T10's SQL.

## Market behaviour: metrics 5 to 11

| # | Metric | Subject | RUN-2025A | RUN-2025B | RUN-2025C |
|---|---|---|---:|---:|---:|
| 5 | Annualised realised volatility | index | 0.3275 | 0.1618 | 0.5158 |
| 5 | | companies (mean of 30) | 0.5158 | 0.2890 | 0.8040 |
| 6 | Parkinson (range-based) volatility | index | 0.3380 | 0.1598 | 0.5156 |
| 6 | Parkinson / realised | index | 1.032 | 0.988 | 1.000 |
| 6 | | companies (mean) | 1.002 | 0.968 | 0.988 |
| 7 | Skew of daily index returns | Spark `skewness` (population) | −0.0433 | −0.9144 | 0.2446 |
| 7 | | sample-adjusted, as pandas `skew` | −0.0439 | −0.9258 | 0.2477 |
| 7 | Excess kurtosis | Spark `kurtosis` (population, already excess) | 5.655 | 4.654 | 0.843 |
| 7 | | sample-adjusted, as pandas `kurt` | 5.944 | 4.902 | 0.929 |
| 8 | Volatility memory, lag 1 | index | 0.4956 | 0.3573 | 0.1624 |
| 8 | lag 5 | index | 0.2323 | 0.1094 | 0.0955 |
| 8 | lag 20 | index | 0.1714 | −0.0799 | −0.0467 |
| 9 | Leverage effect | index | −0.1037 | −0.0419 | 0.0196 |
| 10 | Intraday shape: first and last 30 minutes / 12:00–13:30 | index | 1.2102 | 0.9962 | 1.2460 |
| 11 | Correlation by regime, calm | pairs of companies | 0.3269 | 0.0926 | 0.3227 |
| 11 | normal | | 0.2362 | 0.2646 | 0.2888 |
| 11 | stressed | | 0.4415 | 0.4050 | 0.3810 |
| 11 | stressed − calm | | 0.1145 | 0.3125 | 0.0583 |

Every company's own realised and Parkinson volatility is in the table too (subject = its ticker).

**Spark against pandas, explained (metric 7):** Spark's `skewness()` and `kurtosis()` are population moments: the
third and fourth central moments over the second's power, `kurtosis` with 3 already subtracted. pandas' `skew()` and
`kurt()` adjust them for the sample size:
- G1 = g1 · √(n(n−1)) / (n−2);
- G2 = ((n+1) g2 + 6) (n−1) / ((n−2)(n−3)).

With n = 122, skew moves by about 1 % and excess kurtosis by 5 to 10 % (5.655 against 5.944 in RUN-2025A, 0.843
against 0.929 in RUN-2025C). We report
both. The certification scorecard (T19) uses Spark's, with its noise band √(24/n) for that estimator. A test checks
both against numpy and pandas on M1's daily bars.

**Percentiles:** no metric needs one except metric 11's median pair correlation, which is reported beside the mean,
using `percentile_approx` with accuracy 10,000 (relative error 1/10,000). The volume unit of metric 3 uses the exact
`percentile`.

## Regime detection: metric 12, the one look at the labels

`regime_labels.csv` is the simulator's hidden climate for every run-day: truth, held out. The rule that reads it is a
failed deliverable (DD §3.8), so our regimes were built without it (T17), committed (`f3f03cd`), and only then scored,
once:

```sh
docker compose exec workbench python -m marketsim_m2.metrics --score-regimes
```

Before scoring, git confirmed that `regime.py` and `output/regime_ours.csv` were byte for byte as committed in T17.
The scorer then:
- opened the labels file for the first and only time;
- compared it with our labels;
- wrote [`../output/regime_score.csv`](../output/regime_score.csv) and the confusion matrix
  [`../output/regime_confusion.csv`](../output/regime_confusion.csv);
- recorded the SHA-256 of the labels, of our labels and of the rule's code in
  [`../output/regime_score_record.json`](../output/regime_score_record.json) (22 November 2026, 12:54 UTC).

It refuses to run again, and a test checks that the rule and our labels still have the recorded fingerprints: the rule
was not changed after it was scored.

| Run | Calm precision / recall | Normal precision / recall | Stressed precision / recall | Accuracy |
|---|---|---|---|---:|
| RUN-2025A | 1.000 / 1.000 (43) | 1.000 / 1.000 (54) | 1.000 / 1.000 (26) | 123 / 123 |
| RUN-2025B | 1.000 / 1.000 (35) | 1.000 / 1.000 (63) | 1.000 / 1.000 (25) | 123 / 123 |
| RUN-2025C | 1.000 / 1.000 (18) | 1.000 / 0.962 (25 of 26) | 0.988 / 1.000 (79 of 80) | 122 / 123 |
| **All runs** | **1.000 / 1.000** | **1.000 / 0.993** | **0.992 / 1.000** | **368 / 369** |

The rule labels 368 of the 369 run-days as the simulator did. The one miss is a RUN-2025C day that was truly normal and
that we call stressed. T17 had reported four days whose top probability was below 0.9, one of them RUN-2025C's
28 February (stressed at 0.76). Whether the miss is that day was not checked, because checking would need a second
look at the labels.

**Why the rule does this well:** it reads the simulator's own mechanism.
- **Evidence:** the market's share of every company's move, set by the climate, as the gap between the index's
  volatility and its companies'.
- **Decoding:** each run's own transition matrix.

Neither the run's volatility level nor its bursts of news moves that gap.
