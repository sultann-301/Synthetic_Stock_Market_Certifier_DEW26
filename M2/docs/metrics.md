# The twelve required metrics

Spark writes **388 rows** to `analytics.required_metrics` and
[required_metrics.csv](../output/required_metrics.csv): the original 385 results plus three
company volume ratios for metric 10. Verification is recorded in
[fix evidence](evidence/fixes_2_3.json): all original rows agree within 1e-12, and every CSV
field matches the live database within that tolerance.
All 26 [M1 comparisons](../output/required_metrics_vs_m1.csv) have identical counts and values.
Code and complete definitions: [metrics.py](../marketsim_m2/metrics.py), `POLICY`.

## Populations and policies

The common batch window is **2 January–30 June 2025**, 123 trading days per run. Returns are
close-to-close natural-log returns on split-adjusted prices; the first return is null, not zero.
Annualisation uses 252 trading days. INDEX is excluded from cross-company averages and retains
its own explicitly named metrics. `ALL` pools numerators/denominators for metrics 1–4 and 12;
metrics 5–11 remain per run. Nothing is filled to manufacture a return or an observation.

| # | Definition and population | Window and null policy | Estimator |
|---|---|---|---|
| 1 | Accepted/expected bars, for listed securities and INDEX; session minutes less announced halts. | Batch window; a missing bar contributes zero accepted bars. | Exact counts |
| 2 | Valid positive OHLC/checked bars, across received batch bars, including rejected bars and RUN-TEST. | Batch window; rows missing any price are excluded from both counts. | Exact counts; rejected prices parsed from source payloads |
| 3 | Matched derived/vendor days over days compared; prices within 0.005 and volume exact on vendor conventions. | Batch window; missing-side days reported separately, not compared. | Exact counts; exact `percentile` median volume ratio |
| 4 | Rejected/received bars; accepted bars received over 60 seconds after minute-end/accepted bars. | Batch window; every received row counted once; lateness rate uses accepted bars only. | Exact counts |
| 5 | Annualised realised volatility, per security including INDEX. | Each security's days in the batch window; first return absent; at least two returns. | `stddev_samp(log_return) × sqrt(252)` |
| 6 | Parkinson volatility and its ratio to metric 5, per security. | Same eligible return-days; invalid/missing ranges excluded; undefined ratios null. | `sqrt(mean(ln(H/L)^2)/(4 ln(2))) × sqrt(252)` |
| 7 | Skew and excess kurtosis of daily INDEX returns. | Batch window; omit first null return. | Spark population `skewness`, `kurtosis`; sample-adjusted versions also reported |
| 8 | Pearson autocorrelation of absolute INDEX returns at 1, 5, 20 trading days. | Batch window; use pairs with both returns present, with calendar-day lags. | `corr` |
| 9 | Today's INDEX return against tomorrow's absolute return. | Batch window; valid consecutive trading-day pairs only. | `corr` |
| 10 | Open/close versus midday (12:00–13:30): mean absolute INDEX minute return, plus mean company volume per accepted minute bar (INDEX excluded). | Normal-length batch days. Price excludes minute 0 and returns across gaps; volume includes those accepted bars without filling missing bars. | Two ratios of means; zero/absent midday denominator yields null |
| 11 | Pairwise company correlation by our calm/normal/stressed regimes, per run. | Batch days in that regime; at least ten common return-days per pair. | Pearson per pair, then mean; median uses `percentile_approx`, accuracy 10,000 |
| 12 | Regime precision and recall, per run/regime and pooled. | All 369 run-days; one label on each side; no omitted days. | Exact counts, from the recorded one-time score |

`percentile_approx` has stated relative rank error **1/10,000**. Metric 3's unit estimate is exact,
not approximate. Moment functions are exact aggregations subject to floating-point arithmetic;
population and sample estimators differ by definition.

## Data quality results

| Metric | ALL | RUN-2025A | RUN-2025B | RUN-2025C |
|---|---:|---:|---:|---:|
| 1 completeness | 0.998975 | 0.999001 | 0.998962 | 0.998962 |
| 2 OHLC validity | 0.999700 | 0.999701 | 0.999700 | 0.999700 |
| 3 reconciliation, vendor conventions | 0.671775 | 0.677741 | 0.669903 | 0.667681 |
| 3 reconciliation, as delivered | 0.638907 | 0.644241 | 0.636893 | 0.635584 |
| 3 missing vendor days/all days on either side | 0.008695 | 0.008237 | 0.010159 | 0.007688 |
| 4 rejected bars | 0.008353 | 0.012461 | 0.008087 | 0.004297 |
| 4 late accepted bars | 0.004999 | 0.005006 | 0.004994 | 0.004998 |

RUN-TEST contributes 260 received bars, all rejected. For reconciliation, Spark uses half-to-even
`bround`: FENM volume is in hundreds, and half-hundred ties must follow M1's rounding. Spark's
ordinary `round` initially changed three matched days. Exact median units and `bround` restore
all 26 M1 comparisons, including 7,276 matched days overall.

## Market behaviour results

| # | Metric, INDEX unless stated | RUN-2025A | RUN-2025B | RUN-2025C |
|---|---|---:|---:|---:|
| 5 | Realised volatility | 0.3275 | 0.1618 | 0.5158 |
| 5 | Company mean volatility | 0.5158 | 0.2890 | 0.8040 |
| 6 | Parkinson volatility | 0.3380 | 0.1598 | 0.5156 |
| 6 | Parkinson/realised | 1.032 | 0.988 | 1.000 |
| 7 | Population skew | −0.0433 | −0.9144 | 0.2446 |
| 7 | Sample-adjusted skew | −0.0439 | −0.9258 | 0.2477 |
| 7 | Population excess kurtosis | 5.655 | 4.654 | 0.843 |
| 7 | Sample-adjusted excess kurtosis | 5.944 | 4.902 | 0.929 |
| 8 | Memory, lag 1 | 0.4956 | 0.3573 | 0.1624 |
| 8 | Memory, lag 5 | 0.2323 | 0.1094 | 0.0955 |
| 8 | Memory, lag 20 | 0.1714 | −0.0799 | −0.0467 |
| 9 | Leverage correlation | −0.1037 | −0.0419 | 0.0196 |
| 10 | Price: open/close versus midday | 1.2102 | 0.9962 | 1.2460 |
| 10 | Company volume: open/close versus midday | 1.3412 | 0.9959 | 1.3607 |
| 11 | Mean pair correlation, calm | 0.3269 | 0.0926 | 0.3227 |
| 11 | Mean pair correlation, normal | 0.2362 | 0.2646 | 0.2888 |
| 11 | Mean pair correlation, stressed | 0.4415 | 0.4050 | 0.3810 |

Every company's individual volatility and all full-precision outputs remain in the CSV.
The volume ratios pool accepted company-minute bars over 122 normal-length days per run.
A and C trade about 34% and 36% more shares per bar at the edges; B is approximately flat.
Comparing means accounts for the edge period's 60 minutes versus midday's 90 minutes.
Spark's population moments are `g1` and excess `g2`; pandas adjusts these to
`G1 = g1 × sqrt(n(n−1))/(n−2)` and `G2 = ((n+1)g2+6)(n−1)/((n−2)(n−3))`.
At n=122 this explains the reported differences. The scorecard uses Spark's population version.
Metric 11 averages each regime's eligible pairs independently; its difference of means can differ
from the scorecard's mean increase over pairs shared by both regimes.

## One-time regime score

The classifier uses no held-out labels; its [method](data_dictionary.md#regime-classification)
was committed before scoring on 22 November. The scorer stored
[precision/recall](../output/regime_score.csv), [confusion counts](../output/regime_confusion.csv)
and [fingerprints](../output/regime_score_record.json) of truth, predictions and classifier code.
The workflow reuses that record only when all three fingerprints match; partial or stale evidence
stops it. Do not delete or force a rescore. Metrics regeneration incorporates the saved score.

| Run | Calm precision/recall | Normal precision/recall | Stressed precision/recall | Correct days |
|---|---|---|---|---:|
| RUN-2025A | 1.000/1.000 | 1.000/1.000 | 1.000/1.000 | 123/123 |
| RUN-2025B | 1.000/1.000 | 1.000/1.000 | 1.000/1.000 | 123/123 |
| RUN-2025C | 1.000/1.000 | 1.000/0.962 | 0.988/1.000 | 122/123 |
| ALL | 1.000/1.000 | 1.000/0.993 | 0.992/1.000 | 368/369 |

To regenerate metrics 1–11 and incorporate the existing score:

```sh
docker compose exec workbench python -m marketsim_m2.metrics
```

This rewrites CSV/database results. Markdown explanations are maintained separately.
