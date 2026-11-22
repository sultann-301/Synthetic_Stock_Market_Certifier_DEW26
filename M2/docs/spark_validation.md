# Two Spark analyses, validated independently (T21)

M2 brief, task 5: validate two of the persisted analyses against an independent calculation on a sample.

[`marketsim_m2/validate.py`](../marketsim_m2/validate.py) compares two Spark results, as PostgreSQL holds them, with
calculations that touch neither Spark nor the warehouse's tables:
- **A1, daily OHLCV,** against M1's daily bars, built in pandas in Milestone 1;
- **S4, completeness and rejects,** against DuckDB run straight over the course pack and M1's Parquet files.

The sample is drawn with a fixed seed (2026), so anyone gets the same rows. The full results are in
[`../output/spark_validation.csv`](../output/spark_validation.csv), one row per check, and the sample in
[`../output/spark_validation_sample.csv`](../output/spark_validation_sample.csv). To repeat (a few seconds; exit code 1
if a check fails):

```sh
.venv/bin/python -m marketsim_m2.validate
docker compose exec workbench python -m marketsim_m2.validate
```

**Result: all 28 checks pass.** Every count is exact, every price difference is 0, and the largest difference in any
ratio is 2.8e-17.

## Tolerances

| Kind | Tolerance | Why |
|---|---|---|
| Counts (bars, volume, rejects by reason, expected bars), the ticker | exact | A count that is off by one is a bug. |
| Prices (open, high, low, close, adj_close) | 0.005, half a cent | Appendix A's rule for daily bars that "match" (the vendor reconciliation). |
| Ratios (adj_factor, log return, completeness, reject rate) | 1e-9 | Same data and the same formula on two engines: anything larger is a bug, smaller is rounding. |

## A1: daily OHLCV against M1's daily bars

**Spark's side:** `analytics.daily_ohlcv`, written by Spark's DataFrame API in T18.

**The independent side:** `M1/output/daily_derived.parquet`, M1's daily bars from M1's pandas cleaning. M1 kept no
return, so pandas recomputes it there, from the previous day's `adj_close` in the same run.

**The sample:** 1,000 of the 10,926 run-security-days, drawn uniformly. That gives 338 from RUN-2025A, 337 from
RUN-2025B and 325 from RUN-2025C, covering all 31 securities (32 index days) and every month from 2 January to
30 June.

| Column | Tolerance | Largest difference | Rows outside |
|---|---|---:|---:|
| present on both sides | exact | 0 | 0 |
| ticker_as_traded | exact | 0 | 0 |
| open, high, low, close, adj_close | 0.005 | 0 | 0 |
| volume, bars | exact | 0 | 0 |
| adj_factor | 1e-9 | 0 | 0 |
| log_return | 1e-9 | 2.8e-17 | 0 |

## S4: completeness and rejects against DuckDB over the files

**Spark's side:** `analytics.completeness_and_rejects`, written by Spark SQL in T19.

**The independent side:** one DuckDB query over files only.
- **Expected bars:**
  - trading days of `exchange_calendar.csv` inside each run's window from `sim_runs.json`;
  - session length from the open and close times, so 17 April has 210 minutes;
  - for every company listed that day in `symbols.csv` (listing date on or before, delisting date after), plus the
    index;
  - minus the halt minutes of `events.json`, on the halt's New York date.
- **Accepted bars:** counted in M1's `output/canonical_bars/*.parquet`.
- **Rejected bars:** counted by reason in M1's `output/rejects.parquet`. Each one goes to the security its ticker
  names in `symbols.csv` or, for an old ticker such as ORBT, in `symbol_history.csv`.

**The sample:** 8 of the 31 securities, each in all three runs, plus every row that names no company:

| Symbol | Why it is a good test | Expected (each run) | Completeness (A, B, C) | Rejected (A, B, C) |
|---|---|---:|---|---|
| BRIS (SEC028) | an ordinary company | 47,790 | 0.999058, 0.999037, 0.999058 | 587, 349, 215 |
| GALR (SEC007) | the one halt: 45 minutes on 12 February | 47,745 | 0.998848, 0.999246, 0.998345 | 597, 374, 235 |
| ISTK (SEC009) | listed twice in `symbols.csv` | 47,790 | 0.999226, 0.999017, 0.998954 | 594, 373, 232 |
| JORV (SEC010) | the 2-for-1 split on 1 April | 47,790 | 0.999142, 0.998807, 0.999079 | 591, 388, 196 |
| PYRM (SEC016) | an ordinary company | 47,790 | 0.999079, 0.998870, 0.998996 | 607, 394, 203 |
| SOLK (SEC019) | an ordinary company | 47,790 | 0.999037, 0.998828, 0.998870 | 595, 400, 199 |
| UMBT (SEC021) | an ordinary company | 47,790 | 0.999079, 0.998933, 0.998786 | 583, 403, 217 |
| YARL (SEC025) | delisted on 30 April | 31,410 | 0.999109, 0.998981, 0.998981 | 525, 304, 145 |
| ZZZT, RUN-2025A | a ticker naming no company: nothing expected | — | — | 392 |
| BELX, RUN-TEST | the run that does not exist: nothing expected | — | — | 260 |

A full day is 390 minutes. Over the 123 trading days of the window, with 17 April's 210-minute early close, that
makes 47,790 expected bars.

| Column | Tolerance | Largest difference | Rows outside |
|---|---|---:|---:|
| present on both sides | exact | 0 | 0 |
| expected_bars, accepted_bars, rejected_bars | exact | 0 | 0 |
| each of the 11 reasons | exact | 0 | 0 |
| completeness, reject_rate | 1e-9 | 0 | 0 |

Over all rows, the independent side adds up to the same totals: 4,244,805 expected, 4,240,455 accepted and
35,720 rejected bars, so completeness is 0.998975, M1's metric 1.

**What the first run caught:** the independent query's first run failed for ISTK in all three runs: 95,580 bars
expected instead of 47,790. `symbols.csv` lists SEC009 twice, once as `istk`, a problem M1 had found and cleaned.
The independent query now keeps one row per security, the upper-case ticker, as M1 does. The Spark side was right
from the start, because it reads the dimension M1's rule built (T8).

The other eight Spark analyses are each recomputed without Spark, on every row, in `tests/test_analyses_df.py`
(T18) and `tests/test_analyses_sql.py` (T19).

## Bonus (T23): A3's rolling correlation, with and without a window

M2 brief, bonus: one Spark analysis done with a window function, checked against a non-window version.

**A3** (`analytics.rolling_correlation`, T18) computes each pair's correlation over the last 20 trading days with a
**Window spec**: partition by run and pair, order by the trading-day number, frame `rangeBetween(-19, 0)`. Then
`corr` and `count` run over that frame, and the correlation is kept only when all 20 days are there.

**Without a window**, `analyses_df.rolling_correlation_without_window` builds the same frames by hand:
1. Each pair-day, the frame's last day, is joined with the same pair's days whose trading-day number lies 0 to 19
   before it. This is a self-join on run and pair, with a range condition.
2. A `groupBy` on the last day collects the frame's rows.
3. `corr` and `count` run over each group.

Both start from the same daily returns (A1, cached). [`marketsim_m2/spark/window_check.py`](../marketsim_m2/spark/window_check.py)
compares them on **every** pair and day, not a sample, and writes [`../output/window_check.csv`](../output/window_check.csv):

```sh
docker compose exec workbench python -m marketsim_m2.spark.window_check
```

| | Window spec | Self-join, no window |
|---|---:|---:|
| Pair-days | 144,480 | 144,480 |
| Pairs | 1,302 (434 per run) | 1,302 |
| Correlations (frames with all 20 days) | 119,742 | 119,742 |
| Empty correlations (fewer than 20 days in the frame) | 24,738 | 24,738, in the same places |
| Days in a frame that differ | — | 0 |
| Largest difference in a correlation | — | 7.8e-16 (tolerance 1e-9) |
| Rows shuffled | 165,416 | 330,830 |
| Time, one run each | 2.2 s | 2.6 s |

**The two agree on every pair-day.** Every frame has the same number of days, the empty correlations are in the same
places, and the largest difference is 7.8e-16, rounding in the order of additions.

The window version is the better one:
- It shuffles each pair's days once, to partition them by pair.
- The self-join shuffles both of its sides and builds up to 20 rows per pair-day (2,642,220 in all) before grouping
  them back.

The first timing used `count()`, which let Spark's optimizer drop the window column nobody read. Both versions are now
timed on summing their two columns, so each one really computes (decision M2-T23-3).
